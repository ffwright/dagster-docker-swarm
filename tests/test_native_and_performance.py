"""Integration and parity tests for the Rust native backend and optimized docker-py backend.

Tests run against a real local Unix-domain-socket HTTP/1.1 mock Docker Engine
API server so both backends exercise real socket I/O, keep-alive pooling,
JSON encoding/decoding, caching, batching, parallel cleanup, and error mapping.
"""

from __future__ import annotations

import base64
import http.server
import json
import os
import socketserver
import struct
import tempfile
import threading
import time
import urllib.parse
import uuid
from datetime import datetime, timezone
from typing import Any, Optional
from unittest.mock import MagicMock, patch

import docker.errors
import pytest
from dagster._core.errors import DagsterInvariantViolationError
from dagster._core.launcher.base import WorkerStatus
from dagster._core.storage.dagster_run import FINISHED_STATUSES, DagsterRunStatus
from docker_image import reference

from dagster_docker_swarm._backend import HAS_NATIVE, validate_docker_image
from dagster_docker_swarm.container_context import DOCKER_SWARM_CONTAINER_CONTEXT_KEY
from dagster_docker_swarm.run_launcher import SWARM_SERVICE_ID_TAG, SwarmRunLauncher


class _SwarmMockState:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.requests: list[tuple[str, str]] = []
        self.secrets: dict[str, dict[str, Any]] = {}
        self.services: dict[str, dict[str, Any]] = {}
        self.tasks: dict[str, list[dict[str, Any]]] = {}
        self.logs: dict[str, bytes] = {}
        self.last_create_spec: Optional[dict[str, Any]] = None
        self.last_create_auth_header: Optional[str] = None
        self.fail_next_create_with: Optional[tuple[int, str]] = None
        self.fail_next_get_with: Optional[tuple[int, str]] = None
        self.fail_next_tasks_with: Optional[tuple[int, str]] = None
        self.fail_next_delete_with: Optional[tuple[int, str]] = None
        self.drop_service_before_next_tasks: Optional[str] = None
        self.close_next_connection: bool = False
        self.delay_route_event: Optional[tuple[str, threading.Event]] = None

    def count(self, method: str, route: str) -> int:
        with self.lock:
            return sum(1 for m, r in self.requests if m == method and r == route)

    def reset_requests(self) -> None:
        with self.lock:
            self.requests.clear()

    def put_secret(self, name: str, sid: Optional[str] = None) -> str:
        secret_id = sid or f"sec-{uuid.uuid4().hex[:12]}"
        with self.lock:
            self.secrets[name] = {
                "ID": secret_id,
                "Spec": {"Name": name},
            }
        return secret_id

    def add_service(
        self,
        spec: dict[str, Any],
        *,
        task_state: Optional[str] = "running",
        task_message: str = "started",
        created_at: str = "2026-12-18T12:00:00Z",
        updated_at: str = "2026-12-18T12:00:01Z",
    ) -> str:
        svc_id = f"svc-{uuid.uuid4().hex[:12]}"
        doc = {
            "ID": svc_id,
            "CreatedAt": created_at,
            "Spec": {
                "Name": spec.get("Name", f"dagster-run-{svc_id[-8:]}"),
                "Labels": spec.get("Labels") or {},
                "TaskTemplate": spec.get("TaskTemplate") or {},
                "EndpointSpec": spec.get("EndpointSpec"),
            },
        }
        with self.lock:
            self.services[svc_id] = doc
            if task_state is not None:
                self.tasks[svc_id] = [
                    {
                        "ID": f"tsk-{uuid.uuid4().hex[:10]}",
                        "ServiceID": svc_id,
                        "UpdatedAt": updated_at,
                        "Status": {"State": task_state, "Message": task_message},
                    }
                ]
            else:
                self.tasks[svc_id] = []
        return svc_id


def _strip_ver(path: str) -> str:
    parts = path.split("/", 2)
    if len(parts) >= 2 and parts[1].startswith("v") and "." in parts[1]:
        return "/" + (parts[2] if len(parts) > 2 else "")
    return path


def _parse_filters(query: str) -> dict[str, list[str]]:
    raw = urllib.parse.parse_qs(query).get("filters", [None])[0]
    if not raw:
        return {}
    parsed = json.loads(raw)
    out: dict[str, list[str]] = {}
    for k, v in parsed.items():
        if isinstance(v, list):
            out[k] = [str(x) for x in v]
        elif isinstance(v, dict):
            out[k] = [str(x) for x in v.keys()]
        else:
            out[k] = [str(v)]
    return out


class _MockHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    state: _SwarmMockState

    def log_message(self, fmt: str, *args: Any) -> None:
        pass

    def _send_json(self, code: int, payload: Any) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        with self.state.lock:
            close_now = self.state.close_next_connection
            if close_now:
                self.state.close_next_connection = False
        if close_now:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, code: int, body: bytes) -> None:
        self.send_response(code)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        route = _strip_ver(parsed.path)
        filters = _parse_filters(parsed.query)

        with self.state.lock:
            delay = self.state.delay_route_event
        if delay is not None and delay[0] == route:
            delay[1].wait(timeout=5.0)

        with self.state.lock:
            fail = self.state.fail_next_get_with
            if fail is not None and route != "/version":
                self.state.fail_next_get_with = None
                self.state.requests.append(("GET", route))
                self._send_json(fail[0], {"message": fail[1]})
                return

        if route == "/version":
            with self.state.lock:
                self.state.requests.append(("GET", "/version"))
            self._send_json(200, {"Version": "27.3.1", "ApiVersion": "1.47", "MinAPIVersion": "1.24"})
            return

        if route == "/secrets":
            with self.state.lock:
                self.state.requests.append(("GET", "/secrets"))
                items = list(self.state.secrets.values())
            names = filters.get("name")
            if names:
                items = [s for s in items if any(n in s["Spec"]["Name"] for n in names)]
            self._send_json(200, items)
            return

        if route == "/services":
            with self.state.lock:
                self.state.requests.append(("GET", "/services"))
                items = list(self.state.services.values())
            label_filters = filters.get("label", [])
            if label_filters:
                matched = []
                for svc in items:
                    lbls = svc["Spec"].get("Labels") or {}
                    ok = True
                    for lf in label_filters:
                        if "=" in lf:
                            k, v = lf.split("=", 1)
                            if lbls.get(k) != v:
                                ok = False
                                break
                        elif lf not in lbls:
                            ok = False
                            break
                    if ok:
                        matched.append(svc)
                items = matched
            self._send_json(200, items)
            return

        if route.startswith("/services/") and route.endswith("/logs"):
            svc_id = route[len("/services/") : -len("/logs")]
            with self.state.lock:
                self.state.requests.append(("GET", "/services/{id}/logs"))
                data = self.state.logs.get(svc_id, b"")
            self._send_bytes(200, data)
            return

        if route.startswith("/services/"):
            svc_id = route[len("/services/") :]
            with self.state.lock:
                self.state.requests.append(("GET", "/services/{id}"))
                svc = self.state.services.get(svc_id)
            if svc is None:
                self._send_json(404, {"message": f"service {svc_id} not found"})
            else:
                self._send_json(200, svc)
            return

        if route == "/tasks":
            with self.state.lock:
                self.state.requests.append(("GET", "/tasks"))
                fail_t = self.state.fail_next_tasks_with
                if fail_t is not None:
                    self.state.fail_next_tasks_with = None
                    self._send_json(fail_t[0], {"message": fail_t[1]})
                    return
                drop_sid = self.state.drop_service_before_next_tasks
                if drop_sid is not None:
                    self.state.drop_service_before_next_tasks = None
                    self.state.services.pop(drop_sid, None)
                    self.state.tasks.pop(drop_sid, None)
                svc_filters = filters.get("service", [])
                if svc_filters:
                    # Match real Docker Engine (`daemon/cluster/tasks.go`):
                    # if ANY filtered service ID does not exist, Docker returns 404.
                    for sid in svc_filters:
                        if sid not in self.state.services:
                            self._send_json(404, {"message": f"no such service: {sid}"})
                            return
                    items = [t for sid in svc_filters for t in self.state.tasks.get(sid, [])]
                else:
                    items = [t for ts in self.state.tasks.values() for t in ts]
            self._send_json(200, items)
            return

        self._send_json(404, {"message": f"unknown {route}"})

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        route = _strip_ver(parsed.path)
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""

        if route == "/auth":
            with self.state.lock:
                self.state.requests.append(("POST", "/auth"))
            self._send_json(200, {"Status": "Login Succeeded"})
            return

        if route == "/services/create":
            with self.state.lock:
                self.state.requests.append(("POST", "/services/create"))
                self.state.last_create_auth_header = self.headers.get("X-Registry-Auth")
                fail = self.state.fail_next_create_with
                if fail is not None:
                    self.state.fail_next_create_with = None
                    self._send_json(fail[0], {"message": fail[1]})
                    return
            spec = json.loads(body) if body else {}
            with self.state.lock:
                self.state.last_create_spec = spec
            svc_id = self.state.add_service(spec)
            self._send_json(201, {"ID": svc_id})
            return

        self._send_json(404, {"message": f"unknown {route}"})

    def do_DELETE(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        route = _strip_ver(parsed.path)

        if route.startswith("/services/"):
            svc_id = route[len("/services/") :]
            with self.state.lock:
                self.state.requests.append(("DELETE", "/services/{id}"))
                fail = self.state.fail_next_delete_with
                if fail is not None:
                    self.state.fail_next_delete_with = None
                    self._send_json(fail[0], {"message": fail[1]})
                    return
                existed = svc_id in self.state.services
                self.state.services.pop(svc_id, None)
                self.state.tasks.pop(svc_id, None)
            if not existed:
                self._send_json(404, {"message": f"service {svc_id} not found"})
            else:
                self._send_bytes(200, b"")
            return

        self._send_json(404, {"message": f"unknown {route}"})


class _UnixServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128


@pytest.fixture
def unix_swarm_server(monkeypatch):
    state = _SwarmMockState()
    sock_path = os.path.join(tempfile.gettempdir(), f"dagster_swarm_test_{os.getpid()}_{uuid.uuid4().hex[:8]}.sock")
    if os.path.exists(sock_path):
        os.unlink(sock_path)

    class Bound(_MockHandler):
        pass

    Bound.state = state
    server = _UnixServer(sock_path, Bound)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("DOCKER_HOST", f"unix://{sock_path}")
    monkeypatch.delenv("DOCKER_TLS_VERIFY", raising=False)
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        if os.path.exists(sock_path):
            os.unlink(sock_path)


def _make_run(
    run_id: Optional[str] = None,
    job_name: str = "my_job",
    tags: Optional[dict[str, str]] = None,
    status: DagsterRunStatus = DagsterRunStatus.STARTED,
    image: str = "registry.plan.com:5000/dagster-v3-order:abc1234",
    container_context: Optional[dict[str, Any]] = None,
) -> MagicMock:
    run = MagicMock()
    run.run_id = run_id or str(uuid.uuid4())
    run.job_name = job_name
    run.tags = dict(tags or {})
    run.status = status
    run.is_finished = status in FINISHED_STATUSES
    origin = MagicMock()
    origin.repository_origin.container_image = image
    origin.repository_origin.container_context = container_context
    run.job_code_origin = origin
    return run


def _make_record(run: MagicMock, end_time: Optional[float] = None) -> MagicMock:
    rec = MagicMock()
    rec.dagster_run = run
    rec.end_time = end_time
    rec.update_timestamp = datetime.fromtimestamp(end_time or time.time(), tz=timezone.utc)
    return rec


BACKENDS = ["native", "docker-py"] if HAS_NATIVE else ["docker-py"]


@pytest.mark.parametrize("backend", BACKENDS)
class TestEndToEndUnixSocketBackends:
    def _make_launcher(self, backend: str, **kwargs: Any) -> tuple[SwarmRunLauncher, MagicMock]:
        kwargs.setdefault("cleanup_interval", 0)
        kwargs.setdefault("image", "registry.plan.com:5000/dagster-core:latest")
        kwargs.setdefault("network", "dagster_network")
        launcher = SwarmRunLauncher(backend=backend, **kwargs)
        instance = MagicMock()
        instance.get_ref.return_value = MagicMock()
        launcher.register_instance(instance)
        return launcher, instance

    def test_launch_passes_full_spec_auth_and_dnsrr_without_extra_get(self, unix_swarm_server, backend):
        unix_swarm_server.put_secret("s_one", "id-s1")
        unix_swarm_server.put_secret("s_two", "id-s2")
        launcher, instance = self._make_launcher(
            backend,
            registry={"url": "registry.plan.com:5000", "username": "u", "password": "p"},
            env_vars=["A=1"],
            mounts=[{"target": "/data", "source": "vol", "type": "volume", "read_only": True}],
            secrets=[{"secret_name": "s_one", "filename": "ONE"}],
            service_kwargs={
                "constraints": ["node.role == worker"],
                "resources": {
                    "Reservations": {"MemoryBytes": 2147483648, "NanoCPUs": 500000000},
                    "Limits": {"MemoryBytes": 17179869184, "NanoCPUs": 4000000000},
                },
                "labels": {"team": "lakehouse"},
                "stop_grace_period": 30_000_000_000,
            },
            endpoint_mode="dnsrr",
        )
        try:
            run = _make_run(
                container_context={
                    DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {
                        "env_vars": ["B=2"],
                        "secrets": [{"secret_name": "s_two"}],
                    }
                }
            )
            ctx = MagicMock(dagster_run=run, job_code_origin=run.job_code_origin)
            with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as mock_args:
                mock_args.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
                launcher.launch_run(ctx)

            spec = unix_swarm_server.last_create_spec
            assert spec is not None
            assert spec["EndpointSpec"] == {"Mode": "dnsrr"}
            assert spec["Labels"]["team"] == "lakehouse"
            assert spec["Labels"]["dagster/run_id"] == run.run_id
            cs = spec["TaskTemplate"]["ContainerSpec"]
            assert cs["Args"] == ["dagster", "api", "execute_run"]
            assert cs["StopGracePeriod"] == 30_000_000_000
            assert sorted(s["SecretID"] for s in cs["Secrets"]) == ["id-s1", "id-s2"]
            assert cs["Mounts"][0]["ReadOnly"] is True
            assert spec["TaskTemplate"]["Placement"]["Constraints"] == ["node.role == worker"]

            # Verify X-Registry-Auth header carried the credentials
            auth_hdr = unix_swarm_server.last_create_auth_header
            assert auth_hdr is not None
            decoded = json.loads(base64.b64decode(auth_hdr))
            assert decoded["username"] == "u"
            assert decoded["password"] == "p"
            assert decoded["serveraddress"] == "registry.plan.com:5000"

            # Zero redundant GET /services/{id} after create!
            assert unix_swarm_server.count("GET", "/services/{id}") == 0
            # Batch secret lookup: 1 call for 2 secrets, NOT 2!
            assert unix_swarm_server.count("GET", "/secrets") == 1
        finally:
            launcher.dispose()

    def test_secret_cache_and_rotation_retry(self, unix_swarm_server, backend):
        unix_swarm_server.put_secret("rotatable", "id-old")
        launcher, _ = self._make_launcher(
            backend,
            secrets=[{"secret_name": "rotatable"}],
            secret_cache_ttl=300,
        )
        try:
            with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as mock_args:
                mock_args.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
                # First launch populates cache (1 GET /secrets)
                r1 = _make_run()
                launcher.launch_run(MagicMock(dagster_run=r1, job_code_origin=r1.job_code_origin))
                assert unix_swarm_server.count("GET", "/secrets") == 1

                # Second launch hits cache (still 1 GET /secrets total!)
                r2 = _make_run()
                launcher.launch_run(MagicMock(dagster_run=r2, job_code_origin=r2.job_code_origin))
                assert unix_swarm_server.count("GET", "/secrets") == 1

                # Simulate secret rotated on Swarm: next create fails citing secret
                unix_swarm_server.put_secret("rotatable", "id-new")
                unix_swarm_server.fail_next_create_with = (400, "secret id-old not found")
                r3 = _make_run()
                launcher.launch_run(MagicMock(dagster_run=r3, job_code_origin=r3.job_code_origin))

                assert unix_swarm_server.count("GET", "/secrets") == 2
                cs = unix_swarm_server.last_create_spec["TaskTemplate"]["ContainerSpec"]
                assert cs["Secrets"][0]["SecretID"] == "id-new"
        finally:
            launcher.dispose()

    def test_health_snapshot_batches_burst_and_verifies_misses_live(self, unix_swarm_server, backend):
        launcher, _ = self._make_launcher(backend, health_snapshot_ttl=10)
        try:
            runs = []
            for _ in range(10):
                r = _make_run()
                sid = unix_swarm_server.add_service({"Labels": {"dagster/run_id": r.run_id}}, task_state="running")
                r.tags[SWARM_SERVICE_ID_TAG] = sid
                runs.append(r)

            unix_swarm_server.reset_requests()
            for r in runs:
                res = launcher.check_run_worker_health(r)
                assert res.status == WorkerStatus.RUNNING

            # All 10 health checks served from ONE 2-call snapshot!
            assert unix_swarm_server.count("GET", "/services") == 1
            assert unix_swarm_server.count("GET", "/tasks") == 1
            assert unix_swarm_server.count("GET", "/services/{id}") == 0

            # A service created out-of-band AFTER the snapshot must NOT report NOT_FOUND:
            late_run = _make_run()
            late_sid = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": late_run.run_id}}, task_state="running"
            )
            late_run.tags[SWARM_SERVICE_ID_TAG] = late_sid
            res = launcher.check_run_worker_health(late_run)
            assert res.status == WorkerStatus.RUNNING

            # Terminal state (complete) removes service and returns SUCCESS
            done_run = _make_run()
            done_sid = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": done_run.run_id}}, task_state="complete"
            )
            done_run.tags[SWARM_SERVICE_ID_TAG] = done_sid
            res = launcher.check_run_worker_health(done_run)
            assert res.status == WorkerStatus.SUCCESS
            assert done_sid not in unix_swarm_server.services
        finally:
            launcher.dispose()

    def test_health_api_error_propagates_with_status_code(self, unix_swarm_server, backend):
        launcher, _ = self._make_launcher(backend, health_snapshot_ttl=0)
        try:
            r = _make_run(tags={SWARM_SERVICE_ID_TAG: "svc-any"})
            unix_swarm_server.fail_next_get_with = (503, "not a swarm manager")
            with pytest.raises(docker.errors.APIError) as excinfo:
                launcher.check_run_worker_health(r)
            assert excinfo.value.status_code == 503
        finally:
            launcher.dispose()

    def test_cleanup_skips_active_task_fetches_and_removes_orphans_in_parallel(self, unix_swarm_server, backend):
        launcher, instance = self._make_launcher(backend, cleanup_concurrency=8)
        try:
            records = []
            active_sids = []
            orphan_sids = []
            now = time.time()

            # 10 active STARTED runs -> must NOT fetch tasks, must NOT remove
            for _ in range(10):
                r = _make_run(status=DagsterRunStatus.STARTED)
                sid = unix_swarm_server.add_service({"Labels": {"dagster/run_id": r.run_id}}, task_state="running")
                active_sids.append(sid)
                records.append(_make_record(r))

            # 12 past-grace finished runs -> remove without needing task fetch
            for _ in range(12):
                r = _make_run(status=DagsterRunStatus.SUCCESS)
                sid = unix_swarm_server.add_service({"Labels": {"dagster/run_id": r.run_id}}, task_state="complete")
                orphan_sids.append(sid)
                records.append(_make_record(r, end_time=now - 600))

            # 2 within-grace runs: one still running (keep), one pending (remove)
            r_grace_keep = _make_run(status=DagsterRunStatus.SUCCESS)
            sid_grace_keep = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r_grace_keep.run_id}}, task_state="running"
            )
            records.append(_make_record(r_grace_keep, end_time=now - 5))

            r_grace_rm = _make_run(status=DagsterRunStatus.FAILURE)
            sid_grace_rm = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r_grace_rm.run_id}}, task_state="pending"
            )
            orphan_sids.append(sid_grace_rm)
            records.append(_make_record(r_grace_rm, end_time=now - 5))

            instance.get_run_records.return_value = records
            unix_swarm_server.reset_requests()
            launcher._cleanup_orphaned_services()

            # 1 GET /services + 1 batch GET /tasks (ONLY for the 2 grace-period services!)
            assert unix_swarm_server.count("GET", "/services") == 1
            assert unix_swarm_server.count("GET", "/tasks") == 1
            assert unix_swarm_server.count("DELETE", "/services/{id}") == len(orphan_sids)

            for sid in active_sids:
                assert sid in unix_swarm_server.services
            assert sid_grace_keep in unix_swarm_server.services
            for sid in orphan_sids:
                assert sid not in unix_swarm_server.services
        finally:
            launcher.dispose()

    def test_terminate_direct_delete_and_batch_terminate_runs(self, unix_swarm_server, backend):
        launcher, instance = self._make_launcher(backend, cleanup_interval=60)
        try:
            # Single terminate: 1 DELETE, 0 GET /services/{id}
            r1 = _make_run(status=DagsterRunStatus.STARTED)
            sid1 = unix_swarm_server.add_service({"Labels": {"dagster/run_id": r1.run_id}})
            r1.tags[SWARM_SERVICE_ID_TAG] = sid1
            instance.get_run_by_id.return_value = r1

            unix_swarm_server.reset_requests()
            assert launcher.terminate(r1.run_id) is True
            assert sid1 not in unix_swarm_server.services
            assert unix_swarm_server.count("DELETE", "/services/{id}") == 1
            assert unix_swarm_server.count("GET", "/services/{id}") == 0

            # Transient 503 during terminate hands off to cleanup with (503)
            r2 = _make_run(status=DagsterRunStatus.STARTED)
            sid2 = unix_swarm_server.add_service({"Labels": {"dagster/run_id": r2.run_id}})
            r2.tags[SWARM_SERVICE_ID_TAG] = sid2
            instance.get_run_by_id.return_value = r2
            unix_swarm_server.fail_next_delete_with = (503, "manager election")
            assert launcher.terminate(r2.run_id) is True
            msg = instance.report_engine_event.call_args.kwargs["message"]
            assert "Docker error (503)" in msg

            # Batch terminate_runs
            batch_runs = []
            batch_sids = []
            for i in range(6):
                r = _make_run(status=DagsterRunStatus.STARTED)
                sid = unix_swarm_server.add_service({"Labels": {"dagster/run_id": r.run_id}})
                if i < 5:
                    r.tags[SWARM_SERVICE_ID_TAG] = sid
                # i == 5 tests untagged fallback!
                batch_runs.append(r)
                batch_sids.append(sid)
            finished = _make_run(status=DagsterRunStatus.SUCCESS)
            instance.get_run_records.return_value = [_make_record(r) for r in batch_runs] + [_make_record(finished)]

            outcomes = launcher.terminate_runs([r.run_id for r in batch_runs] + [finished.run_id])
            assert all(outcomes[r.run_id] is True for r in batch_runs)
            assert outcomes[finished.run_id] is False
            for sid in batch_sids:
                assert sid not in unix_swarm_server.services
        finally:
            launcher.dispose()

    def test_get_run_worker_debug_info_demuxes_logs(self, unix_swarm_server, backend):
        launcher, _ = self._make_launcher(backend)
        try:
            r = _make_run()
            sid = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r.run_id}},
                task_state="failed",
                task_message="OOM killed (exit 137)",
            )
            r.tags[SWARM_SERVICE_ID_TAG] = sid
            line1 = b"Starting dagster run\n"
            line2 = b"MemoryError: out of memory\n"
            unix_swarm_server.logs[sid] = (
                struct.pack(">BxxxI", 1, len(line1))
                + line1
                + struct.pack(">BxxxI", 2, len(line2))
                + line2
            )

            info = launcher.get_run_worker_debug_info(r, include_container_logs=True)
            assert info is not None
            assert "failed" in info
            assert "OOM killed" in info
            assert "MemoryError: out of memory" in info

            # Default include_container_logs=False omits log body to protect monitoring loop
            info_no_logs = launcher.get_run_worker_debug_info(r)
            assert info_no_logs is not None
            assert "failed" in info_no_logs
            assert "MemoryError" not in info_no_logs
        finally:
            launcher.dispose()

    @pytest.mark.parametrize(
        ("tagged", "slow_route"),
        [
            (False, "/services"),
            (True, "/tasks"),
        ],
    )
    def test_debug_info_enforces_bounded_timeout(
        self, unix_swarm_server, backend, monkeypatch, tagged, slow_route
    ):
        """Regression test: debug info enforces bounded timeout on both backends and label fallback."""
        import dagster_docker_swarm.run_launcher as rl

        monkeypatch.setattr(rl, "_DEBUG_INFO_TIMEOUT_SECONDS", 0.5)
        launcher, _ = self._make_launcher(backend)
        release = threading.Event()
        try:
            r = _make_run()
            sid = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r.run_id}}, task_state="running"
            )
            if tagged:
                r.tags[SWARM_SERVICE_ID_TAG] = sid
            unix_swarm_server.delay_route_event = (slow_route, release)
            t0 = time.monotonic()
            assert launcher.get_run_worker_debug_info(r) is None
            elapsed = time.monotonic() - t0
            assert elapsed < 2.0, f"expected bounded timeout, took {elapsed:.2f}s"
        finally:
            release.set()
            launcher.dispose()

    def test_a_hung_node_lookup_does_not_hold_up_a_launch(self, unix_swarm_server, backend, monkeypatch):
        import dagster_docker_swarm.run_launcher as rl

        monkeypatch.setattr(rl, "_PLACEMENT_TIMEOUT_SECONDS", 0.5)
        launcher, _ = self._make_launcher(backend, placement="least-reserved")
        release = threading.Event()
        unix_swarm_server.delay_route_event = ("/nodes", release)
        try:
            run = _make_run()
            context = MagicMock(dagster_run=run, job_code_origin=run.job_code_origin)
            with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as args:
                args.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
                t0 = time.monotonic()
                launcher.launch_run(context)
                elapsed = time.monotonic() - t0
            assert elapsed < 2.0, f"expected a bounded lookup, took {elapsed:.2f}s"
            assert unix_swarm_server.last_create_spec is not None
        finally:
            release.set()
            launcher.dispose()

    def test_h1_vanished_service_reports_not_found_and_falls_back_to_label(
        self, unix_swarm_server, backend
    ):
        """Regression test for H1: Docker returns 404 on /tasks?filters={service:[gone]}."""
        launcher, _ = self._make_launcher(backend, health_snapshot_ttl=0)
        try:
            # 1. Service gone, no replacement -> WorkerStatus.NOT_FOUND (must NOT raise NotFound!)
            r_gone = _make_run(tags={SWARM_SERVICE_ID_TAG: "svc-does-not-exist"})
            res = launcher.check_run_worker_health(r_gone)
            assert res.status == WorkerStatus.NOT_FOUND
            assert "svc-does-not-exist" in (res.msg or "")

            # 2. Stale tag, newer resumed service labelled dagster/run_id -> RUNNING
            r_resumed = _make_run(tags={SWARM_SERVICE_ID_TAG: "svc-old-removed"})
            unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r_resumed.run_id}}, task_state="running"
            )
            res2 = launcher.check_run_worker_health(r_resumed)
            assert res2.status == WorkerStatus.RUNNING
        finally:
            launcher.dispose()

    def test_h2_snapshot_survives_service_removed_mid_batch(self, unix_swarm_server, backend):
        """Regression test for H2: one service disappearing between GET /services and GET /tasks."""
        launcher, _ = self._make_launcher(backend, health_snapshot_ttl=10)
        try:
            r1 = _make_run()
            sid1 = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r1.run_id}}, task_state="running"
            )
            r1.tags[SWARM_SERVICE_ID_TAG] = sid1

            r2 = _make_run()
            sid2 = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r2.run_id}}, task_state="running"
            )
            r2.tags[SWARM_SERVICE_ID_TAG] = sid2

            # Delete sid2 right when GET /tasks arrives (triggering 404 for the batch chunk)
            unix_swarm_server.drop_service_before_next_tasks = sid2

            # r1 must still come back RUNNING via per-service 404 fallback
            res1 = launcher.check_run_worker_health(r1)
            assert res1.status == WorkerStatus.RUNNING
            # r2 (removed) must come back NOT_FOUND on live check
            res2 = launcher.check_run_worker_health(r2)
            assert res2.status == WorkerStatus.NOT_FOUND
        finally:
            launcher.dispose()

    def test_h2_cleanup_tasks_api_error_preserves_in_grace_service(self, unix_swarm_server, backend):
        """Regression test for H2: non-404 error during cleanup task fetch must NOT kill grace runs."""
        launcher, instance = self._make_launcher(backend)
        try:
            now = time.time()
            r_grace = _make_run(status=DagsterRunStatus.SUCCESS)
            sid = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r_grace.run_id}}, task_state="running"
            )
            instance.get_run_records.return_value = [_make_record(r_grace, end_time=now - 5)]

            unix_swarm_server.fail_next_tasks_with = (503, "manager busy")
            launcher._cleanup_orphaned_services()

            # Service must still be alive because task fetch failed!
            assert sid in unix_swarm_server.services
        finally:
            launcher.dispose()

    def test_m2_recovers_after_closed_keepalive_connection(self, unix_swarm_server, backend):
        """Regression test for M2: closed keep-alive connection must not fail the next launch."""
        launcher, _ = self._make_launcher(backend)
        try:
            with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as mock_args:
                mock_args.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
                unix_swarm_server.close_next_connection = True
                r1 = _make_run()
                launcher.launch_run(MagicMock(dagster_run=r1, job_code_origin=r1.job_code_origin))
                # Next launch opens cleanly even after server closed the previous socket
                r2 = _make_run()
                launcher.launch_run(MagicMock(dagster_run=r2, job_code_origin=r2.job_code_origin))
                assert len(unix_swarm_server.services) == 2
        finally:
            launcher.dispose()

    def test_m3_registry_auth_matches_image_host_and_config_json_fallback(
        self, unix_swarm_server, backend, tmp_path, monkeypatch
    ):
        """Regression test for M3: auth header matches image registry; static config.json fallback works."""
        # 1. Configured registry for r1.io must NOT leak credentials to image on r2.io
        launcher, _ = self._make_launcher(
            backend,
            registry={"url": "r1.io:5000", "username": "u1", "password": "p1"},
        )
        try:
            with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as mock_args:
                mock_args.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
                r_other = _make_run(image="r2.io:5000/other/app:v1")
                launcher.launch_run(
                    MagicMock(dagster_run=r_other, job_code_origin=r_other.job_code_origin)
                )
                assert unix_swarm_server.last_create_auth_header is None

                r_match = _make_run(image="r1.io:5000/my/app:v1")
                launcher.launch_run(
                    MagicMock(dagster_run=r_match, job_code_origin=r_match.job_code_origin)
                )
                hdr = unix_swarm_server.last_create_auth_header
                assert hdr is not None
                assert json.loads(base64.b64decode(hdr))["username"] == "u1"
        finally:
            launcher.dispose()

        # 2. With no `registry` configured, static `~/.docker/config.json` auth is honoured
        docker_cfg_dir = tmp_path / "docker_cfg"
        docker_cfg_dir.mkdir()
        raw_pair = base64.b64encode(b"cfguser:cfgpass").decode("ascii")
        (docker_cfg_dir / "config.json").write_text(
            json.dumps({"auths": {"priv.registry.local:5000": {"auth": raw_pair}}}),
            encoding="utf-8",
        )
        monkeypatch.setenv("DOCKER_CONFIG", str(docker_cfg_dir))

        launcher2, _ = self._make_launcher(backend)
        try:
            with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as mock_args:
                mock_args.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
                r_cfg = _make_run(image="priv.registry.local:5000/img:v1")
                launcher2.launch_run(
                    MagicMock(dagster_run=r_cfg, job_code_origin=r_cfg.job_code_origin)
                )
                hdr = unix_swarm_server.last_create_auth_header
                assert hdr is not None
                decoded = json.loads(base64.b64decode(hdr))
                assert decoded["username"] == "cfguser"
                assert decoded["password"] == "cfgpass"
        finally:
            launcher2.dispose()

    def test_rfc3339_trimmed_fractional_seconds_order_accurately(self, unix_swarm_server, backend):
        """Regression test: Go trims trailing zeros (.2Z is newer than .123Z)."""
        launcher, _ = self._make_launcher(backend, health_snapshot_ttl=0)
        try:
            r = _make_run()
            sid = unix_swarm_server.add_service(
                {"Labels": {"dagster/run_id": r.run_id}},
                task_state="failed",
                updated_at="2026-12-18T12:00:01.123Z",
            )
            unix_swarm_server.tasks[sid].append(
                {
                    "ID": "tsk-newer",
                    "ServiceID": sid,
                    "UpdatedAt": "2026-12-18T12:00:01.2Z",
                    "Status": {"State": "running", "Message": "started"},
                }
            )
            r.tags[SWARM_SERVICE_ID_TAG] = sid
            res = launcher.check_run_worker_health(r)
            assert res.status == WorkerStatus.RUNNING
        finally:
            launcher.dispose()


@pytest.mark.skipif(not HAS_NATIVE, reason="Rust native extension not built")
def test_m1_native_and_docker_py_emit_matching_service_specs(unix_swarm_server):
    """Regression test for M1: native and docker-py produce matching TaskTemplate/Networks/Spec."""
    unix_swarm_server.put_secret("shared_sec", "id-shared")
    common = dict(
        image="registry.plan.com:5000/dagster-core:latest",
        networks=["dagster_network"],
        env_vars=["FOO=bar"],
        mounts=[{"target": "/data", "source": "vol_a", "type": "volume", "read_only": True}],
        secrets=[{"secret_name": "shared_sec", "filename": "SHARED"}],
        service_kwargs={
            "constraints": ["node.role == worker"],
            "resources": {
                "Reservations": {"MemoryBytes": 2147483648, "NanoCPUs": 500000000},
                "Limits": {"MemoryBytes": 17179869184, "NanoCPUs": 4000000000},
            },
            "labels": {"team": "lakehouse"},
            "stop_grace_period": 30_000_000_000,
            "user": "1000:1000",
        },
        endpoint_mode="dnsrr",
        cleanup_interval=0,
    )
    specs: dict[str, dict[str, Any]] = {}
    for backend in ("native", "docker-py"):
        launcher = SwarmRunLauncher(backend=backend, **common)
        instance = MagicMock()
        instance.get_ref.return_value = MagicMock()
        launcher.register_instance(instance)
        try:
            r = _make_run(run_id="11111111-2222-3333-4444-555555555555")
            with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as mock_args:
                mock_args.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
                launcher.launch_run(MagicMock(dagster_run=r, job_code_origin=r.job_code_origin))
            specs[backend] = unix_swarm_server.last_create_spec
        finally:
            launcher.dispose()

    nat, dpy = specs["native"], specs["docker-py"]
    assert nat["Name"] == dpy["Name"]
    assert nat["Labels"] == dpy["Labels"]
    # docker-py emits {"replicated": ...}, Docker Engine accepts both cases.
    assert {k.lower(): v for k, v in nat["Mode"].items()} == {
        k.lower(): v for k, v in dpy["Mode"].items()
    }
    assert nat["EndpointSpec"] == dpy["EndpointSpec"]
    # Networks must be in TaskTemplate.Networks on BOTH backends!
    assert nat["TaskTemplate"]["Networks"] == dpy["TaskTemplate"]["Networks"]
    assert "Networks" not in nat
    assert nat["TaskTemplate"]["RestartPolicy"]["Condition"] == "none"
    assert dpy["TaskTemplate"]["RestartPolicy"]["Condition"] == "none"
    assert nat["TaskTemplate"]["Resources"] == dpy["TaskTemplate"]["Resources"]
    assert nat["TaskTemplate"]["Placement"] == dpy["TaskTemplate"]["Placement"]
    nat_cs, dpy_cs = nat["TaskTemplate"]["ContainerSpec"], dpy["TaskTemplate"]["ContainerSpec"]
    for key in ("Image", "Args", "Env", "Mounts", "Secrets", "StopGracePeriod", "User"):
        assert nat_cs[key] == dpy_cs[key], f"ContainerSpec.{key} mismatch: {nat_cs[key]} != {dpy_cs[key]}"


def test_docker_cert_path_disables_native_transport(monkeypatch):
    """Low finding: DOCKER_CERT_PATH implies TLS, so native must not connect plaintext."""
    from dagster_docker_swarm._backend import is_native_transport_eligible

    monkeypatch.delenv("DOCKER_TLS_VERIFY", raising=False)
    monkeypatch.setenv("DOCKER_CERT_PATH", "/etc/docker/certs")
    monkeypatch.setenv("DOCKER_HOST", "tcp://manager:2376")
    assert is_native_transport_eligible() is False


def test_create_for_run_returns_isolated_copies():
    """Low finding: mutating returned context must not mutate launcher config."""
    from dagster_docker_swarm.container_context import SwarmContainerContext

    launcher = SwarmRunLauncher(
        env_vars=["A=1"],
        service_kwargs={"user": "dagster"},
        cleanup_interval=0,
    )
    r = _make_run(container_context=None)
    ctx1 = SwarmContainerContext.create_for_run(r, launcher)
    ctx1.env_vars.append("MUTATED=1")
    ctx1.service_kwargs["user"] = "root"

    ctx2 = SwarmContainerContext.create_for_run(r, launcher)
    assert ctx2.env_vars == ["A=1"]
    assert ctx2.service_kwargs == {"user": "dagster"}


class TestValidationAndConfig:
    @pytest.mark.parametrize(
        "image_ref",
        [
            "ubuntu",
            "ubuntu:22.04",
            "registry.plan.com:5000/dagster-v3-order:abc1234",
            "registry.plan.com:5000/mirror/python:3.13-slim-bookworm",
            "localhost:5000/foo/bar_baz__qux:1.0.0-rc.1",
            "ghcr.io/org/repo@sha256:" + "a" * 64,
            "INVALID:::image",
            "UPPERCASE/repo:tag",
            "repo:tag:extra",
            "repo/.bad:tag",
            "repo with spaces:v1",
            "",
        ],
    )
    def test_image_validator_matches_docker_image_py(self, image_ref):
        try:
            reference.Reference.parse(image_ref)
            expected = True
        except Exception:
            expected = False
        assert validate_docker_image(image_ref) is expected

    def test_invalid_backend_rejected(self):
        with pytest.raises(DagsterInvariantViolationError, match="backend"):
            SwarmRunLauncher(backend="invalid", cleanup_interval=0)

    def test_invalid_endpoint_mode_rejected(self):
        with pytest.raises(DagsterInvariantViolationError, match="endpoint_mode"):
            SwarmRunLauncher(endpoint_mode="bogus", cleanup_interval=0)
