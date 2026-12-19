"""Realistic end-to-end benchmark for dagster-docker-swarm over a real Unix socket.

Starts a local HTTP/1.1 mock Docker Engine API server on a Unix domain socket
that responds with realistic Docker Swarm JSON payloads (services, tasks,
secrets, auth, version) and measures wall-clock latency + HTTP request counts
for every public and internal hot-path function of SwarmRunLauncher.

Run:
    uv run python benchmarks/bench_swarm_launcher.py
"""

from __future__ import annotations

import http.server
import json
import os
import socketserver
import tempfile
import threading
import time
import urllib.parse
import uuid
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock

from dagster._core.storage.dagster_run import DagsterRunStatus, FINISHED_STATUSES

from dagster_docker_swarm.container_context import (
    DOCKER_SWARM_CONTAINER_CONTEXT_KEY,
    SwarmContainerContext,
)
from dagster_docker_swarm.run_launcher import SWARM_SERVICE_ID_TAG, SwarmRunLauncher


# ---------------------------------------------------------------------------
# Realistic Unix-socket Docker Engine API mock server
# ---------------------------------------------------------------------------


class MockSwarmState:
    def __init__(self, *, auth_delay_s: float = 0.015, api_delay_s: float = 0.0005) -> None:
        self.lock = threading.Lock()
        self.auth_delay_s = auth_delay_s
        self.api_delay_s = api_delay_s
        self.request_counts: dict[str, int] = {}
        self.total_requests = 0
        self.secrets: dict[str, dict[str, Any]] = {}
        self.services: dict[str, dict[str, Any]] = {}
        self.tasks: dict[str, list[dict[str, Any]]] = {}

        # Seed 30 realistic Swarm secrets (matching lakehouse + hub stack)
        secret_names = [
            "dagster_lakehouse_azure_storage_account_key",
            "dagster_lakehouse_pii_tokenisation_salt",
            "dagster_lakehouse_dagster_mysql_user",
            "dagster_lakehouse_dagster_mysql_password",
            "dagster_lakehouse_v3_user",
            "dagster_lakehouse_v3_password",
            "dagster_lakehouse_bare_user",
            "dagster_lakehouse_bare_password",
            "dagster_lakehouse_oracle_db_user",
            "dagster_lakehouse_oracle_db_password",
            "dagster_lakehouse_hubspot_access_token",
            "dagster_lakehouse_aircall_api_token",
            "dagster_lakehouse_aircall_api_key",
            "dagster_lakehouse_zendesk_plandotcom_email",
            "dagster_lakehouse_zendesk_plandotcom_token",
            "dagster_lakehouse_vanguard_mysql_user",
            "dagster_lakehouse_vanguard_mysql_password",
            "dagster_lakehouse_elevenlabs_api_key",
            "canary_secret",
            "dagster_oauth2_proxy_client_secret",
        ] + [f"dagster_extra_secret_{i}" for i in range(10)]

        for name in secret_names:
            sid = uuid.uuid4().hex[:25]
            self.secrets[name] = {
                "ID": sid,
                "Version": {"Index": 100},
                "CreatedAt": "2026-06-01T00:00:00Z",
                "UpdatedAt": "2026-06-01T00:00:00Z",
                "Spec": {"Name": name, "Labels": {}},
            }

    def reset_counters(self) -> None:
        with self.lock:
            self.request_counts.clear()
            self.total_requests = 0

    def record(self, key: str) -> None:
        with self.lock:
            self.total_requests += 1
            self.request_counts[key] = self.request_counts.get(key, 0) + 1

    def add_service(
        self,
        spec: dict[str, Any],
        *,
        task_state: str = "running",
        created_at: str = "2026-12-18T12:00:00.000000000Z",
    ) -> str:
        svc_id = uuid.uuid4().hex[:25]
        labels = spec.get("Labels") or {}
        service_doc = {
            "ID": svc_id,
            "Version": {"Index": 4200},
            "CreatedAt": created_at,
            "UpdatedAt": created_at,
            "Spec": {
                "Name": spec.get("Name", f"dagster-run-{svc_id[:8]}"),
                "Labels": labels,
                "TaskTemplate": spec.get("TaskTemplate", {
                    "ContainerSpec": {
                        "Image": "registry.plan.com:5000/dagster-v3-order:abc1234",
                        "Args": ["dagster", "api", "execute_run", "--compressed-input-json", "x" * 600],
                        "Env": [f"VAR_{i}=value_{i}_padding_realistic" for i in range(15)],
                        "Mounts": [{"Type": "volume", "Source": "dagster_mount_storage", "Target": "/opt/dagster/shared-data"}],
                    },
                    "Resources": {
                        "Limits": {"NanoCPUs": 4000000000, "MemoryBytes": 17179869184},
                        "Reservations": {"NanoCPUs": 500000000, "MemoryBytes": 2147486918},
                    },
                    "RestartPolicy": {"Condition": "none"},
                    "Placement": {"Constraints": ["node.role == worker"]},
                    "Networks": [{"Target": "net_dagster_001"}],
                }),
                "Mode": {"Replicated": {"Replicas": 1}},
                "EndpointSpec": spec.get("EndpointSpec", {"Mode": "vip"}),
            },
            "Endpoint": {
                "Spec": spec.get("EndpointSpec", {"Mode": "vip"}),
                "VirtualIPs": [{"NetworkID": "net_dagster_001", "Addr": "10.0.32.42/20"}],
            },
        }
        task_doc = {
            "ID": uuid.uuid4().hex[:25],
            "Version": {"Index": 4201},
            "CreatedAt": created_at,
            "UpdatedAt": created_at,
            "Labels": labels,
            "Spec": service_doc["Spec"]["TaskTemplate"],
            "ServiceID": svc_id,
            "Slot": 1,
            "NodeID": "node-worker-07",
            "Status": {
                "Timestamp": created_at,
                "State": task_state,
                "Message": "started" if task_state == "running" else f"task {task_state}",
                "ContainerStatus": {
                    "ContainerID": uuid.uuid4().hex + uuid.uuid4().hex,
                    "PID": 12345,
                    "ExitCode": 0 if task_state == "complete" else (137 if task_state == "failed" else 0),
                },
            },
            "DesiredState": "running" if task_state == "running" else "shutdown",
            "NetworksAttachments": [
                {
                    "Network": {"ID": "net_dagster_001", "Spec": {"Name": "dagster_network"}},
                    "Addresses": ["10.0.32.99/20"],
                }
            ],
        }
        with self.lock:
            self.services[svc_id] = service_doc
            self.tasks[svc_id] = [task_doc]
        return svc_id


def _strip_api_version(path: str) -> str:
    # /v1.41/services -> /services
    parts = path.split("/", 2)
    if len(parts) >= 2 and parts[1].startswith("v") and "." in parts[1]:
        return "/" + (parts[2] if len(parts) > 2 else "")
    return path


def _parse_filters(query: str) -> dict[str, list[str]]:
    qs = urllib.parse.parse_qs(query)
    raw = qs.get("filters", [None])[0]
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


class DockerMockHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    state: MockSwarmState

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _send_json(self, code: int, payload: Any) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_empty(self, code: int) -> None:
        self.send_response(code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        route = _strip_api_version(parsed.path)
        filters = _parse_filters(parsed.query)
        if self.state.api_delay_s:
            time.sleep(self.state.api_delay_s)

        if route == "/version":
            self.state.record("GET /version")
            self._send_json(200, {"Version": "27.3.1", "ApiVersion": "1.47", "MinAPIVersion": "1.24"})
            return

        if route == "/secrets":
            self.state.record("GET /secrets")
            names = filters.get("name")
            with self.state.lock:
                items = list(self.state.secrets.values())
            if names:
                items = [s for s in items if any(n in s["Spec"]["Name"] for n in names)]
            self._send_json(200, items)
            return

        if route == "/services":
            self.state.record("GET /services")
            label_filters = filters.get("label", [])
            with self.state.lock:
                items = list(self.state.services.values())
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
                        else:
                            if lf not in lbls:
                                ok = False
                                break
                    if ok:
                        matched.append(svc)
                items = matched
            self._send_json(200, items)
            return

        if route.startswith("/services/"):
            self.state.record("GET /services/{id}")
            svc_id = route[len("/services/"):]
            with self.state.lock:
                svc = self.state.services.get(svc_id)
            if svc is None:
                self._send_json(404, {"message": f"service {svc_id} not found"})
            else:
                self._send_json(200, svc)
            return

        if route == "/tasks":
            self.state.record("GET /tasks")
            svc_filters = filters.get("service", [])
            label_filters = filters.get("label", [])
            with self.state.lock:
                if svc_filters:
                    for sid in svc_filters:
                        if sid not in self.state.services:
                            self._send_json(404, {"message": f"no such service: {sid}"})
                            return
                    items = []
                    for sid in svc_filters:
                        items.extend(self.state.tasks.get(sid, []))
                else:
                    items = [t for ts in self.state.tasks.values() for t in ts]
            if label_filters:
                matched = []
                for t in items:
                    lbls = t.get("Labels") or {}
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
                        matched.append(t)
                items = matched
            self._send_json(200, items)
            return

        self._send_json(404, {"message": f"unknown route {route}"})

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        route = _strip_api_version(parsed.path)
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""

        if route == "/auth":
            self.state.record("POST /auth")
            if self.state.auth_delay_s:
                time.sleep(self.state.auth_delay_s)
            self._send_json(200, {"Status": "Login Succeeded"})
            return

        if self.state.api_delay_s:
            time.sleep(self.state.api_delay_s)

        if route == "/services/create":
            self.state.record("POST /services/create")
            spec = json.loads(body) if body else {}
            svc_id = self.state.add_service(spec)
            self._send_json(201, {"ID": svc_id})
            return

        self._send_json(404, {"message": f"unknown route {route}"})

    def do_DELETE(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        route = _strip_api_version(parsed.path)
        if self.state.api_delay_s:
            time.sleep(self.state.api_delay_s)

        if route.startswith("/services/"):
            self.state.record("DELETE /services/{id}")
            svc_id = route[len("/services/"):]
            with self.state.lock:
                existed = svc_id in self.state.services
                self.state.services.pop(svc_id, None)
                self.state.tasks.pop(svc_id, None)
            if not existed:
                self._send_json(404, {"message": f"service {svc_id} not found"})
            else:
                self._send_empty(200)
            return

        self._send_json(404, {"message": f"unknown route {route}"})


class ThreadingUnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128


def start_mock_docker(state: MockSwarmState) -> tuple[ThreadingUnixHTTPServer, str]:
    sock_path = os.path.join(tempfile.gettempdir(), f"dagster_swarm_bench_{os.getpid()}_{uuid.uuid4().hex[:6]}.sock")
    if os.path.exists(sock_path):
        os.unlink(sock_path)

    class BoundHandler(DockerMockHandler):
        pass

    BoundHandler.state = state
    server = ThreadingUnixHTTPServer(sock_path, BoundHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, sock_path


# ---------------------------------------------------------------------------
# Benchmark helpers
# ---------------------------------------------------------------------------


def make_run(
    run_id: str | None = None,
    job_name: str = "v3_order_silver_job",
    tags: dict[str, str] | None = None,
    status: DagsterRunStatus = DagsterRunStatus.STARTED,
    container_image: str = "registry.plan.com:5000/dagster-v3-order:abc1234",
    container_context: dict[str, Any] | None = None,
) -> MagicMock:
    run = MagicMock()
    run.run_id = run_id or str(uuid.uuid4())
    run.job_name = job_name
    run.tags = dict(tags or {})
    run.status = status
    run.is_finished = status in FINISHED_STATUSES
    origin = MagicMock()
    origin.repository_origin.container_image = container_image
    origin.repository_origin.container_context = container_context
    run.job_code_origin = origin
    return run


def make_record(run: MagicMock, end_time: float | None = None) -> MagicMock:
    rec = MagicMock()
    rec.dagster_run = run
    rec.end_time = end_time
    rec.update_timestamp = datetime.fromtimestamp(end_time or time.time(), tz=timezone.utc)
    return rec


def make_launcher(backend: str | None = None) -> tuple[SwarmRunLauncher, MagicMock]:
    kwargs: dict[str, Any] = dict(
        image="registry.plan.com:5000/dagster-core:latest",
        registry={"url": "registry.plan.com:5000", "username": "dagster", "password": "secret"},
        network="dagster_network",
        env_vars=[
            "DAGSTER_MYSQL_USER=dagster",
            "DAGSTER_MYSQL_PASSWORD=secret",
            "DAGSTER_MYSQL_DB=dagster",
            "DAGSTER_MYSQL_HOST=mysql",
            "DAGSTER_MYSQL_PORT=3306",
        ],
        mounts=[
            {
                "target": "/opt/dagster/shared-data",
                "source": "dagster_mount_storage",
                "type": "volume",
                "driver_config": {
                    "Name": "local",
                    "Options": {"type": "nfs", "o": "addr=10.0.0.5,nolock,soft,rw", "device": ":/exports/data"},
                },
            }
        ],
        service_kwargs={
            "constraints": ["node.role == worker"],
            "resources": {
                "Reservations": {"MemoryBytes": 2147483648, "NanoCPUs": 500000000},
                "Limits": {"MemoryBytes": 17179869184, "NanoCPUs": 4000000000},
            },
        },
        secrets=[
            {"secret_name": "dagster_lakehouse_dagster_mysql_user", "filename": "DAGSTER_MYSQL_USER"},
            {"secret_name": "dagster_lakehouse_dagster_mysql_password", "filename": "DAGSTER_MYSQL_PASSWORD"},
        ],
        cleanup_interval=0,
    )
    if backend is not None and "backend" in SwarmRunLauncher.__init__.__code__.co_varnames:
        kwargs["backend"] = backend
    launcher = SwarmRunLauncher(**kwargs)
    instance = MagicMock()
    instance.get_ref.return_value = MagicMock()
    launcher.register_instance(instance)
    return launcher, instance


def run_benchmarks(
    backend: str | None = None,
    *,
    auth_delay_s: float = 0.015,
    api_delay_s: float = 0.0005,
) -> dict[str, dict[str, Any]]:
    state = MockSwarmState(auth_delay_s=auth_delay_s, api_delay_s=api_delay_s)
    server, sock_path = start_mock_docker(state)
    prev_docker_host = os.environ.get("DOCKER_HOST")
    os.environ["DOCKER_HOST"] = f"unix://{sock_path}"

    spoke_context = {
        DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {
            "env_vars": [
                "AZURE_STORAGE_ACCOUNT_NAME=plandatalake",
                "LAKEHOUSE_BRONZE_URL=abfss://bronze@plandatalake.dfs.core.windows.net",
                "LAKEHOUSE_STEEL_URL=abfss://steel@plandatalake.dfs.core.windows.net",
                "LAKEHOUSE_SILVER_URL=abfss://silver@plandatalake.dfs.core.windows.net",
                "LAKEHOUSE_GOLD_URL=abfss://gold@plandatalake.dfs.core.windows.net",
                "V3_HOST=v3.internal",
                "V3_PORT=3306",
            ],
            "secrets": [
                {"secret_name": "dagster_lakehouse_azure_storage_account_key", "filename": "AZURE_STORAGE_ACCOUNT_KEY"},
                {"secret_name": "dagster_lakehouse_pii_tokenisation_salt", "filename": "PII_TOKENISATION_SALT"},
                {"secret_name": "dagster_lakehouse_v3_user", "filename": "V3_USER"},
                {"secret_name": "dagster_lakehouse_v3_password", "filename": "V3_PASSWORD"},
            ],
            "service_kwargs": {
                "constraints": ["node.role == worker"],
                "resources": {
                    "Reservations": {"MemoryBytes": 4294967296, "NanoCPUs": 1000000000},
                    "Limits": {"MemoryBytes": 21474836480, "NanoCPUs": 6000000000},
                },
            },
        }
    }

    results: dict[str, dict[str, Any]] = {}
    launcher, instance = make_launcher(backend=backend)
    try:
        # 1. SwarmContainerContext.create_for_run (1000x)
        sample_run = make_run(container_context=spoke_context)
        t0 = time.perf_counter()
        for _ in range(1000):
            SwarmContainerContext.create_for_run(sample_run, launcher)
        dt = (time.perf_counter() - t0) * 1000
        results["create_for_run_1000x"] = {"ms": round(dt, 3), "http_calls": 0}

        # 2. _get_docker_image (1000x)
        origins = [
            make_run(container_image=f"registry.plan.com:5000/dagster-v3-spoke-{i % 20}:abc123{i % 10}").job_code_origin
            for i in range(1000)
        ]
        t0 = time.perf_counter()
        for origin in origins:
            launcher._get_docker_image(origin)
        dt = (time.perf_counter() - t0) * 1000
        results["get_docker_image_1000x"] = {"ms": round(dt, 3), "http_calls": 0}

        # 3. launch_run (50 runs with 6 secrets, mounts, registry auth)
        state.reset_counters()
        launched_runs = []
        # Patch ExecuteRunArgs.get_command_args to avoid Dagster serdes overhead outside our launcher
        from unittest.mock import patch

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as mock_exec_args:
            mock_exec_args.return_value.get_command_args.return_value = [
                "dagster", "api", "execute_run", "--compressed-input-json", "eJw=" * 80
            ]
            t0 = time.perf_counter()
            for _ in range(50):
                run = make_run(container_context=spoke_context)
                ctx = MagicMock(dagster_run=run, job_code_origin=run.job_code_origin)
                launcher.launch_run(ctx)
                # Capture the service_id tag added to the run
                added_tags = instance.add_run_tags.call_args[0][1]
                run.tags.update(added_tags)
                launched_runs.append(run)
            dt = (time.perf_counter() - t0) * 1000
        results["launch_run_50x"] = {
            "ms": round(dt, 2),
            "per_call_ms": round(dt / 50, 3),
            "http_calls": state.total_requests,
            "breakdown": dict(state.request_counts),
        }

        # 4. resume_run (20 runs)
        state.reset_counters()
        with patch("dagster_docker_swarm.run_launcher.ResumeRunArgs") as mock_resume_args:
            mock_resume_args.return_value.get_command_args.return_value = [
                "dagster", "api", "resume_run", "--compressed-input-json", "eJw=" * 80
            ]
            t0 = time.perf_counter()
            for _ in range(20):
                run = make_run(container_context=spoke_context)
                ctx = MagicMock(dagster_run=run, job_code_origin=run.job_code_origin)
                launcher.resume_run(ctx)
            dt = (time.perf_counter() - t0) * 1000
        results["resume_run_20x"] = {
            "ms": round(dt, 2),
            "per_call_ms": round(dt / 20, 3),
            "http_calls": state.total_requests,
            "breakdown": dict(state.request_counts),
        }

        # 5. check_run_worker_health (50 active STARTED runs in a monitoring tick)
        state.reset_counters()
        t0 = time.perf_counter()
        for run in launched_runs:
            res = launcher.check_run_worker_health(run)
            assert res.status.name == "RUNNING", f"unexpected {res}"
        dt = (time.perf_counter() - t0) * 1000
        results["check_run_worker_health_50x"] = {
            "ms": round(dt, 2),
            "per_call_ms": round(dt / 50, 3),
            "http_calls": state.total_requests,
            "breakdown": dict(state.request_counts),
        }

        # 6. _cleanup_orphaned_services (80 services: 50 active STARTED + 30 finished/orphaned)
        orphan_records = []
        old_end = time.time() - 600
        for i in range(30):
            r = make_run(status=DagsterRunStatus.SUCCESS if i % 2 == 0 else DagsterRunStatus.FAILURE)
            task_st = "complete" if i % 3 == 0 else ("pending" if i % 3 == 1 else "running")
            state.add_service({"Name": f"dagster-run-{r.run_id[:8]}", "Labels": {"dagster/run_id": r.run_id}}, task_state=task_st)
            orphan_records.append(make_record(r, end_time=old_end))

        active_records = [make_record(r) for r in launched_runs]
        instance.get_run_records.return_value = active_records + orphan_records

        state.reset_counters()
        t0 = time.perf_counter()
        launcher._cleanup_orphaned_services()
        dt = (time.perf_counter() - t0) * 1000
        results["cleanup_sweep_80svcs_30orphans"] = {
            "ms": round(dt, 2),
            "http_calls": state.total_requests,
            "breakdown": dict(state.request_counts),
        }

        # 7. terminate (20 active runs sequentially)
        terminate_targets = launched_runs[:20]
        run_map = {r.run_id: r for r in terminate_targets}
        instance.get_run_by_id.side_effect = lambda rid: run_map.get(rid)
        state.reset_counters()
        t0 = time.perf_counter()
        for r in terminate_targets:
            assert launcher.terminate(r.run_id) is True
        dt = (time.perf_counter() - t0) * 1000
        results["terminate_20x"] = {
            "ms": round(dt, 2),
            "per_call_ms": round(dt / 20, 3),
            "http_calls": state.total_requests,
            "breakdown": dict(state.request_counts),
        }

        # 8. terminate_runs (batch 20 active runs in parallel, if supported)
        if hasattr(launcher, "terminate_runs"):
            batch_targets = launched_runs[20:40]
            instance.get_run_records.return_value = [make_record(r) for r in batch_targets]
            state.reset_counters()
            t0 = time.perf_counter()
            out = launcher.terminate_runs([r.run_id for r in batch_targets])
            dt = (time.perf_counter() - t0) * 1000
            assert all(out.values())
            results["terminate_runs_batch_20x"] = {
                "ms": round(dt, 2),
                "per_call_ms": round(dt / 20, 3),
                "http_calls": state.total_requests,
                "breakdown": dict(state.request_counts),
            }

    finally:
        launcher.dispose()
        server.shutdown()
        server.server_close()
        if os.path.exists(sock_path):
            os.unlink(sock_path)
        if prev_docker_host is None:
            os.environ.pop("DOCKER_HOST", None)
        else:
            os.environ["DOCKER_HOST"] = prev_docker_host

    return results


if __name__ == "__main__":
    import sys

    backend = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] != "--zero-delay" else None
    zero_delay = "--zero-delay" in sys.argv
    res = run_benchmarks(
        backend=backend,
        auth_delay_s=0.0 if zero_delay else 0.015,
        api_delay_s=0.0 if zero_delay else 0.0005,
    )
    print(json.dumps(res, indent=2))
