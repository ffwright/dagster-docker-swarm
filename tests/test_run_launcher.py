import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import docker.errors
import pytest
from dagster._core.errors import DagsterInvariantViolationError
from dagster._core.storage.dagster_run import DagsterRunStatus

from dagster_docker_swarm.container_context import DOCKER_SWARM_CONTAINER_CONTEXT_KEY, SwarmContainerContext
from dagster_docker_swarm.run_launcher import (
    DEFAULT_DOCKER_SOCKET_PATH,
    SWARM_SERVICE_ID_TAG,
    SwarmRunLauncher,
    _missing_docker_socket_path,
    _MissingDockerSocketError,
)
from tests.conftest import (
    make_mock_job_code_origin,
    make_mock_run,
    make_mock_run_record,
    make_node,
    make_task,
)


class TestSwarmRunLauncherInit:
    def test_defaults(self):
        launcher = SwarmRunLauncher()
        assert launcher.image is None
        assert launcher.registry is None
        assert launcher.env_vars is None
        assert launcher.networks == []
        assert launcher.mounts is None
        assert launcher.service_kwargs is None
        assert launcher._cleanup_interval == 300

    def test_single_network_becomes_list(self):
        launcher = SwarmRunLauncher(network="my-net")
        assert launcher.networks == ["my-net"]

    def test_networks_list(self):
        launcher = SwarmRunLauncher(networks=["net-a", "net-b"])
        assert launcher.networks == ["net-a", "net-b"]

    def test_network_takes_precedence_over_networks(self):
        launcher = SwarmRunLauncher(network="single", networks=["a", "b"])
        assert launcher.networks == ["single"]

    def test_custom_cleanup_interval(self):
        launcher = SwarmRunLauncher(cleanup_interval=60)
        assert launcher._cleanup_interval == 60

    def test_cleanup_disabled(self):
        launcher = SwarmRunLauncher(cleanup_interval=0)
        assert launcher._cleanup_interval == 0


class TestGetDockerImage:
    def test_image_from_code_origin(self):
        launcher = SwarmRunLauncher(image="fallback:latest")
        origin = make_mock_job_code_origin(container_image="origin:v1")
        assert launcher._get_docker_image(origin) == "origin:v1"

    def test_image_from_config_fallback(self):
        launcher = SwarmRunLauncher(image="config:latest")
        origin = make_mock_job_code_origin(container_image=None)
        assert launcher._get_docker_image(origin) == "config:latest"

    def test_no_image_raises(self):
        launcher = SwarmRunLauncher()
        origin = make_mock_job_code_origin(container_image=None)
        with pytest.raises(Exception, match="No docker image specified"):
            launcher._get_docker_image(origin)

    def test_invalid_image_raises(self):
        launcher = SwarmRunLauncher()
        origin = make_mock_job_code_origin(container_image="INVALID:::image")
        with pytest.raises(Exception, match="not correctly formatted"):
            launcher._get_docker_image(origin)


class TestCheckRunWorkerHealth:
    def _make_launcher(self, mock_docker_client):
        """Create a launcher with cleanup disabled to isolate health-check tests."""
        with patch("docker.client.from_env", return_value=mock_docker_client):
            return SwarmRunLauncher(cleanup_interval=0)

    def test_no_service_id_tag(self, mock_docker_client):
        mock_docker_client.services.list.return_value = []
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "NOT_FOUND"
        mock_docker_client.services.list.assert_called_once_with(
            filters={"label": f"dagster/run_id={run.run_id}"}
        )

    def test_does_not_log_in_to_registry(self, mock_docker_client):
        """Inspecting a service needs no registry auth, so a registry outage cannot fail a health check."""
        mock_docker_client.login.side_effect = docker.errors.APIError("registry unavailable")
        service = MagicMock()
        service.id = "svc-1"
        service.tasks.return_value = [{"UpdatedAt": "2025-01-01T00:00:00Z", "Status": {"State": "running"}}]
        mock_docker_client.services.get.return_value = service
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(
                cleanup_interval=0, registry={"url": "r.io", "username": "u", "password": "p"},
            )

        result = launcher.check_run_worker_health(make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-1"}))

        assert result.status.name == "RUNNING"
        mock_docker_client.login.assert_not_called()

    def test_no_service_id_tag_falls_back_to_run_label(self, mock_docker_client):
        # The tag can be lost from run_body when add_run_tags races the run
        # worker's PIPELINE_START write; the labelled service is still there.
        service = MagicMock()
        service.id = "svc-labelled"
        service.tasks.return_value = [
            {"UpdatedAt": "2026-01-01T00:00:00Z", "Status": {"State": "running"}},
        ]
        mock_docker_client.services.list.return_value = [service]
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "RUNNING"
        mock_docker_client.services.get.assert_not_called()

    def test_no_service_id_tag_label_lookup_api_error(self, mock_docker_client):
        """An API error is not evidence the worker is gone: NOT_FOUND would get a
        healthy run failed and its service swept. Monitoring retries on its next poll."""
        mock_docker_client.services.list.side_effect = docker.errors.APIError("boom")
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={})
        with pytest.raises(docker.errors.APIError):
            launcher.check_run_worker_health(run)

    def test_service_lookup_api_error_propagates(self, mock_docker_client):
        mock_docker_client.services.get.side_effect = docker.errors.APIError("503 not a swarm manager")
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        with pytest.raises(docker.errors.APIError):
            launcher.check_run_worker_health(run)
        mock_docker_client.services.list.assert_not_called()

    def test_service_not_found(self, mock_docker_client):
        mock_docker_client.services.get.side_effect = docker.errors.NotFound("gone")
        mock_docker_client.services.list.return_value = []
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "NOT_FOUND"
        assert "svc-123" in result.msg

    def test_stale_service_id_tag_falls_back_to_run_label(self, mock_docker_client):
        # After a resume, the same race can leave the old service's ID in
        # run_body; that service is gone but the new one carries the label.
        mock_docker_client.services.get.side_effect = docker.errors.NotFound("gone")
        service = MagicMock()
        service.id = "svc-resumed"
        service.tasks.return_value = [
            {"UpdatedAt": "2026-01-01T00:00:00Z", "Status": {"State": "running"}},
        ]
        mock_docker_client.services.list.return_value = [service]
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-old"})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "RUNNING"
        mock_docker_client.services.list.assert_called_once_with(
            filters={"label": f"dagster/run_id={run.run_id}"}
        )

    def test_label_fallback_picks_newest_service(self, mock_docker_client):
        old = MagicMock()
        old.attrs = {"CreatedAt": "2026-01-01T00:00:00Z"}
        old.tasks.return_value = [
            {"UpdatedAt": "2026-01-01T00:01:00Z", "Status": {"State": "failed", "Message": "old"}},
        ]
        new = MagicMock()
        new.attrs = {"CreatedAt": "2026-01-01T00:05:00Z"}
        new.tasks.return_value = [
            {"UpdatedAt": "2026-01-01T00:05:00Z", "Status": {"State": "running"}},
        ]
        mock_docker_client.services.list.return_value = [new, old]
        launcher = self._make_launcher(mock_docker_client)
        result = launcher.check_run_worker_health(make_mock_run(tags={}))
        assert result.status.name == "RUNNING"
        mock_docker_client.services.list.return_value = [old, new]
        result = launcher.check_run_worker_health(make_mock_run(tags={}))
        assert result.status.name == "RUNNING"

    def test_task_running(self, mock_docker_client):
        service = MagicMock()
        service.tasks.return_value = [
            {"Status": {"State": "running"}, "UpdatedAt": "2025-01-01T00:00:00Z"},
        ]
        mock_docker_client.services.get.return_value = service
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "RUNNING"

    def test_task_complete_removes_service(self, mock_docker_client):
        service = MagicMock()
        service.tasks.return_value = [
            {"Status": {"State": "complete"}, "UpdatedAt": "2025-01-01T00:00:00Z"},
        ]
        mock_docker_client.services.get.return_value = service
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "SUCCESS"
        service.remove.assert_called_once()

    def test_task_failed(self, mock_docker_client):
        service = MagicMock()
        service.tasks.return_value = [
            {"Status": {"State": "failed", "Message": "OOM killed"}, "UpdatedAt": "2025-01-01T00:00:00Z"},
        ]
        mock_docker_client.services.get.return_value = service
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "FAILED"
        assert "OOM killed" in result.msg

    def test_transitional_state_treated_as_running(self, mock_docker_client):
        service = MagicMock()
        service.tasks.return_value = [
            {"Status": {"State": "preparing"}, "UpdatedAt": "2025-01-01T00:00:00Z"},
        ]
        mock_docker_client.services.get.return_value = service
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "RUNNING"

    def test_picks_latest_task(self, mock_docker_client):
        service = MagicMock()
        service.tasks.return_value = [
            {"Status": {"State": "failed", "Message": "old"}, "UpdatedAt": "2025-01-01T00:00:00Z"},
            {"Status": {"State": "running"}, "UpdatedAt": "2025-01-02T00:00:00Z"},
        ]
        mock_docker_client.services.get.return_value = service
        launcher = self._make_launcher(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        result = launcher.check_run_worker_health(run)
        assert result.status.name == "RUNNING"


class TestRemovalReason:
    """The sweep's decision for one service, from its task state and run record."""

    GRACE = SwarmRunLauncher._FINISHED_RUN_GRACE_SECONDS
    NOW = 1_800_000_000.0

    def _reason(self, task_state, status=None, end_time=None, update_timestamp=None, in_storage=True):
        record = None
        if in_storage:
            kwargs = {"update_timestamp": update_timestamp} if update_timestamp else {}
            record = make_mock_run_record(status=status, end_time=end_time, **kwargs)
        return SwarmRunLauncher._removal_reason(task_state, record, self.NOW)

    @pytest.mark.parametrize("task_state", ("complete", "failed", "rejected", "orphaned", "shutdown"))
    def test_run_not_in_storage_removed_once_task_terminal(self, task_state):
        assert self._reason(task_state, in_storage=False) == f"task {task_state}, run not in storage"

    @pytest.mark.parametrize("task_state", (None, "pending", "preparing", "running"))
    def test_run_not_in_storage_kept_while_task_not_terminal(self, task_state):
        """May belong to another Dagster instance on the same swarm."""
        assert self._reason(task_state, in_storage=False) is None

    @pytest.mark.parametrize("status", (DagsterRunStatus.STARTING, DagsterRunStatus.STARTED))
    @pytest.mark.parametrize("task_state", (None, "new", "pending", "preparing", "running", "complete"))
    def test_run_in_progress_kept(self, status, task_state):
        assert self._reason(task_state, status=status) is None

    @pytest.mark.parametrize("task_state", (None, "pending", "running", "complete"))
    def test_canceling_run_removed(self, task_state):
        """terminate() could not reach Docker; removing the service stops the worker."""
        reason = self._reason(task_state, status=DagsterRunStatus.CANCELING)
        assert reason is not None
        assert reason.startswith("run CANCELING")

    @pytest.mark.parametrize(
        "status", (DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED)
    )
    @pytest.mark.parametrize(
        "task_state", (None, "new", "pending", "assigned", "accepted", "preparing", "starting")
    )
    def test_finished_run_with_task_not_running_removed(self, status, task_state):
        """START_TIMEOUT leaves a FAILURE run whose task never started, holding its IPs."""
        reason = self._reason(task_state, status=status, end_time=self.NOW)
        assert reason == f"run {status.value}, task {task_state or 'not created'}"

    def test_finished_run_running_task_kept_within_grace(self):
        """The worker can still be tearing down after it wrote the run's last event."""
        assert self._reason("running", status=DagsterRunStatus.SUCCESS, end_time=self.NOW - 5) is None

    @pytest.mark.parametrize(
        "status", (DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED)
    )
    def test_finished_run_running_task_removed_after_grace(self, status):
        reason = self._reason("running", status=status, end_time=self.NOW - self.GRACE)
        assert reason == f"run {status.value}, task running"

    def test_grace_falls_back_to_update_timestamp_without_end_time(self):
        """Run storage without the run-stats columns leaves end_time unset."""
        recent = datetime.fromtimestamp(self.NOW - 5, tz=timezone.utc)
        old = datetime.fromtimestamp(self.NOW - self.GRACE - 1, tz=timezone.utc)
        assert self._reason("running", status=DagsterRunStatus.FAILURE, update_timestamp=recent) is None
        assert self._reason("running", status=DagsterRunStatus.FAILURE, update_timestamp=old) is not None

    def test_canceled_run_running_task_removed_without_grace(self):
        """Nothing signalled this worker (force-terminate or the cancel timeout), so
        waiting only lets it keep executing steps."""
        reason = self._reason("running", status=DagsterRunStatus.CANCELED, end_time=self.NOW)
        assert reason == "run CANCELED, task running"


class TestCleanupOrphanedServices:
    """Tests for the sweep: Docker and run storage calls around _removal_reason."""

    def _make_launcher_with_instance(self, mock_docker_client, cleanup_interval=0):
        """Create a launcher with cleanup thread disabled (interval=0) for direct testing."""
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(cleanup_interval=cleanup_interval)
            mock_instance = MagicMock()
            mock_instance.get_run_records.return_value = []
            launcher.register_instance(mock_instance)
            return launcher, mock_instance

    def _make_orphaned_service(self, run_id="abc12345", task_state="complete"):
        """Create a mock Swarm service that looks like an orphan."""
        service = MagicMock()
        service.id = f"svc-{run_id}"
        service.attrs = {"Spec": {"Labels": {"dagster/run_id": run_id}}}
        service.tasks.return_value = [
            {"Status": {"State": task_state}, "UpdatedAt": "2025-01-01T00:00:00Z"},
        ]
        return service

    def test_removes_service_when_run_is_finished(self, mock_docker_client):
        orphan = self._make_orphaned_service(run_id="run-aaa", task_state="complete")
        mock_docker_client.services.list.return_value = [orphan]

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        mock_instance.get_run_records.return_value = [
            make_mock_run_record(run_id="run-aaa", status=DagsterRunStatus.SUCCESS)
        ]

        launcher._cleanup_orphaned_services()

        orphan.remove.assert_called_once()

    def test_removes_service_when_run_not_in_db(self, mock_docker_client):
        orphan = self._make_orphaned_service(run_id="run-deleted", task_state="complete")
        mock_docker_client.services.list.return_value = [orphan]

        launcher, _ = self._make_launcher_with_instance(mock_docker_client)  # run deleted from DB

        launcher._cleanup_orphaned_services()

        orphan.remove.assert_called_once()

    def test_skips_service_when_run_still_in_progress(self, mock_docker_client):
        """Safety: never remove a service if the Dagster run is still active."""
        service = self._make_orphaned_service(run_id="run-active", task_state="complete")
        mock_docker_client.services.list.return_value = [service]

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        mock_instance.get_run_records.return_value = [
            make_mock_run_record(run_id="run-active", status=DagsterRunStatus.STARTED)
        ]

        launcher._cleanup_orphaned_services()

        service.remove.assert_not_called()

    def test_removes_pending_service_of_timed_out_run(self, mock_docker_client):
        """START_TIMEOUT marks the run FAILURE without terminating; its task never left pending."""
        stuck = self._make_orphaned_service(run_id="run-timed-out", task_state="pending")
        mock_docker_client.services.list.return_value = [stuck]

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        mock_instance.get_run_records.return_value = [
            make_mock_run_record(run_id="run-timed-out", status=DagsterRunStatus.FAILURE)
        ]

        launcher._cleanup_orphaned_services()

        stuck.remove.assert_called_once()

    def test_removes_running_worker_of_canceling_run(self, mock_docker_client):
        """terminate() from the webserver leaves the run CANCELING; the sweep stops the worker."""
        service = self._make_orphaned_service(run_id="run-terminated", task_state="running")
        mock_docker_client.services.list.return_value = [service]

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        mock_instance.get_run_records.return_value = [
            make_mock_run_record(run_id="run-terminated", status=DagsterRunStatus.CANCELING)
        ]

        launcher._cleanup_orphaned_services()

        service.remove.assert_called_once()

    def test_looks_up_all_runs_in_one_query(self, mock_docker_client):
        services = [self._make_orphaned_service(run_id=f"run-{i}") for i in (2, 1, 2)]
        mock_docker_client.services.list.return_value = services

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)

        launcher._cleanup_orphaned_services()

        mock_instance.get_run_records.assert_called_once()
        assert mock_instance.get_run_records.call_args.kwargs["filters"].run_ids == ["run-1", "run-2"]
        mock_instance.get_run_by_id.assert_not_called()

    def test_skips_sweep_when_run_storage_unreadable(self, mock_docker_client):
        """A failed lookup must not make every run look deleted."""
        orphan = self._make_orphaned_service(run_id="run-aaa", task_state="complete")
        mock_docker_client.services.list.return_value = [orphan]

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        mock_instance.get_run_records.side_effect = Exception("database is locked")

        launcher._cleanup_orphaned_services()

        orphan.remove.assert_not_called()

    def test_no_storage_query_without_run_ids(self, mock_docker_client):
        """With no run IDs there is nothing to look up (and RunsFilter(run_ids=[]) raises)."""
        unlabeled = MagicMock()
        unlabeled.attrs = {"Spec": {"Labels": {"dagster/run_id": ""}}}
        unlabeled.tasks.return_value = [
            {"Status": {"State": "complete"}, "UpdatedAt": "2025-01-01T00:00:00Z"},
        ]
        mock_docker_client.services.list.return_value = [unlabeled]

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)

        launcher._cleanup_orphaned_services()

        mock_instance.get_run_records.assert_not_called()
        unlabeled.remove.assert_called_once()

    def test_null_labels_do_not_abort_sweep(self, mock_docker_client):
        odd = MagicMock()
        odd.attrs = {"Spec": {"Labels": None}}
        odd.tasks.return_value = []
        orphan = self._make_orphaned_service(run_id="run-aaa", task_state="complete")
        mock_docker_client.services.list.return_value = [odd, orphan]

        launcher, _ = self._make_launcher_with_instance(mock_docker_client)

        launcher._cleanup_orphaned_services()

        orphan.remove.assert_called_once()

    def test_handles_already_removed_service(self, mock_docker_client):
        """NotFound during remove is silently ignored (another path cleaned it)."""
        orphan = self._make_orphaned_service(run_id="run-ccc", task_state="failed")
        orphan.remove.side_effect = docker.errors.NotFound("already gone")
        mock_docker_client.services.list.return_value = [orphan]

        launcher, _ = self._make_launcher_with_instance(mock_docker_client)

        # Should not raise
        launcher._cleanup_orphaned_services()

    def test_handles_api_error_on_list(self, mock_docker_client):
        mock_docker_client.services.list.side_effect = docker.errors.APIError("connection refused")

        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)

        # Should not raise
        launcher._cleanup_orphaned_services()

    def test_cleans_all_terminal_states(self, mock_docker_client):
        """All terminal task states trigger cleanup."""
        services = []
        for state in ("complete", "failed", "rejected", "orphaned", "shutdown"):
            svc = self._make_orphaned_service(run_id=f"run-{state}", task_state=state)
            services.append(svc)
        mock_docker_client.services.list.return_value = services

        launcher, _ = self._make_launcher_with_instance(mock_docker_client)  # all deleted

        launcher._cleanup_orphaned_services()

        for svc in services:
            svc.remove.assert_called_once()


class TestCleanupThread:
    """Tests for the background cleanup thread lifecycle."""

    def test_register_instance_starts_thread(self, mock_docker_client):
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(cleanup_interval=300)
            assert launcher._cleanup_thread is None

            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)

            assert launcher._cleanup_thread is not None
            assert launcher._cleanup_thread.is_alive()
            assert launcher._cleanup_thread.daemon is True
            assert launcher._cleanup_thread.name == "swarm-service-cleanup"

            launcher.dispose()

    def test_register_instance_no_thread_when_disabled(self, mock_docker_client):
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(cleanup_interval=0)
            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)

            assert launcher._cleanup_thread is None
            assert launcher._cleanup_shutdown is None

    def test_dispose_stops_thread(self, mock_docker_client):
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(cleanup_interval=300)
            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)

            thread = launcher._cleanup_thread
            assert thread.is_alive()

            launcher.dispose()

            assert not thread.is_alive()
            assert launcher._cleanup_thread is None

    def test_dispose_safe_when_no_thread(self, mock_docker_client):
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(cleanup_interval=0)
            # Should not raise
            launcher.dispose()

    def test_thread_calls_cleanup(self, mock_docker_client):
        """Verify the background thread actually fires _cleanup_orphaned_services."""
        mock_docker_client.services.list.return_value = []

        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(cleanup_interval=1)  # 1 second for test speed
            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)

            # Wait for at least one cleanup cycle
            time.sleep(1.5)

            launcher.dispose()

        assert mock_docker_client.services.list.call_count >= 1


class TestTerminate:
    @pytest.fixture(autouse=True)
    def _docker_socket_present(self):
        with patch("dagster_docker_swarm.run_launcher._missing_docker_socket_path", return_value=None):
            yield

    def _make_launcher_with_instance(self, mock_docker_client):
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(cleanup_interval=0)
            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)
            return launcher, mock_instance

    def test_terminate_finished_run(self, mock_docker_client):
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        run = make_mock_run(is_finished=True)
        mock_instance.get_run_by_id.return_value = run
        assert launcher.terminate(run.run_id) is False

    def test_terminate_no_service(self, mock_docker_client):
        mock_docker_client.services.get.side_effect = docker.errors.NotFound("gone")
        mock_docker_client.services.list.return_value = []
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        mock_instance.get_run_by_id.return_value = run
        assert launcher.terminate(run.run_id) is False

    def test_terminate_success(self, mock_docker_client):
        service = MagicMock()
        mock_docker_client.services.get.return_value = service
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        mock_instance.get_run_by_id.return_value = run
        assert launcher.terminate(run.run_id) is True
        service.remove.assert_called_once()

    def test_terminate_without_tag_uses_run_label(self, mock_docker_client):
        service = MagicMock()
        mock_docker_client.services.list.return_value = [service]
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        run = make_mock_run(tags={})
        mock_instance.get_run_by_id.return_value = run
        assert launcher.terminate(run.run_id) is True
        service.remove.assert_called_once()
        mock_docker_client.services.list.assert_called_once_with(
            filters={"label": f"dagster/run_id={run.run_id}"}
        )

    def test_terminate_service_already_removed(self, mock_docker_client):
        """The cleanup sweep got there first: the worker is stopping either way."""
        service = MagicMock()
        service.remove.side_effect = docker.errors.NotFound("gone")
        mock_docker_client.services.get.return_value = service
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        mock_instance.get_run_by_id.return_value = run
        assert launcher.terminate(run.run_id) is True

    @pytest.mark.parametrize("failing_call", ("lookup", "remove"))
    def test_terminate_docker_error_hands_off_to_cleanup(self, mock_docker_client, failing_call):
        """Raising would fail a cancelling backfill or abandon a bulk terminate;
        the run is CANCELING, so the sweep stops the worker once Docker answers."""
        error = docker.errors.APIError("Service Unavailable", response=MagicMock(status_code=503))
        service = MagicMock()
        if failing_call == "lookup":
            mock_docker_client.services.get.side_effect = error
        else:
            mock_docker_client.services.get.return_value = service
            service.remove.side_effect = error
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        launcher._cleanup_interval = 300
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        mock_instance.get_run_by_id.return_value = run

        assert launcher.terminate(run.run_id) is True

        mock_instance.report_run_canceling.assert_called_once_with(run)
        message = mock_instance.report_engine_event.call_args.kwargs["message"]
        assert "Docker error (503)" in message
        assert "every 300s" in message

    def test_terminate_docker_error_with_cleanup_disabled(self, mock_docker_client):
        mock_docker_client.services.get.side_effect = docker.errors.APIError("boom")
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        mock_instance.get_run_by_id.return_value = run

        assert launcher.terminate(run.run_id) is False

        message = mock_instance.report_engine_event.call_args.kwargs["message"]
        assert "cleanup is disabled" in message

    def test_terminate_without_socket_hands_off_to_cleanup(self, mock_docker_client):
        """In the webserver: leave the run CANCELING for the daemon's sweep."""
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        launcher._cleanup_interval = 300  # as configured for the daemon; no thread needed here
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        mock_instance.get_run_by_id.return_value = run

        with patch(
            "dagster_docker_swarm.run_launcher._missing_docker_socket_path",
            return_value="/var/run/docker.sock",
        ):
            assert launcher.terminate(run.run_id) is True

        mock_instance.report_run_canceling.assert_called_once_with(run)
        message = mock_instance.report_engine_event.call_args.kwargs["message"]
        assert "/var/run/docker.sock" in message
        assert "every 300s" in message
        mock_docker_client.services.get.assert_not_called()
        mock_docker_client.services.list.assert_not_called()

    def test_terminate_without_socket_and_cleanup_disabled(self, mock_docker_client):
        """Nothing will ever stop the worker, so report failure."""
        launcher, mock_instance = self._make_launcher_with_instance(mock_docker_client)
        run = make_mock_run(tags={SWARM_SERVICE_ID_TAG: "svc-123"})
        mock_instance.get_run_by_id.return_value = run

        with patch(
            "dagster_docker_swarm.run_launcher._missing_docker_socket_path",
            return_value="/var/run/docker.sock",
        ):
            assert launcher.terminate(run.run_id) is False

        message = mock_instance.report_engine_event.call_args.kwargs["message"]
        assert "cleanup is disabled" in message
        mock_docker_client.services.get.assert_not_called()


class TestLaunchService:
    """Tests for launch_run, resume_run, and _launch_service_with_command."""

    def _make_launcher_with_instance(self, mock_docker_client, **launcher_kwargs):
        launcher_kwargs.setdefault("cleanup_interval", 0)
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(**launcher_kwargs)
            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)
            return launcher, mock_instance

    def _make_context(self, run, origin, context_cls="launch"):
        context = MagicMock()
        context.dagster_run = run
        context.job_code_origin = origin
        return context

    def _setup_create(self, mock_docker_client, service_id="svc-new-123"):
        mock_service = MagicMock()
        mock_service.id = service_id
        mock_docker_client.services.create.return_value = mock_service
        return mock_service

    def test_launch_run_uses_args_not_command(self, mock_docker_client):
        """The dagster command must be passed as args= (CMD), not command= (ENTRYPOINT)."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(mock_docker_client, image="img:v1")
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(context)

        call_kwargs = mock_docker_client.services.create.call_args
        assert "args" in call_kwargs.kwargs
        assert call_kwargs.kwargs["args"] == ["dagster", "api", "execute_run"]
        assert "command" not in call_kwargs.kwargs

    def test_resume_run_uses_args_not_command(self, mock_docker_client):
        """resume_run should also use args= not command=."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(mock_docker_client, image="img:v1")
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ResumeRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "resume_run"]
            launcher.resume_run(context)

        call_kwargs = mock_docker_client.services.create.call_args
        assert "args" in call_kwargs.kwargs
        assert call_kwargs.kwargs["args"] == ["dagster", "api", "resume_run"]
        assert "command" not in call_kwargs.kwargs

    def test_launch_run_passes_env_vars(self, mock_docker_client):
        """Env vars from config are resolved and passed to the service."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1", env_vars=["FOO=bar", "BAZ=qux"],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(context)

        call_kwargs = mock_docker_client.services.create.call_args.kwargs
        env_list = call_kwargs["env"]
        env_dict = dict(item.split("=", 1) for item in env_list)
        assert env_dict["FOO"] == "bar"
        assert env_dict["BAZ"] == "qux"
        assert env_dict["DAGSTER_RUN_JOB_NAME"] == "my_job"

    def test_launch_run_passes_mounts(self, mock_docker_client):
        """Mounts with driver_config are correctly constructed."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            mounts=[{
                "target": "/data",
                "source": "my_vol",
                "type": "volume",
                "driver_config": {"Name": "local", "Options": {"type": "nfs"}},
            }],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(context)

        call_kwargs = mock_docker_client.services.create.call_args.kwargs
        mounts = call_kwargs["mounts"]
        assert len(mounts) == 1
        assert mounts[0]["Target"] == "/data"
        assert mounts[0]["Source"] == "my_vol"

    def test_launch_run_passes_networks(self, mock_docker_client):
        """Networks are forwarded to services.create."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1", networks=["net-a", "net-b"],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(context)

        call_kwargs = mock_docker_client.services.create.call_args.kwargs
        assert call_kwargs["networks"] == ["net-a", "net-b"]

    def test_launch_run_passes_service_kwargs(self, mock_docker_client):
        """Extra service_kwargs are spread into services.create."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1", service_kwargs={"user": "dagster"},
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(context)

        call_kwargs = mock_docker_client.services.create.call_args.kwargs
        assert call_kwargs["user"] == "dagster"

    def test_service_kwargs_labels_merged_launcher_labels_win(self, mock_docker_client):
        """A user's labels reach the service; the launcher's dagster/* labels cannot be replaced."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            service_kwargs={"labels": {"app": "dagster", "dagster/run_id": "someone-else"}},
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(self._make_context(run, origin))

        assert mock_docker_client.services.create.call_args.kwargs["labels"] == {
            "app": "dagster",
            "dagster/run_id": run.run_id,
            "dagster/job_name": "my_job",
        }

    @pytest.mark.parametrize(
        "service_kwargs, expected",
        [
            ({"env": ["A=1"]}, "env (use env_vars)"),
            ({"restart_policy": {"Condition": "any"}}, "restart_policy (Swarm must never restart a run)"),
            ({"mode": {}, "networks": ["n"]}, "mode (each run is a single replica), networks (use networks)"),
            ({"labels": ["app=dagster"]}, "service_kwargs.labels must map each label to its value, not be a list"),
            (
                {"resources": {"mem_limit": "16g", "Limits": {"MemoryBytes": 1}}},
                "service_kwargs.resources has keys the Docker engine ignores: mem_limit,",
            ),
        ],
    )
    def test_service_kwargs_set_by_launcher_rejected(self, mock_docker_client, service_kwargs, expected):
        """A key the launcher passes itself fails the launch with a named error, before any Docker call."""
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1", service_kwargs=service_kwargs,
        )
        origin = make_mock_job_code_origin(container_image="img:v1")

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            with pytest.raises(DagsterInvariantViolationError, match=re.escape(expected)):
                launcher.launch_run(self._make_context(make_mock_run(), origin))

        mock_docker_client.services.create.assert_not_called()

    def test_service_kwargs_engine_shaped_resources_passed_through(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        resources = {
            "Reservations": {"MemoryBytes": 2147483648, "NanoCPUs": 500000000},
            "Limits": {"MemoryBytes": 17179869184, "NanoCPUs": 4000000000},
        }
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1", service_kwargs={"resources": resources},
        )
        origin = make_mock_job_code_origin(container_image="img:v1")

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(self._make_context(make_mock_run(), origin))

        assert mock_docker_client.services.create.call_args.kwargs["resources"] == resources

    def test_mount_options_passed_through(self, mock_docker_client, caplog):
        """read_only and the other Mount options are honoured; a tmpfs mount needs no source."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            mounts=[
                {"target": "/ref", "source": "/srv/ref", "type": "bind", "read_only": True},
                {"target": "/scratch", "type": "tmpfs", "tmpfs_size": 1024},
                {"target": "/data", "source": "vol", "readonly": True},
            ],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            with caplog.at_level(logging.WARNING, logger="dagster_docker_swarm"):
                launcher.launch_run(self._make_context(make_mock_run(), origin))

        bind, tmpfs, volume = mock_docker_client.services.create.call_args.kwargs["mounts"]
        assert bind["ReadOnly"] is True
        assert tmpfs["Source"] is None
        assert tmpfs["TmpfsOptions"] == {"SizeBytes": 1024}
        assert volume["ReadOnly"] is False
        assert "Ignoring unknown option(s) ['readonly'] on the mount at /data" in caplog.text

    def test_launch_run_reports_engine_event_and_tags(self, mock_docker_client):
        """Engine event is reported and service ID / image tags are added to the run."""
        self._setup_create(mock_docker_client, service_id="svc-abc")
        launcher, mock_instance = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1",
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(context)

        mock_instance.report_engine_event.assert_called_once()
        mock_instance.add_run_tags.assert_called_once()
        tag_args = mock_instance.add_run_tags.call_args
        tags = tag_args[0][1]
        assert tags[SWARM_SERVICE_ID_TAG] == "svc-abc"

    def test_launch_run_service_name_format(self, mock_docker_client):
        """Service name is dagster-run-{first 8 chars of run_id}."""
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(mock_docker_client, image="img:v1")
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run(run_id="abcdef12-3456-7890-abcd-ef1234567890")
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(context)

        call_kwargs = mock_docker_client.services.create.call_args.kwargs
        assert call_kwargs["name"] == "dagster-run-abcdef12"

    def test_launch_run_api_error_propagates(self, mock_docker_client):
        """Docker API errors during service creation bubble up."""
        mock_docker_client.services.create.side_effect = docker.errors.APIError("create failed")
        launcher, _ = self._make_launcher_with_instance(mock_docker_client, image="img:v1")
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = make_mock_run()
        context = self._make_context(run, origin)

        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            with pytest.raises(docker.errors.APIError, match="create failed"):
                launcher.launch_run(context)


def _attach_origin(run, origin):
    """Wire the code origin onto the run so create_for_run can find container_context."""
    run.job_code_origin = origin
    return run


def _mock_swarm_secret(name, secret_id=None):
    s = MagicMock()
    s.name = name
    s.id = secret_id or f"id-{name}"
    return s


class TestPlacement:
    """`placement: least-reserved` pins a run's service to a node, and never fails its launch."""

    _KWARGS = {
        "constraints": ["node.role == worker"],
        "resources": {"Reservations": {"NanoCPUs": 1_000_000_000, "MemoryBytes": 1}},
    }

    def _created_with(self, mock_docker_client, nodes, tasks=(), **launcher_kwargs):
        """Launch a run and return the keyword arguments its service was created with."""
        mock_docker_client.api.nodes.side_effect = nodes if isinstance(nodes, Exception) else [nodes]
        mock_docker_client.api.tasks.return_value = list(tasks)
        mock_docker_client.services.create.return_value.id = "svc-1"
        launcher = SwarmRunLauncher(cleanup_interval=0, **launcher_kwargs)
        instance = MagicMock()  # the launcher holds only a weak reference
        launcher.register_instance(instance)
        context = SwarmContainerContext(service_kwargs=launcher.service_kwargs)
        launcher._launch_service_with_command(make_mock_run(), "img:v1", ["dagster"], context)
        return mock_docker_client.services.create.call_args.kwargs

    def test_pins_the_run_beside_its_own_constraints(self, mock_docker_client):
        nodes, tasks = [make_node("a"), make_node("b")], [make_task("a", cpus=1)]
        created = self._created_with(
            mock_docker_client, nodes, tasks, placement="least-reserved", service_kwargs=self._KWARGS
        )
        assert created["constraints"] == ["node.role == worker", "node.id == b"]
        assert created["resources"] == self._KWARGS["resources"]
        assert self._KWARGS["constraints"] == ["node.role == worker"]

    @pytest.mark.parametrize(
        "nodes, constraints",
        [
            ([make_node("a", cpus=0.5)], ["node.role == worker"]),
            ([make_node("a")], ["node.ip == 10.0.0.1"]),
            (docker.errors.APIError("swarm has no leader"), ["node.role == worker"]),
        ],
        ids=["no room", "unsupported constraint", "docker error"],
    )
    def test_leaves_the_run_to_swarm_when_it_cannot_choose(self, mock_docker_client, nodes, constraints):
        kwargs = {**self._KWARGS, "constraints": constraints}
        created = self._created_with(mock_docker_client, nodes, placement="least-reserved", service_kwargs=kwargs)
        assert created["constraints"] == constraints

    @pytest.mark.parametrize(
        "own",
        [{"platforms": [("arm64", "linux")]}, {"preferences": [("spread", "node.labels.zone")]}],
        ids=["platforms", "preferences"],
    )
    def test_leaves_a_run_with_its_own_placement_to_swarm(self, mock_docker_client, own):
        kwargs = {**self._KWARGS, **own}
        created = self._created_with(
            mock_docker_client, [make_node("a")], placement="least-reserved", service_kwargs=kwargs
        )
        assert {key: created[key] for key in kwargs} == kwargs

    def test_a_run_left_to_swarm_does_not_hold_up_other_launches(self, mock_docker_client):
        launcher = SwarmRunLauncher(cleanup_interval=0, placement="least-reserved", service_kwargs=self._KWARGS)
        instance = MagicMock()  # the launcher holds only a weak reference
        launcher.register_instance(instance)
        mock_docker_client.api.nodes.side_effect = docker.errors.APIError("swarm has no leader")
        context = SwarmContainerContext(service_kwargs=self._KWARGS)
        both_creating = threading.Barrier(2, timeout=5)

        def create(**_):
            both_creating.wait()
            return MagicMock(id="svc-1")

        mock_docker_client.services.create.side_effect = create

        def launch(_):
            launcher._launch_service_with_command(make_mock_run(), "img:v1", ["dagster"], context)

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(launch, range(2)))

    def test_a_run_counts_once_from_its_launch_on(self, mock_docker_client):
        launcher = SwarmRunLauncher(cleanup_interval=0, placement="least-reserved", service_kwargs=self._KWARGS)
        instance = MagicMock()  # the launcher holds only a weak reference
        launcher.register_instance(instance)
        mock_docker_client.api.nodes.return_value = [make_node("a", cpus=8), make_node("b", cpus=7.5)]
        context = SwarmContainerContext(service_kwargs=self._KWARGS)

        def launch(service_id, listed):
            mock_docker_client.api.tasks.return_value = listed
            mock_docker_client.services.create.return_value.id = service_id
            launcher._launch_service_with_command(make_mock_run(), "img:v1", ["dagster"], context)
            return mock_docker_client.services.create.call_args.kwargs["constraints"][-1]

        assert launch("first", listed=[]) == "node.id == a"
        assert launch("second", listed=[]) == "node.id == b"
        # Counted twice, "first" would leave "a" with 6 CPUs against "b"'s 6.5.
        assert launch("third", listed=[make_task("a", cpus=1, service_id="first")]) == "node.id == a"

    def test_by_default_swarm_places_runs_without_a_lookup(self, mock_docker_client):
        created = self._created_with(mock_docker_client, [make_node("a")], service_kwargs=self._KWARGS)
        assert created["constraints"] == ["node.role == worker"]
        mock_docker_client.api.nodes.assert_not_called()

    def test_unknown_placement_is_refused(self):
        with pytest.raises(DagsterInvariantViolationError, match="placement must be one of"):
            SwarmRunLauncher(placement="random")


class TestLaunchServiceWithContainerContext:
    """Tests for the per-code-location container_context merge flow (DAG-74)."""

    def _make_launcher_with_instance(self, mock_docker_client, **launcher_kwargs):
        launcher_kwargs.setdefault("cleanup_interval", 0)
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(**launcher_kwargs)
            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)
            return launcher, mock_instance

    def _make_context(self, run, origin):
        context = MagicMock()
        context.dagster_run = run
        context.job_code_origin = origin
        return context

    def _setup_create(self, mock_docker_client, service_id="svc-new-123"):
        mock_service = MagicMock()
        mock_service.id = service_id
        mock_docker_client.services.create.return_value = mock_service

    def _launch(self, launcher, run, origin):
        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(self._make_context(run, origin))

    def test_code_location_env_vars_appended(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1", env_vars=["INSTANCE=1"],
        )
        origin = make_mock_job_code_origin(
            container_image="img:v1",
            container_context={DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {"env_vars": ["CL=2"]}},
        )
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        env_list = mock_docker_client.services.create.call_args.kwargs["env"]
        env_dict = dict(item.split("=", 1) for item in env_list)
        assert env_dict["INSTANCE"] == "1"
        assert env_dict["CL"] == "2"

    def test_code_location_networks_appended(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client, image="img:v1", networks=["net-instance"],
        )
        origin = make_mock_job_code_origin(
            container_image="img:v1",
            container_context={DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {"networks": ["net-cl"]}},
        )
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        assert mock_docker_client.services.create.call_args.kwargs["networks"] == [
            "net-instance",
            "net-cl",
        ]

    def test_code_location_registry_replaces_instance_and_logs_in(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            registry={"url": "old.io", "username": "u1", "password": "p1"},
        )
        origin = make_mock_job_code_origin(
            container_image="img:v1",
            container_context={
                DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {
                    "registry": {"url": "new.io", "username": "u2", "password": "p2"},
                },
            },
        )
        run = _attach_origin(make_mock_run(), origin)

        # Reset login call history that earlier register_instance may have triggered.
        mock_docker_client.login.reset_mock()
        self._launch(launcher, run, origin)

        # Registry login uses the merged (code-location) registry, not the instance one.
        login_kwargs = mock_docker_client.login.call_args.kwargs
        assert login_kwargs["registry"] == "new.io"
        assert login_kwargs["username"] == "u2"

    def test_code_location_mounts_appended(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            mounts=[{"target": "/instance", "source": "vol_i", "type": "volume"}],
        )
        origin = make_mock_job_code_origin(
            container_image="img:v1",
            container_context={
                DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {
                    "mounts": [{"target": "/cl", "source": "vol_c", "type": "volume"}],
                },
            },
        )
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        mounts = mock_docker_client.services.create.call_args.kwargs["mounts"]
        targets = sorted(m["Target"] for m in mounts)
        assert targets == ["/cl", "/instance"]

    def test_code_location_service_kwargs_shallow_merge(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            service_kwargs={"user": "dagster", "hostname": "instance"},
        )
        origin = make_mock_job_code_origin(
            container_image="img:v1",
            container_context={
                DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {
                    "service_kwargs": {"hostname": "cl", "stop_grace_period": 30},
                },
            },
        )
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        kwargs = mock_docker_client.services.create.call_args.kwargs
        assert kwargs["user"] == "dagster"
        assert kwargs["hostname"] == "cl"
        assert kwargs["stop_grace_period"] == 30


class TestLaunchServiceSecrets:
    """Tests for secrets resolution and SecretReference attachment (DAG-74)."""

    def _make_launcher_with_instance(self, mock_docker_client, **launcher_kwargs):
        launcher_kwargs.setdefault("cleanup_interval", 0)
        with patch("docker.client.from_env", return_value=mock_docker_client):
            launcher = SwarmRunLauncher(**launcher_kwargs)
            mock_instance = MagicMock()
            launcher.register_instance(mock_instance)
            return launcher, mock_instance

    def _make_context(self, run, origin):
        context = MagicMock()
        context.dagster_run = run
        context.job_code_origin = origin
        return context

    def _setup_create(self, mock_docker_client):
        mock_service = MagicMock()
        mock_service.id = "svc-new-123"
        mock_docker_client.services.create.return_value = mock_service

    def _setup_secrets(self, mock_docker_client, name_to_id):
        """Make client.secrets.list filter-by-name return matching mocked secrets."""

        def _list(filters=None):
            wanted = (filters or {}).get("name")
            return [_mock_swarm_secret(n, sid) for n, sid in name_to_id.items() if n == wanted]

        mock_docker_client.secrets.list.side_effect = _list

    def _launch(self, launcher, run, origin):
        with patch("dagster_docker_swarm.run_launcher.ExecuteRunArgs") as MockArgs:
            MockArgs.return_value.get_command_args.return_value = ["dagster", "api", "execute_run"]
            launcher.launch_run(self._make_context(run, origin))

    def test_launcher_level_secrets_attached(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        self._setup_secrets(mock_docker_client, {"my_secret": "id-my_secret"})
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            secrets=[{"secret_name": "my_secret", "filename": "MY_SECRET"}],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        refs = mock_docker_client.services.create.call_args.kwargs["secrets"]
        assert len(refs) == 1
        # SecretReference is a dict-like; assert the materialized fields.
        assert refs[0]["SecretName"] == "my_secret"
        assert refs[0]["SecretID"] == "id-my_secret"
        assert refs[0]["File"]["Name"] == "MY_SECRET"

    def test_code_location_secrets_attached(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        self._setup_secrets(mock_docker_client, {"cl_secret": "id-cl_secret"})
        launcher, _ = self._make_launcher_with_instance(mock_docker_client, image="img:v1")
        origin = make_mock_job_code_origin(
            container_image="img:v1",
            container_context={
                DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {
                    "secrets": [{"secret_name": "cl_secret"}],
                },
            },
        )
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        refs = mock_docker_client.services.create.call_args.kwargs["secrets"]
        assert len(refs) == 1
        assert refs[0]["SecretName"] == "cl_secret"

    def test_secrets_merged_from_both_layers(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        self._setup_secrets(
            mock_docker_client,
            {"instance_secret": "id-i", "cl_secret": "id-c"},
        )
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            secrets=[{"secret_name": "instance_secret"}],
        )
        origin = make_mock_job_code_origin(
            container_image="img:v1",
            container_context={
                DOCKER_SWARM_CONTAINER_CONTEXT_KEY: {
                    "secrets": [{"secret_name": "cl_secret"}],
                },
            },
        )
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        refs = mock_docker_client.services.create.call_args.kwargs["secrets"]
        names = sorted(r["SecretName"] for r in refs)
        assert names == ["cl_secret", "instance_secret"]

    def test_missing_secret_raises_before_create(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        self._setup_secrets(mock_docker_client, {})  # no secrets exist on the swarm
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            secrets=[{"secret_name": "nope"}],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = _attach_origin(make_mock_run(), origin)

        with pytest.raises(DagsterInvariantViolationError, match="'nope'"):
            self._launch(launcher, run, origin)

        mock_docker_client.services.create.assert_not_called()

    def test_filename_defaults_to_secret_name(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        self._setup_secrets(mock_docker_client, {"only_name": "id-only_name"})
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            secrets=[{"secret_name": "only_name"}],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        refs = mock_docker_client.services.create.call_args.kwargs["secrets"]
        assert refs[0]["File"]["Name"] == "only_name"

    def test_no_secrets_configured_passes_empty_list(self, mock_docker_client):
        self._setup_create(mock_docker_client)
        launcher, _ = self._make_launcher_with_instance(mock_docker_client, image="img:v1")
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = _attach_origin(make_mock_run(), origin)
        self._launch(launcher, run, origin)

        assert mock_docker_client.services.create.call_args.kwargs["secrets"] == []
        # No filter-by-name calls when there are no secrets to resolve.
        mock_docker_client.secrets.list.assert_not_called()

    def test_substring_name_match_rejected(self, mock_docker_client):
        """client.secrets.list may return prefix/substring matches — we require exact name."""
        self._setup_create(mock_docker_client)
        mock_docker_client.secrets.list.return_value = [
            _mock_swarm_secret("my_secret_v2"),  # close but not equal
        ]
        launcher, _ = self._make_launcher_with_instance(
            mock_docker_client,
            image="img:v1",
            secrets=[{"secret_name": "my_secret"}],
        )
        origin = make_mock_job_code_origin(container_image="img:v1")
        run = _attach_origin(make_mock_run(), origin)

        with pytest.raises(DagsterInvariantViolationError, match="'my_secret'"):
            self._launch(launcher, run, origin)


class TestMissingDockerSocketPath:
    """Unit tests for the socket-missing discriminator."""

    def test_default_path_when_docker_host_unset(self, monkeypatch):
        monkeypatch.delenv("DOCKER_HOST", raising=False)
        with patch("os.path.exists", return_value=False):
            assert _missing_docker_socket_path() == DEFAULT_DOCKER_SOCKET_PATH

    def test_none_when_default_socket_exists(self, monkeypatch):
        monkeypatch.delenv("DOCKER_HOST", raising=False)
        with patch("os.path.exists", return_value=True):
            assert _missing_docker_socket_path() is None

    @pytest.mark.parametrize(
        "docker_host,expected",
        [
            ("unix:///var/run/docker.sock", "/var/run/docker.sock"),
            ("unix:///custom/docker.sock", "/custom/docker.sock"),
            ("http+unix:///var/run/docker.sock", "/var/run/docker.sock"),
            ("unix://", DEFAULT_DOCKER_SOCKET_PATH),
            ("", DEFAULT_DOCKER_SOCKET_PATH),
        ],
    )
    def test_unix_schemes_resolve_to_path(self, monkeypatch, docker_host, expected):
        monkeypatch.setenv("DOCKER_HOST", docker_host)
        with patch("os.path.exists", return_value=False):
            assert _missing_docker_socket_path() == expected

    @pytest.mark.parametrize("docker_host", ["tcp://swarm-manager:2375", "ssh://user@host"])
    def test_non_unix_transport_is_not_classified(self, monkeypatch, docker_host):
        """Remote transports have no socket to check — treat as transient."""
        monkeypatch.setenv("DOCKER_HOST", docker_host)
        with patch("os.path.exists", return_value=False):
            assert _missing_docker_socket_path() is None


class TestCleanupWithoutDockerSocket:
    """Regression tests for the webserver case: no Docker socket in this process.

    Before 0.2.1 the cleanup thread raised DockerException every
    cleanup_interval, forever, in every process that loads the instance without
    the socket mounted (notably the Dagster webserver).
    """

    SOCKET_ERROR = docker.errors.DockerException(
        "Error while fetching server API version: "
        "('Connection aborted.', FileNotFoundError(2, 'No such file or directory'))"
    )

    def test_sweep_raises_sentinel_when_socket_missing(self):
        launcher = SwarmRunLauncher(cleanup_interval=0)
        launcher.register_instance(MagicMock())

        with (
            patch("docker.client.from_env", side_effect=self.SOCKET_ERROR),
            patch("dagster_docker_swarm.run_launcher._missing_docker_socket_path", return_value="/var/run/docker.sock"),
            pytest.raises(_MissingDockerSocketError) as excinfo,
        ):
            launcher._cleanup_orphaned_services()

        assert excinfo.value.socket_path == "/var/run/docker.sock"

    def test_sweep_swallows_client_error_when_socket_present(self):
        """Socket exists but the client failed: transient, no sentinel raised."""
        launcher = SwarmRunLauncher(cleanup_interval=0)
        launcher.register_instance(MagicMock())

        with (
            patch("docker.client.from_env", side_effect=self.SOCKET_ERROR),
            patch("dagster_docker_swarm.run_launcher._missing_docker_socket_path", return_value=None),
        ):
            launcher._cleanup_orphaned_services()  # should not raise

    def test_thread_stops_after_one_warning_when_socket_missing(self, caplog):
        caplog.set_level(logging.WARNING, logger="dagster_docker_swarm")

        with (
            patch("docker.client.from_env", side_effect=self.SOCKET_ERROR) as mock_from_env,
            patch("dagster_docker_swarm.run_launcher._missing_docker_socket_path", return_value="/var/run/docker.sock"),
        ):
            launcher = SwarmRunLauncher(cleanup_interval=1)
            launcher.register_instance(MagicMock())
            thread = launcher._cleanup_thread

            thread.join(timeout=10)
            assert not thread.is_alive(), "cleanup thread should exit when the socket is missing"

            launcher.dispose()

        assert mock_from_env.call_count == 1, "should not retry a permanently missing socket"

        disabled = [r for r in caplog.records if "cleanup disabled" in r.getMessage()]
        assert len(disabled) == 1
        assert "/var/run/docker.sock" in disabled[0].getMessage()

    def test_thread_survives_transient_docker_error(self):
        """A daemon hiccup must not disable cleanup — the thread keeps retrying."""
        with (
            patch("docker.client.from_env", side_effect=self.SOCKET_ERROR) as mock_from_env,
            patch("dagster_docker_swarm.run_launcher._missing_docker_socket_path", return_value=None),
        ):
            launcher = SwarmRunLauncher(cleanup_interval=1)
            launcher.register_instance(MagicMock())
            thread = launcher._cleanup_thread

            deadline = time.time() + 10
            while mock_from_env.call_count < 2 and time.time() < deadline:
                time.sleep(0.05)

            assert mock_from_env.call_count >= 2, "transient errors should be retried each interval"
            assert thread.is_alive(), "thread must stay alive across transient errors"

            launcher.dispose()

        assert not thread.is_alive()
