from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
from dagster._core.storage.dagster_run import FINISHED_STATUSES


def make_mock_run(run_id="abc12345-def6-7890-abcd-ef1234567890", job_name="my_job", tags=None, is_finished=False):
    """Create a mock DagsterRun."""
    run = MagicMock()
    run.run_id = run_id
    run.job_name = job_name
    run.tags = tags or {}
    run.is_finished = is_finished
    return run


def make_mock_run_record(
    run_id="abc12345-def6-7890-abcd-ef1234567890",
    status=None,
    end_time=None,
    update_timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc),
):
    """Create a mock RunRecord. is_finished follows Dagster's own FINISHED_STATUSES."""
    record = MagicMock()
    record.dagster_run = make_mock_run(run_id=run_id, is_finished=status in FINISHED_STATUSES)
    record.dagster_run.status = status
    record.end_time = end_time
    record.update_timestamp = update_timestamp
    return record


def make_mock_job_code_origin(container_image=None, container_context=None):
    """Create a mock job code origin."""
    origin = MagicMock()
    origin.repository_origin.container_image = container_image
    origin.repository_origin.container_context = container_context
    return origin


GIB = 2**30


def make_node(node_id, cpus=8, gib=32, role="worker", state="ready", availability="active", labels=None):
    return {
        "ID": node_id,
        "Spec": {"Role": role, "Availability": availability, "Labels": labels},
        "Status": {"State": state},
        "Description": {
            "Hostname": f"Host-{node_id}",
            "Platform": {"OS": "linux", "Architecture": "x86_64"},
            "Resources": {"NanoCPUs": int(cpus * 1e9), "MemoryBytes": gib * GIB},
            "Engine": {},
        },
    }


def make_task(node_id, cpus=0.0, gib=0, state="running", constraints=None, service_id="svc"):
    task = {
        "ServiceID": service_id,
        "Status": {"State": state},
        "Spec": {"Resources": {"Reservations": reserve(cpus, gib)}, "Placement": {"Constraints": constraints}},
    }
    return {**task, "NodeID": node_id} if node_id else task


def reserve(cpus=1.0, gib=1):
    return {"NanoCPUs": int(cpus * 1e9), "MemoryBytes": gib * GIB}


@pytest.fixture
def mock_docker_client():
    """Patch docker.client.from_env and return the mock client."""
    with patch("docker.client.from_env") as mock_from_env:
        client = MagicMock()
        mock_from_env.return_value = client
        yield client
