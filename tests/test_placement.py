import pytest

from dagster_docker_swarm._placement import UnsupportedPlacementError, least_reserved_node
from tests.conftest import make_node, make_task, reserve


def choose(nodes, tasks=(), constraints=(), reservations=None):
    return least_reserved_node(nodes, tasks, constraints, reserve() if reservations is None else reservations)


def test_most_unreserved_cpu_wins_over_fewest_tasks():
    tasks = [make_task("a", cpus=2), *[make_task("b", cpus=0.1) for _ in range(9)]]
    assert choose([make_node("a"), make_node("b")], tasks) == "b"


def test_equal_cpu_goes_to_the_node_with_fewer_tasks():
    assert choose([make_node("a"), make_node("b")], [make_task("a")]) == "b"


@pytest.mark.parametrize("busy", [make_task("a", cpus=7.5), make_task("a", gib=32)], ids=["cpu", "memory"])
def test_a_node_without_room_is_passed_over(busy):
    small = make_node("b", cpus=1)
    assert choose([make_node("a"), small], [busy]) == "b"
    assert choose([make_node("a")], [busy]) is None


def test_ended_tasks_hold_nothing():
    tasks = [make_task("a", cpus=8, state="complete"), make_task("b", cpus=1)]
    assert choose([make_node("a"), make_node("b")], tasks) == "a"


def test_a_pinned_task_counts_before_swarm_assigns_it():
    pinned = make_task(None, cpus=1, state="new", constraints=["node.role == worker", "node.id == a"])
    assert choose([make_node("a"), make_node("b")], [pinned]) == "b"


@pytest.mark.parametrize("unusable", [{"state": "down"}, {"availability": "drain"}, {"availability": "pause"}])
def test_unusable_nodes_are_never_chosen(unusable):
    assert choose([make_node("a", **unusable)]) is None


@pytest.mark.parametrize(
    "constraint, chosen",
    [
        ("node.role == worker", "b"),
        ("node.role==worker", "b"),
        ("node.role != worker", "a"),
        ("node.id == b", "b"),
        ("node.hostname == host-b", "b"),
        ("node.platform.os == windows", None),
        ("node.platform.arch == x86_64", "a"),
        ("node.labels.pool == RUNS", "b"),
        ("node.labels.pool != runs", "a"),
        ("engine.labels.pool == runs", None),
        ("node.labels.com.example.zone == east", "b"),
    ],
)
def test_constraints_are_read_as_swarm_reads_them(constraint, chosen):
    # "a" would win every tie; a missing label meets != and never ==.
    nodes = [make_node("a", role="manager"), make_node("b", labels={"pool": "runs", "com.example.zone": "east"})]
    assert choose(nodes, constraints=[constraint]) == chosen


def test_every_constraint_must_hold():
    nodes = [make_node("a", labels={"pool": "runs"}), make_node("b"), make_node("c", role="manager")]
    assert choose(nodes, constraints=["node.role == worker", "node.labels.pool != runs"]) == "b"


@pytest.mark.parametrize(
    "request_",
    [
        {"constraints": ["node.ip == 10.0.0.0/8"]},
        {"constraints": ["node.role = worker"]},
        {"reservations": {"GenericResources": []}},
    ],
)
def test_what_only_swarm_can_judge_is_refused(request_):
    with pytest.raises(UnsupportedPlacementError):
        choose([make_node("a")], **request_)
