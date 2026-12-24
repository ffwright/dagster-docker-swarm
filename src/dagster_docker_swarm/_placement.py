"""Choosing the Swarm node a run is placed on.

Swarm gives a new service's task to the node with the fewest tasks, whatever
those tasks do. Every run is a service of its own, so on a swarm that also hosts
long-lived services, the node with the fewest of them receives run after run
until its reservations are full. `least_reserved_node` picks the node with the
most CPU left unreserved instead.

Pure functions over the Engine API's `GET /nodes` and `GET /tasks` payloads.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any, Optional

_CONSTRAINT = re.compile(r"\s*(\S+?)\s*(==|!=)\s*(.*?)\s*")
_RESERVABLE = ("NanoCPUs", "MemoryBytes")
_ENDED_TASK_STATES = frozenset(("complete", "failed", "rejected", "orphaned", "remove", "shutdown"))


class UnsupportedPlacementError(Exception):
    """The run asks for placement that only Swarm's own scheduler can judge."""


def least_reserved_node(
    nodes: Iterable[Mapping[str, Any]],
    tasks: Iterable[Mapping[str, Any]],
    constraints: Iterable[str],
    reservations: Mapping[str, Any],
) -> Optional[str]:
    """Return the ID of the node with the most unreserved CPU that can take the run.

    A node can take it when it is ready and active, meets every constraint and has
    the CPU and memory in `reservations` (Engine API shape) left. Equal nodes go to
    the one with the fewest tasks. Returns ``None`` when no node can take it.
    """
    unsupported = sorted(set(reservations) - set(_RESERVABLE))
    if unsupported:
        raise UnsupportedPlacementError(f"reservations of {', '.join(unsupported)}")
    parsed = [_parse_constraint(constraint) for constraint in constraints]

    reserved: dict[str, Counter[str]] = {key: Counter() for key in _RESERVABLE}
    task_counts: Counter[str] = Counter()
    for task in tasks:
        node_id = _node_of(task)
        if node_id is None or task["Status"]["State"] in _ENDED_TASK_STATES:
            continue
        task_counts[node_id] += 1
        held = (task["Spec"].get("Resources") or {}).get("Reservations") or {}
        for key in _RESERVABLE:
            reserved[key][node_id] += held.get(key, 0)

    candidates = []
    for node in nodes:
        node_id = node["ID"]
        if node["Status"]["State"] != "ready" or node["Spec"]["Availability"] != "active":
            continue
        if not all((_attribute(node, key) == value) is wanted for key, wanted, value in parsed):
            continue
        capacity = node["Description"]["Resources"]
        free = {key: capacity.get(key, 0) - reserved[key][node_id] for key in _RESERVABLE}
        if all(free[key] >= reservations.get(key, 0) for key in _RESERVABLE):
            candidates.append((-free["NanoCPUs"], task_counts[node_id], node_id))
    return min(candidates)[2] if candidates else None


def _node_of(task: Mapping[str, Any]) -> Optional[str]:
    """The node a task is on or, until Swarm assigns it, the one it is pinned to."""
    if task.get("NodeID"):
        return str(task["NodeID"])
    for constraint in (task["Spec"].get("Placement") or {}).get("Constraints") or ():
        key, _, value = constraint.partition("==")
        if key.strip() == "node.id":
            return str(value.strip())
    return None


def _parse_constraint(constraint: str) -> tuple[str, bool, str]:
    """Split ``node.role == worker`` into its key, whether they must be equal, and its value."""
    match = _CONSTRAINT.fullmatch(constraint)
    if match is None:
        raise UnsupportedPlacementError(f"constraint {constraint!r}")
    key, operator, value = match.groups()
    return key, operator == "==", value.lower()


def _attribute(node: Mapping[str, Any], key: str) -> Optional[str]:
    """What `node` holds for a constraint's `key`, lower-cased because Swarm ignores case."""
    description = node["Description"]
    match key.split(".", 2):
        case ["node", "id"]:
            value = node["ID"]
        case ["node", "hostname"]:
            value = description["Hostname"]
        case ["node", "role"]:
            value = node["Spec"]["Role"]
        case ["node", "platform", "os"]:
            value = description["Platform"]["OS"]
        case ["node", "platform", "arch"]:
            value = description["Platform"]["Architecture"]
        case ["node", "labels", name]:
            value = (node["Spec"].get("Labels") or {}).get(name)
        case ["engine", "labels", name]:
            value = (description["Engine"].get("Labels") or {}).get(name)
        case _:
            raise UnsupportedPlacementError(f"constraint on {key}")
    return None if value is None else str(value).lower()
