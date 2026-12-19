"""Backend helpers, optional Rust native extension bridge, and fast validators."""

from __future__ import annotations

import base64
import functools
import json
import os
from typing import Any, Optional

import docker
import docker.auth
import docker.errors
from docker_image import reference

try:
    from dagster_docker_swarm import _native as _native_mod

    HAS_NATIVE = True
except ImportError:
    _native_mod = None
    HAS_NATIVE = False

# Capture the real docker.client.from_env reference at import time so that
# unit tests patching `docker.client.from_env` automatically route through
# the docker-py backend without needing any test changes.
_REAL_DOCKER_FROM_ENV = docker.client.from_env

# Keys accepted by docker-py's services.create that the native Engine API builder
# translates directly into the Docker Engine v1.41 ServiceSpec JSON.
NATIVE_SUPPORTED_SERVICE_KWARGS = frozenset(
    (
        "constraints",
        "preferences",
        "platforms",
        "maxreplicas",
        "resources",
        "hostname",
        "workdir",
        "user",
        "groups",
        "stop_signal",
        "stop_grace_period",
        "container_labels",
        "configs",
        "dns_config",
        "privileges",
        "healthcheck",
        "tty",
        "open_stdin",
        "read_only",
        "isolation",
        "init",
        "cap_add",
        "cap_drop",
        "sysctls",
        "command",
        "hosts",
        "log_driver",
        "log_driver_options",
        "update_config",
        "rollback_config",
        "endpoint_spec",
    )
)


class _StatusResponse:
    """Minimal response shim so docker.errors.APIError exposes `.status_code` and formats cleanly."""

    __slots__ = ("status_code", "reason", "url")

    def __init__(self, status_code: int, reason: str = "", url: str = "") -> None:
        self.status_code = status_code
        self.reason = reason
        self.url = url


def translate_native_error(exc: Exception) -> docker.errors.DockerException:
    """Map a Rust `_native` exception to the exact `docker.errors` hierarchy."""
    if _native_mod is None:
        return docker.errors.DockerException(str(exc))
    if isinstance(exc, _native_mod.NativeNotFoundError):
        msg = str(exc)
        return docker.errors.NotFound(
            msg, response=_StatusResponse(404, "Not Found"), explanation=msg
        )
    if isinstance(exc, _native_mod.NativeApiError):
        args = exc.args
        if len(args) == 2 and isinstance(args[0], int):
            status, msg = args[0], str(args[1])
            return docker.errors.APIError(
                msg, response=_StatusResponse(status), explanation=msg
            )
        return docker.errors.APIError(str(exc))
    return docker.errors.DockerException(str(exc))


def is_docker_from_env_patched() -> bool:
    """Return True if a caller/test has monkeypatched `docker.client.from_env`."""
    return docker.client.from_env is not _REAL_DOCKER_FROM_ENV


def is_native_transport_eligible() -> bool:
    """Return True if the current environment can use the Rust native client.

    Excludes TLS configurations (DOCKER_TLS_VERIFY or DOCKER_CERT_PATH), SSH,
    and Windows named pipes so native never speaks plaintext to a TLS endpoint.
    """
    if not HAS_NATIVE:
        return False
    tls_verify = os.environ.get("DOCKER_TLS_VERIFY", "").strip().lower()
    if tls_verify in ("1", "true", "yes"):
        return False
    if os.environ.get("DOCKER_CERT_PATH", "").strip():
        return False
    docker_host = os.environ.get("DOCKER_HOST", "").strip()
    if not docker_host:
        return os.name == "posix"
    if docker_host.startswith(("unix://", "http+unix://", "/")):
        return os.name == "posix"
    return docker_host.startswith(("tcp://", "http://"))


def should_use_native(backend: str) -> bool:
    """Decide whether to execute against the Rust native client."""
    if backend == "docker-py":
        return False
    if backend == "native":
        if not HAS_NATIVE:
            raise RuntimeError(
                "backend='native' requested, but dagster_docker_swarm._native extension is not built"
            )
        return True
    if is_docker_from_env_patched():
        return False
    return is_native_transport_eligible()


@functools.lru_cache(maxsize=512)
def validate_docker_image(docker_image: str) -> bool:
    """Validate a Docker image reference with LRU caching.

    Uses the zero-regex Rust OCI parser when available; falls back to
    `docker_image.reference.Reference.parse` otherwise.
    """
    if HAS_NATIVE:
        return bool(_native_mod.validate_docker_image(docker_image))
    try:
        reference.Reference.parse(docker_image)
        return True
    except Exception:
        return False


@functools.lru_cache(maxsize=64)
def encode_registry_auth(url: str, username: str, password: str) -> str:
    """Encode Docker's `X-Registry-Auth` base64 JSON header."""
    if HAS_NATIVE:
        return str(_native_mod.encode_registry_auth(url, username, password))
    payload = json.dumps(
        {"username": username, "password": password, "serveraddress": url},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.b64encode(payload).decode("ascii")


def _normalize_registry_host(url: str) -> str:
    s = url.strip().lower()
    for prefix in ("https://", "http://"):
        if s.startswith(prefix):
            s = s[len(prefix) :]
            break
    s = s.split("/", 1)[0]
    if s in ("docker.io", "index.docker.io", "registry-1.docker.io"):
        return "docker.io"
    return s


@functools.lru_cache(maxsize=512)
def resolve_image_registry(docker_image: str) -> str:
    """Return the normalized registry host for a Docker image reference."""
    reg, _ = docker.auth.resolve_repository_name(docker_image)
    return _normalize_registry_host(reg)


def registry_matches_image(configured_url: str, docker_image: str) -> bool:
    """Return True if `configured_url` applies to `docker_image`'s registry."""
    return _normalize_registry_host(configured_url) == resolve_image_registry(docker_image)


def read_static_docker_config_auth(docker_image: str) -> Optional[str]:
    """Read static base64 auth from `~/.docker/config.json` for `docker_image`, if present."""
    config_path = os.path.join(
        os.environ.get("DOCKER_CONFIG", os.path.expanduser("~/.docker")), "config.json"
    )
    if not os.path.isfile(config_path):
        return None
    try:
        with open(config_path, encoding="utf-8") as f:
            cfg = json.load(f)
    except Exception:
        return None
    auths = cfg.get("auths")
    if not isinstance(auths, dict) or not auths:
        return None
    target_reg = resolve_image_registry(docker_image)
    for key, val in auths.items():
        if not isinstance(val, dict):
            continue
        if _normalize_registry_host(key) != target_reg:
            continue
        raw_auth = val.get("auth")
        if raw_auth:
            try:
                decoded = base64.b64decode(raw_auth).decode("utf-8")
                if ":" in decoded:
                    user, pw = decoded.split(":", 1)
                    return encode_registry_auth(key, user, pw)
            except Exception:
                return None
    return None


def parse_rfc3339_sort_key(ts: str) -> tuple[str, int]:
    """Normalize UTC RFC3339 timestamps so trimmed fractional zeros order accurately.

    Go's time formatting omits trailing fractional zeros (e.g. `.2Z` vs `.123Z`),
    so lexical string ordering can misorder two timestamps within the same second.
    """
    if not ts:
        return ("", 0)
    if ts.endswith(("Z", "z")):
        core = ts[:-1]
        if "." in core:
            sec, frac = core.split(".", 1)
            digits = "".join(ch for ch in frac[:9] if ch.isdigit())
            nanos = int(digits.ljust(9, "0")) if digits else 0
            return (sec, nanos)
        return (core, 0)
    return (ts, 0)


def create_native_client(
    docker_host: Optional[str] = None,
    timeout_secs: float = 60.0,
    max_pool_size: int = 32,
) -> Any:
    """Instantiate the Rust `NativeSwarmClient`."""
    if not HAS_NATIVE:
        raise RuntimeError("dagster_docker_swarm._native extension is not installed")
    host = docker_host if docker_host is not None else os.environ.get("DOCKER_HOST", "")
    try:
        return _native_mod.NativeSwarmClient(host, timeout_secs, max_pool_size)
    except Exception as exc:
        raise translate_native_error(exc) from exc
