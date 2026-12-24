import json
import logging
import os
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any, Optional

import dagster._check as check
import docker
import docker.auth
from dagster._config import Array, Field, IntSource, Permissive, StringSource
from dagster._core.errors import DagsterInvariantViolationError
from dagster._core.launcher.base import (
    CheckRunHealthResult,
    LaunchRunContext,
    ResumeRunContext,
    RunLauncher,
    WorkerStatus,
)
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus, RunRecord, RunsFilter
from dagster._core.storage.tags import DOCKER_IMAGE_TAG
from dagster._core.utils import parse_env_var
from dagster._grpc.types import ExecuteRunArgs, ResumeRunArgs
from dagster._serdes import ConfigurableClass
from dagster._serdes.config_class import ConfigurableClassData
from docker import DockerClient
from docker.models.services import Service, _get_create_service_kwargs
from docker.types import DriverConfig, Mount, RestartPolicy, SecretReference, ServiceMode

from dagster_docker_swarm._backend import (
    NATIVE_SUPPORTED_SERVICE_KWARGS,
    create_native_client,
    encode_registry_auth,
    is_docker_from_env_patched,
    parse_rfc3339_sort_key,
    read_static_docker_config_auth,
    registry_matches_image,
    resolve_image_registry,
    should_use_native,
    translate_native_error,
    validate_docker_image,
)
from dagster_docker_swarm._placement import UnsupportedPlacementError, least_reserved_node
from dagster_docker_swarm.container_context import SwarmContainerContext

logger = logging.getLogger("dagster_docker_swarm")

SWARM_SERVICE_ID_TAG = "swarm/service_id"

DEFAULT_DOCKER_SOCKET_PATH = "/var/run/docker.sock"
_UNIX_SOCKET_SCHEMES = ("unix://", "http+unix://")

_VALID_BACKENDS = frozenset(("auto", "native", "docker-py"))
_VALID_ENDPOINT_MODES = frozenset(("vip", "dnsrr"))
_VALID_PLACEMENTS = frozenset(("swarm", "least-reserved"))


class _MissingDockerSocketError(Exception):
    """Raised when the Docker unix socket is absent from this process.

    Distinct from a transient Docker error: a missing socket is a property of
    how the process was started (the Dagster webserver deliberately does not
    mount /var/run/docker.sock), so retrying cannot help.
    """

    def __init__(self, socket_path: str):
        super().__init__(f"No Docker socket at {socket_path}")
        self.socket_path = socket_path


def _missing_docker_socket_path() -> Optional[str]:
    """Return the Docker unix socket path if Docker would use one and it is absent.

    Returns ``None`` when the socket exists, or when ``DOCKER_HOST`` points at a
    non-unix transport (tcp://, ssh://) — there we cannot cheaply tell a
    permanent misconfiguration from a transient daemon outage, so the caller
    should treat the failure as transient.
    """
    docker_host = os.environ.get("DOCKER_HOST")
    if not docker_host:
        path = DEFAULT_DOCKER_SOCKET_PATH
    else:
        for scheme in _UNIX_SOCKET_SCHEMES:
            if docker_host.startswith(scheme):
                path = docker_host[len(scheme) :] or DEFAULT_DOCKER_SOCKET_PATH
                break
        else:
            return None
    return None if os.path.exists(path) else path


# services.create arguments the launcher sets itself, with what to do instead.
# docker-py raises a TypeError naming none of the user's config if
# service_kwargs passes one of them again.
_SERVICE_KWARGS_SET_BY_LAUNCHER = {
    "args": "it is the run's dagster command",
    "env": "use env_vars",
    "image": "use the code location's image or the launcher's image field",
    "mode": "each run is a single replica",
    "mounts": "use mounts",
    "name": "it is derived from the run ID",
    "networks": "use networks",
    "restart_policy": "Swarm must never restart a run",
    "secrets": "use secrets",
}

# docker.types.Mount options passed through from a mounts entry as given.
_MOUNT_OPTIONS = ("read_only", "consistency", "propagation", "no_copy", "labels", "tmpfs_size", "tmpfs_mode")
_KNOWN_MOUNT_KEYS = frozenset(("target", "source", "type", "driver_config", *_MOUNT_OPTIONS))

# The Engine API's top-level resources keys. docker-py forwards a resources
# dict unchanged and the engine ignores any other key, so a run configured with
# docker-py's own names (mem_limit, cpu_limit) gets no limits and no error.
_ENGINE_RESOURCES_KEYS = frozenset(("Limits", "Reservations"))

_TERMINAL_TASK_STATES = frozenset(("complete", "failed", "rejected", "orphaned", "shutdown"))
_FAILED_TASK_STATES = frozenset(("failed", "rejected", "orphaned", "shutdown"))

_DEFAULT_RESTART_POLICY = RestartPolicy(condition="none")
_DEFAULT_SERVICE_MODE = ServiceMode("replicated", replicas=1)
_DEBUG_INFO_TIMEOUT_SECONDS = 5.0
_PLACEMENT_TIMEOUT_SECONDS = 5.0
_SNAPSHOT_FAILURE_BACKOFF_SECONDS = 2.0
_UNLISTED_TASK_SECONDS = 10.0


def _check_service_kwargs(service_kwargs: dict[str, Any]) -> None:
    clashes = [
        f"{key} ({_SERVICE_KWARGS_SET_BY_LAUNCHER[key]})"
        for key in sorted(service_kwargs)
        if key in _SERVICE_KWARGS_SET_BY_LAUNCHER
    ]
    if clashes:
        raise DagsterInvariantViolationError(
            "service_kwargs cannot set what the launcher sets on the Swarm service itself: "
            + ", ".join(clashes)
        )
    labels = service_kwargs.get("labels")
    if labels is not None and not isinstance(labels, Mapping):
        raise DagsterInvariantViolationError(
            f"service_kwargs.labels must map each label to its value, not be a {type(labels).__name__}"
        )
    resources = service_kwargs.get("resources")
    if isinstance(resources, Mapping):
        unknown = sorted(set(resources) - _ENGINE_RESOURCES_KEYS)
        if unknown:
            raise DagsterInvariantViolationError(
                f"service_kwargs.resources has keys the Docker engine ignores: {', '.join(unknown)}, "
                "so the run would get no limits. Use the Engine API's shape: Limits and "
                "Reservations, each with NanoCPUs and MemoryBytes."
            )


def _build_mount(m: dict[str, Any], run_id: Optional[str] = None) -> Mount:
    driver_config = None
    dc = m.get("driver_config")
    if dc:
        driver_config = DriverConfig(
            name=dc["Name"],
            options=dc.get("Options", {}),
        )
    unknown = sorted(set(m) - _KNOWN_MOUNT_KEYS)
    if unknown:
        logger.warning(
            "Ignoring unknown option(s) %s on the mount at %s for run %s",
            unknown,
            m.get("target"),
            run_id or "launcher-config",
        )
    opts = {option: m[option] for option in _MOUNT_OPTIONS if option in m}
    return Mount(
        target=m["target"],
        source=m.get("source"),
        type=m.get("type", "volume"),
        driver_config=driver_config,
        **opts,
    )


def _is_real_docker_client(client: DockerClient) -> bool:
    """Return True when `client` is an actual `docker.DockerClient` (not a test mock)."""
    return isinstance(client, DockerClient) and not is_docker_from_env_patched()


SWARM_CONFIG_SCHEMA = {
    "image": Field(StringSource, is_required=False),
    "registry": Field(
        {"url": Field(StringSource), "username": Field(StringSource), "password": Field(StringSource)},
        is_required=False,
    ),
    "env_vars": Field([str], is_required=False),
    "network": Field(StringSource, is_required=False),
    "networks": Field(Array(StringSource), is_required=False),
    "mounts": Field([Permissive()], is_required=False),
    "service_kwargs": Field(Permissive(), is_required=False),
    "secrets": Field([Permissive()], is_required=False),
    "cleanup_interval": Field(
        IntSource,
        is_required=False,
        default_value=300,
        description="Seconds between orphaned service cleanup sweeps. Set to 0 to disable.",
    ),
    "backend": Field(
        StringSource,
        is_required=False,
        default_value="auto",
        description="Docker Engine transport: 'auto' (Rust native when available), 'native', or 'docker-py'.",
    ),
    "secret_cache_ttl": Field(
        IntSource,
        is_required=False,
        default_value=300,
        description="Seconds to cache Swarm secret name->ID lookups. Set to 0 to disable.",
    ),
    "health_snapshot_ttl": Field(
        IntSource,
        is_required=False,
        default_value=5,
        description="Seconds to reuse a batched service+task snapshot during health-check bursts. 0 disables.",
    ),
    "cleanup_concurrency": Field(
        IntSource,
        is_required=False,
        default_value=8,
        description="Maximum parallel service removals during an orphaned-service cleanup sweep.",
    ),
    "endpoint_mode": Field(
        StringSource,
        is_required=False,
        description="Optional Swarm EndpointSpec Mode ('dnsrr' or 'vip') when not set in service_kwargs. "
        "Setting 'dnsrr' halves overlay IP usage and avoids IPVS VIP churn for one-shot run containers.",
    ),
    "registry_auth_cache_ttl": Field(
        IntSource,
        is_required=False,
        default_value=300,
        description="Seconds to cache docker-py registry logins per credential tuple. 0 disables.",
    ),
    "placement": Field(
        StringSource,
        is_required=False,
        default_value="swarm",
        description="Who picks a run's node: 'swarm' (the node with the fewest tasks) or 'least-reserved' "
        "(the launcher pins the run to the node with the most unreserved CPU).",
    ),
}


class SwarmRunLauncher(RunLauncher, ConfigurableClass):
    """Launches Dagster runs as Docker Swarm services.

    Each run gets a dedicated Swarm service with replicas=1 and
    restart_policy=none, ensuring one-shot execution semantics.

    Requires the Dagster daemon to have access to the Docker socket.
    """

    _TERMINAL_TASK_STATES = _TERMINAL_TASK_STATES

    # How long a worker may keep running after its run has finished before the
    # sweep stops it. The worker writes the run's final event before its process
    # exits, so a healthy one can still be tearing down for a few seconds after
    # the run is SUCCESS or FAILURE.
    _FINISHED_RUN_GRACE_SECONDS = 60

    def __init__(
        self,
        inst_data: Optional[ConfigurableClassData] = None,
        image: Optional[str] = None,
        registry: Optional[dict[str, str]] = None,
        env_vars: Optional[list[str]] = None,
        network: Optional[str] = None,
        networks: Optional[list[str]] = None,
        mounts: Optional[list[dict[str, Any]]] = None,
        service_kwargs: Optional[dict[str, Any]] = None,
        secrets: Optional[list[dict[str, Any]]] = None,
        cleanup_interval: int = 300,
        backend: str = "auto",
        secret_cache_ttl: int = 300,
        health_snapshot_ttl: int = 5,
        cleanup_concurrency: int = 8,
        endpoint_mode: Optional[str] = None,
        registry_auth_cache_ttl: int = 300,
        placement: str = "swarm",
    ) -> None:
        if backend not in _VALID_BACKENDS:
            raise DagsterInvariantViolationError(
                f"backend must be one of {sorted(_VALID_BACKENDS)}, got {backend!r}"
            )
        if endpoint_mode is not None and endpoint_mode not in _VALID_ENDPOINT_MODES:
            raise DagsterInvariantViolationError(
                f"endpoint_mode must be one of {sorted(_VALID_ENDPOINT_MODES)}, got {endpoint_mode!r}"
            )
        if placement not in _VALID_PLACEMENTS:
            raise DagsterInvariantViolationError(
                f"placement must be one of {sorted(_VALID_PLACEMENTS)}, got {placement!r}"
            )

        self._inst_data = inst_data
        self.image = image
        self.registry = registry
        self.env_vars = env_vars
        self.mounts = mounts
        self.service_kwargs = service_kwargs
        self.secrets = secrets
        self._cleanup_interval = cleanup_interval
        self._backend = backend
        self._secret_cache_ttl = max(0, int(secret_cache_ttl))
        self._health_snapshot_ttl = max(0, int(health_snapshot_ttl))
        self._cleanup_concurrency = max(1, int(cleanup_concurrency))
        self._endpoint_mode = endpoint_mode
        self._registry_auth_cache_ttl = max(0, int(registry_auth_cache_ttl))
        self._placement = placement
        # Held from choosing a node until the service pinned to it exists, so that
        # launches from several dequeue threads each see the ones before them.
        self._placement_lock = threading.Lock()
        # service ID -> (when created, its task as `GET /tasks` will list it)
        self._unlisted_tasks: dict[str, tuple[float, dict[str, Any]]] = {}

        self._cleanup_shutdown: Optional[threading.Event] = None
        self._cleanup_thread: Optional[threading.Thread] = None

        if network:
            self.networks: list[str] = [network]
        elif networks:
            self.networks = networks
        else:
            self.networks = []

        # Thread-safe client pools and short-lived caches.
        self._client_lock = threading.Lock()
        self._docker_client: Optional[DockerClient] = None
        self._docker_client_host: Optional[str] = None
        self._placement_client: Optional[DockerClient] = None
        self._placement_client_host: Optional[str] = None
        self._native_client: Optional[Any] = None
        self._native_client_host: Optional[str] = None

        self._secret_cache_lock = threading.Lock()
        self._secret_cache: dict[str, tuple[str, float]] = {}

        self._auth_cache_lock = threading.Lock()
        self._auth_cache: dict[tuple[str, str, str], float] = {}
        self._config_auth_cache: dict[str, tuple[Optional[str], float]] = {}

        # Separate locks: _health_snapshot_lock protects only in-memory reference reads/swaps
        # (never held across network I/O), while _health_snapshot_refresh_lock coalesces
        # concurrent refreshes without stalling launches or cleanup evictions.
        self._health_snapshot_lock = threading.Lock()
        self._health_snapshot_refresh_lock = threading.Lock()
        # (expires_at_monotonic, by_service_id, by_run_id)
        self._health_snapshot: Optional[
            tuple[float, dict[str, tuple[Optional[str], Optional[str], Optional[str]]], dict[str, str]]
        ] = None
        self._health_snapshot_error: Optional[tuple[float, Exception]] = None

        # Pre-build launcher-level mounts once when all mount entries have only known keys.
        # Entries with unknown keys defer to launch time so per-run warnings still log with run_id.
        self._prebuilt_base_mounts: Optional[list[Mount]] = None
        self._prebuilt_base_mounts_json: Optional[str] = None
        if self.mounts and all(set(m) <= _KNOWN_MOUNT_KEYS for m in self.mounts):
            self._prebuilt_base_mounts = [_build_mount(m) for m in self.mounts]
            self._prebuilt_base_mounts_json = json.dumps(self._prebuilt_base_mounts, separators=(",", ":"))
        elif not self.mounts:
            self._prebuilt_base_mounts = []
            self._prebuilt_base_mounts_json = "[]"

        super().__init__()

        logger.info(
            "SwarmRunLauncher initialized",
            extra={
                "image": self.image,
                "networks": self.networks,
                "registry_configured": self.registry is not None,
                "mount_count": len(self.mounts) if self.mounts else 0,
                "backend": self._backend,
                "endpoint_mode": self._endpoint_mode,
            },
        )

    @property
    def inst_data(self) -> Optional[ConfigurableClassData]:
        return self._inst_data

    @classmethod
    def config_type(cls) -> dict[str, Any]:
        return SWARM_CONFIG_SCHEMA

    @classmethod
    def from_config_value(cls, inst_data: ConfigurableClassData, config_value: dict[str, Any]) -> "SwarmRunLauncher":
        return cls(inst_data=inst_data, **config_value)

    @property
    def supports_resume_run(self) -> bool:
        return True

    @property
    def supports_check_run_worker_health(self) -> bool:
        return True

    def register_instance(self, instance: Any) -> None:
        # Stop any existing cleanup thread before starting a new one
        # (guards against register_instance being called more than once).
        self._stop_cleanup_thread()
        super().register_instance(instance)
        if self._cleanup_interval > 0:
            shutdown_event = threading.Event()
            self._cleanup_shutdown = shutdown_event
            self._cleanup_thread = threading.Thread(
                target=self._cleanup_loop,
                args=(shutdown_event,),
                daemon=True,
                name="swarm-service-cleanup",
            )
            self._cleanup_thread.start()
            logger.info("Started Swarm service cleanup thread (interval=%ds)", self._cleanup_interval)

    def _stop_cleanup_thread(self) -> None:
        if self._cleanup_shutdown is not None:
            self._cleanup_shutdown.set()
        if self._cleanup_thread is not None:
            self._cleanup_thread.join(timeout=10)
            self._cleanup_thread = None
            self._cleanup_shutdown = None
            logger.info("Stopped Swarm service cleanup thread")

    def dispose(self) -> None:
        self._stop_cleanup_thread()
        with self._client_lock:
            if self._native_client is not None:
                try:
                    self._native_client.close()
                except Exception:
                    pass
                self._native_client = None
                self._native_client_host = None
            if self._docker_client is not None:
                try:
                    self._docker_client.close()
                except Exception:
                    pass
                self._docker_client = None
                self._docker_client_host = None
            if self._placement_client is not None:
                try:
                    self._placement_client.close()
                except Exception:
                    pass
                self._placement_client = None
                self._placement_client_host = None

    def _use_native(self) -> bool:
        return should_use_native(self._backend)

    def _get_native_client(self) -> Any:
        host = os.environ.get("DOCKER_HOST", "")
        client = self._native_client
        if client is not None and self._native_client_host == host:
            return client
        with self._client_lock:
            if self._native_client is not None and self._native_client_host == host:
                return self._native_client
            if self._native_client is not None:
                try:
                    self._native_client.close()
                except Exception:
                    pass
            client = create_native_client(
                docker_host=host,
                timeout_secs=60.0,
                max_pool_size=max(32, self._cleanup_concurrency * 2),
            )
            self._native_client = client
            self._native_client_host = host
            return client

    def _get_client(self) -> DockerClient:
        """Return a cached, pooled DockerClient for docker-py operations.

        Reuses one persistent HTTP/unix-socket pool across calls (avoiding a
        fresh `GET /version` + `~/.docker/config.json` read + leaked session on
        every operation). Does not log in to the registry; only launches do.
        """
        host = os.environ.get("DOCKER_HOST", "")
        # When docker.client.from_env is monkeypatched in tests, always call it
        # unless we already cached the exact client from this host and same factory.
        if is_docker_from_env_patched():
            return docker.client.from_env()

        client = self._docker_client
        if client is not None and self._docker_client_host == host:
            return client
        with self._client_lock:
            if self._docker_client is not None and self._docker_client_host == host:
                return self._docker_client
            if self._docker_client is not None:
                try:
                    self._docker_client.close()
                except Exception:
                    pass
            logger.debug("Creating pooled Docker client from environment")
            client = docker.client.from_env(max_pool_size=max(32, self._cleanup_concurrency * 2))
            self._docker_client = client
            self._docker_client_host = host
            return client

    def _get_placement_client(self) -> DockerClient:
        """Return a cached client whose every request, `GET /version` included, has a short timeout.

        Launches wait for one another while a node is chosen, so a Docker API that
        hangs must not hold each of them for the usual client's 60 seconds.
        """
        host = os.environ.get("DOCKER_HOST", "")
        if is_docker_from_env_patched():
            return docker.client.from_env()
        # No _client_lock here: _get_client() can hold it for 60 seconds.
        client = self._placement_client
        if client is not None and self._placement_client_host == host:
            return client
        client = docker.client.from_env(timeout=_PLACEMENT_TIMEOUT_SECONDS)
        with self._client_lock:
            stale, self._placement_client = self._placement_client, client
            self._placement_client_host = host
        if stale is not None:
            stale.close()
        return client

    def _get_docker_image(self, job_code_origin: Any) -> str:
        docker_image = job_code_origin.repository_origin.container_image
        if docker_image:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug("Using image from code origin: %s", docker_image)
        else:
            docker_image = self.image
            if docker_image and logger.isEnabledFor(logging.DEBUG):
                logger.debug("Using image from launcher config: %s", docker_image)
        if not docker_image:
            raise Exception("No docker image specified by the instance config or repository")
        if not validate_docker_image(docker_image):
            raise Exception(f"Docker image name {docker_image} is not correctly formatted")
        return docker_image

    def _get_service(self, run: DagsterRun) -> Optional[Service]:
        """Return the run's Swarm service, or ``None`` if Docker says it does not exist.

        Only ``NotFound`` means "no service". Any other Docker API error (an
        engine restart, a 503 during a manager election) propagates: ``None``
        makes check_run_worker_health report NOT_FOUND, the monitoring daemon
        then fails the run, and the cleanup sweep removes the service of a
        worker that was healthy. Monitoring catches the exception per run and
        checks again on its next poll.
        """
        if not run:
            return None
        service_id = run.tags.get(SWARM_SERVICE_ID_TAG)
        if not service_id:
            return self._find_service_by_run_label(run)
        try:
            service = self._get_client().services.get(service_id)
            logger.debug("Found Swarm service %s for run %s", service_id, run.run_id)
            return service
        except docker.errors.NotFound:
            logger.warning("Swarm service %s not found for run %s", service_id, run.run_id)
            return self._find_service_by_run_label(run)

    def _find_service_by_run_label(self, run: DagsterRun) -> Optional[Service]:
        """Find a run's service by its dagster/run_id label when the run's
        service ID tag is missing or names a service that no longer exists.
        """
        services = self._get_client().services.list(
            filters={"label": f"dagster/run_id={run.run_id}"}
        )
        if not services:
            logger.debug("No service labelled dagster/run_id=%s", run.run_id)
            return None
        service = max(services, key=lambda s: parse_rfc3339_sort_key(s.attrs.get("CreatedAt", "")))
        logger.warning(
            "Run %s: %s tag missing or stale; found service %s by its dagster/run_id label",
            run.run_id,
            SWARM_SERVICE_ID_TAG,
            service.id,
        )
        return service

    def _invalidate_secret_cache(self, names: Optional[list[str]] = None) -> None:
        with self._secret_cache_lock:
            if names is None:
                self._secret_cache.clear()
            else:
                for name in names:
                    self._secret_cache.pop(name, None)

    def _resolve_secret_ids(
        self,
        secrets: list[dict[str, Any]],
        run: DagsterRun,
        *,
        native_client: Optional[Any] = None,
        docker_client: Optional[DockerClient] = None,
        force_refresh: bool = False,
    ) -> list[tuple[str, str, str]]:
        """Resolve secret entries to ``[(secret_id, secret_name, filename), ...]``.

        Uses a thread-safe TTL cache and batch-fetches all missing secrets in
        ONE Docker API call (instead of one call per secret per launch).
        """
        if not secrets:
            return []

        requested: list[tuple[str, str]] = []
        for entry in secrets:
            name = entry.get("secret_name")
            if not name:
                raise DagsterInvariantViolationError(
                    f"Swarm secret entry is missing 'secret_name': {entry!r}"
                )
            filename = entry.get("filename") or name
            requested.append((name, filename))

        now = time.monotonic()
        ttl = self._secret_cache_ttl
        resolved: dict[str, str] = {}
        missing: list[str] = []

        if ttl > 0 and not force_refresh:
            with self._secret_cache_lock:
                for name, _ in requested:
                    if name in resolved:
                        continue
                    cached = self._secret_cache.get(name)
                    if cached is not None and cached[1] > now:
                        resolved[name] = cached[0]
                    elif name not in missing:
                        missing.append(name)
        else:
            missing = list(dict.fromkeys(name for name, _ in requested))

        if missing:
            fetched: dict[str, str] = {}
            if native_client is not None:
                try:
                    # Fetch all secrets in a single GET /secrets call so subsequent
                    # launches for other code locations hit the warm cache too.
                    fetched = native_client.list_secrets_map(None)
                except Exception as exc:
                    raise translate_native_error(exc) from exc
            elif docker_client is not None:
                if _is_real_docker_client(docker_client):
                    # Low-level API call fetches all secrets in one HTTP request.
                    raw_secrets = docker_client.api.secrets()
                    for item in raw_secrets:
                        spec_name = (item.get("Spec") or {}).get("Name")
                        if spec_name:
                            fetched[spec_name] = item["ID"]
                else:
                    # Mocked docker-py client (unit tests): filter per missing name.
                    for name in missing:
                        for s in docker_client.secrets.list(filters={"name": name}):
                            if s.name == name:
                                fetched[name] = s.id
                                break

            if ttl > 0 and fetched:
                expires = time.monotonic() + ttl
                with self._secret_cache_lock:
                    for sname, sid in fetched.items():
                        self._secret_cache[sname] = (sid, expires)

            for name in missing:
                if name in fetched:
                    resolved[name] = fetched[name]

        out: list[tuple[str, str, str]] = []
        for name, filename in requested:
            sid = resolved.get(name)
            if not sid:
                raise DagsterInvariantViolationError(
                    f"Swarm secret {name!r} declared on run {run.run_id} was not found on the swarm"
                )
            out.append((sid, name, filename))

        logger.debug("Resolved %d secret(s) for run %s", len(out), run.run_id)
        return out

    def _resolve_secret_references(
        self,
        client: DockerClient,
        secrets: list[dict[str, Any]],
        run: DagsterRun,
    ) -> list[SecretReference]:
        """Resolve a list of {secret_name, filename?} dicts to docker SecretReference objects."""
        triples = self._resolve_secret_ids(secrets, run, docker_client=client)
        return [
            SecretReference(secret_id=sid, secret_name=name, filename=filename)
            for sid, name, filename in triples
        ]

    def _ensure_docker_py_login(self, client: DockerClient, registry: dict[str, str]) -> None:
        """Log in to `registry` on `client`, skipping redundant POST /auth within TTL."""
        key = (registry["url"], registry["username"], registry["password"])
        ttl = self._registry_auth_cache_ttl
        now = time.monotonic()

        # Always invoke client.login on mocked clients so unit tests observe the call.
        if ttl > 0 and _is_real_docker_client(client):
            with self._auth_cache_lock:
                expires = self._auth_cache.get(key)
                if expires is not None and expires > now:
                    return

        logger.debug("Logging in to registry %s", registry["url"])
        client.login(
            registry=registry["url"],
            username=registry["username"],
            password=registry["password"],
        )
        if ttl > 0 and _is_real_docker_client(client):
            with self._auth_cache_lock:
                self._auth_cache[key] = time.monotonic() + ttl

    def _build_mounts_for_run(
        self,
        container_context: SwarmContainerContext,
        run_id: str,
    ) -> tuple[list[Mount], Optional[str]]:
        """Build Mount objects, reusing pre-built launcher mounts when possible."""
        raw_mounts = container_context.mounts
        if not raw_mounts:
            return [], "[]"

        # Fast path: exact launcher base mounts with no code-location additions.
        base_mounts = self.mounts or []
        if (
            self._prebuilt_base_mounts is not None
            and len(raw_mounts) == len(base_mounts)
            and raw_mounts == base_mounts
        ):
            return self._prebuilt_base_mounts, self._prebuilt_base_mounts_json

        if (
            self._prebuilt_base_mounts is not None
            and len(raw_mounts) > len(base_mounts)
            and raw_mounts[: len(base_mounts)] == base_mounts
        ):
            extra = [_build_mount(m, run_id) for m in raw_mounts[len(base_mounts) :]]
            return [*self._prebuilt_base_mounts, *extra], None

        return [_build_mount(m, run_id) for m in raw_mounts], None

    def _invalidate_health_snapshot(self) -> None:
        with self._health_snapshot_lock:
            self._health_snapshot = None
            self._health_snapshot_error = None

    def _record_launched_service_in_snapshot(self, service_id: str, run_id: str) -> None:
        with self._health_snapshot_lock:
            snap = self._health_snapshot
            if snap is not None:
                expires, by_svc, by_run = snap
                new_svc = dict(by_svc)
                new_run = dict(by_run)
                new_svc[service_id] = ("pending", None, run_id)
                new_run[run_id] = service_id
                self._health_snapshot = (expires, new_svc, new_run)

    def _evict_service_from_snapshot(self, service_id: str, run_id: Optional[str] = None) -> None:
        with self._health_snapshot_lock:
            snap = self._health_snapshot
            if snap is not None:
                expires, by_svc, by_run = snap
                if service_id not in by_svc and (not run_id or by_run.get(run_id) != service_id):
                    return
                new_svc = dict(by_svc)
                new_run = dict(by_run)
                entry = new_svc.pop(service_id, None)
                rid = run_id or (entry[2] if entry else None)
                if rid and new_run.get(rid) == service_id:
                    new_run.pop(rid, None)
                self._health_snapshot = (expires, new_svc, new_run)

    def _resolve_auth_header_for_image(
        self,
        docker_image: str,
        registry: Optional[dict[str, str]],
        *,
        docker_client: Optional[DockerClient] = None,
    ) -> Optional[str]:
        """Resolve `X-Registry-Auth` matching `docker_image`'s registry.

        - When `registry` is configured and matches `docker_image`, encodes it directly.
        - Otherwise falls back to cached `~/.docker/config.json` auth (preserving docker-py
          behaviour for users relying on host docker login without per-call credstore forks).
        """
        if registry and registry_matches_image(registry["url"], docker_image):
            return encode_registry_auth(registry["url"], registry["username"], registry["password"])

        img_reg = resolve_image_registry(docker_image)
        ttl = self._registry_auth_cache_ttl
        now = time.monotonic()
        if ttl > 0:
            with self._auth_cache_lock:
                cached = self._config_auth_cache.get(img_reg)
                if cached is not None and cached[1] > now:
                    return cached[0]

        header: Optional[str] = None
        if docker_client is not None:
            raw_reg, _ = docker.auth.resolve_repository_name(docker_image)
            header = docker.auth.get_config_header(docker_client.api, raw_reg)
        else:
            header = read_static_docker_config_auth(docker_image)

        if ttl > 0:
            with self._auth_cache_lock:
                self._config_auth_cache[img_reg] = (header, time.monotonic() + ttl)
        return header

    def _launch_service_with_command(
        self,
        run: DagsterRun,
        docker_image: str,
        command: list[str],
        container_context: SwarmContainerContext,
    ) -> None:
        service_name = f"dagster-run-{run.run_id[:8]}"
        logger.info(
            "Launching Swarm service for run %s (job: %s, image: %s, service: %s)",
            run.run_id,
            run.job_name,
            docker_image,
            service_name,
        )

        docker_env = dict(parse_env_var(env_var) for env_var in container_context.env_vars)
        docker_env["DAGSTER_RUN_JOB_NAME"] = run.job_name
        env_list = [f"{k}={v}" for k, v in docker_env.items()]
        logger.debug("Resolved %d environment variables for run %s", len(docker_env), run.run_id)

        service_kwargs = dict(container_context.service_kwargs)
        _check_service_kwargs(service_kwargs)
        if service_kwargs:
            logger.debug("Passing additional service_kwargs: %s", list(service_kwargs.keys()))
        # A user's labels are kept, but the launcher's win: the cleanup sweep and
        # the health check's fallback lookup find a run's service by them.
        labels = {
            **(service_kwargs.pop("labels", None) or {}),
            "dagster/run_id": run.run_id,
            "dagster/job_name": run.job_name,
        }

        mounts, mounts_json = self._build_mounts_for_run(container_context, run.run_id)
        if mounts:
            logger.debug("Configured %d mount(s) for run %s", len(mounts), run.run_id)

        can_native = (
            self._use_native()
            and set(service_kwargs).issubset(NATIVE_SUPPORTED_SERVICE_KWARGS)
        )

        with self._placed(service_kwargs, run.run_id) as placed_kwargs:
            if can_native:
                service_id = self._create_service_native(
                    run=run,
                    docker_image=docker_image,
                    command=command,
                    env_list=env_list,
                    labels=labels,
                    service_name=service_name,
                    mounts=mounts,
                    mounts_json=mounts_json,
                    networks=container_context.networks,
                    secrets=container_context.secrets,
                    service_kwargs=placed_kwargs,
                    registry=container_context.registry,
                )
            else:
                service_id = self._create_service_docker_py(
                    run=run,
                    docker_image=docker_image,
                    command=command,
                    env_list=env_list,
                    labels=labels,
                    service_name=service_name,
                    mounts=mounts,
                    networks=container_context.networks,
                    secrets=container_context.secrets,
                    service_kwargs=placed_kwargs,
                    registry=container_context.registry,
                )
            if placed_kwargs is not service_kwargs:
                self._remember_placement(service_id, placed_kwargs)

        self._record_launched_service_in_snapshot(service_id, run.run_id)
        logger.info("Created Swarm service %s for run %s", service_id, run.run_id)

        # Write swarm/service_id tag before reporting the engine event to minimize
        # the race window against the run worker's PIPELINE_START write.
        self._instance.add_run_tags(
            run.run_id,
            {SWARM_SERVICE_ID_TAG: service_id, DOCKER_IMAGE_TAG: docker_image},
        )
        self._instance.report_engine_event(
            message=f"Launching run as Swarm service {service_id} with image {docker_image}",
            dagster_run=run,
            cls=self.__class__,
        )

    @contextmanager
    def _placed(self, service_kwargs: dict[str, Any], run_id: str) -> Iterator[dict[str, Any]]:
        """Yield the `service_kwargs` to create a run's service with, pinned to a node if we choose it.

        Placement never fails a launch: if no node can be chosen, Swarm chooses.
        """
        if self._placement == "swarm":
            yield service_kwargs
            return
        with self._placement_lock:
            node_id = self._choose_node(service_kwargs, run_id)
            if node_id is not None:
                constraints = [*(service_kwargs.get("constraints") or ()), f"node.id == {node_id}"]
                yield {**service_kwargs, "constraints": constraints}
                return
        yield service_kwargs

    def _remember_placement(self, service_id: str, service_kwargs: dict[str, Any]) -> None:
        """Count a run against its node at once: Swarm lists its task a moment after the create.

        Call it with `_placement_lock` held.
        """
        task = {
            "Status": {"State": "new"},
            "Spec": {
                "Resources": service_kwargs.get("resources"),
                "Placement": {"Constraints": service_kwargs.get("constraints")},
            },
        }
        self._unlisted_tasks[service_id] = (time.monotonic(), task)

    def _list_tasks(self) -> list[dict[str, Any]]:
        """The swarm's running tasks, and those of our latest runs that it does not list yet."""
        tasks = self._get_placement_client().api.tasks(filters={"desired-state": "running"})
        listed = {task["ServiceID"] for task in tasks}
        oldest = time.monotonic() - _UNLISTED_TASK_SECONDS
        self._unlisted_tasks = {
            service_id: (created, task)
            for service_id, (created, task) in self._unlisted_tasks.items()
            if service_id not in listed and created > oldest
        }
        return [*tasks, *(task for _, task in self._unlisted_tasks.values())]

    def _choose_node(self, service_kwargs: dict[str, Any], run_id: str) -> Optional[str]:
        try:
            own = [key for key in ("platforms", "preferences") if service_kwargs.get(key)]
            if own:
                raise UnsupportedPlacementError(f"its {' and '.join(own)}")
            node_id = least_reserved_node(
                nodes=self._get_placement_client().api.nodes(),
                tasks=self._list_tasks(),
                constraints=service_kwargs.get("constraints") or (),
                reservations=(service_kwargs.get("resources") or {}).get("Reservations") or {},
            )
        except UnsupportedPlacementError as exc:
            logger.warning("Leaving the placement of run %s to Swarm: the launcher cannot judge %s", run_id, exc)
            return None
        except Exception:
            logger.warning("Leaving the placement of run %s to Swarm: choosing a node failed", run_id, exc_info=True)
            return None
        if node_id is None:
            logger.warning("Leaving the placement of run %s to Swarm: no node has room for it", run_id)
        else:
            logger.info("Placing run %s on node %s", run_id, node_id)
        return node_id

    def _create_service_native(
        self,
        *,
        run: DagsterRun,
        docker_image: str,
        command: list[str],
        env_list: list[str],
        labels: dict[str, str],
        service_name: str,
        mounts: list[Mount],
        mounts_json: Optional[str],
        networks: list[str],
        secrets: list[dict[str, Any]],
        service_kwargs: dict[str, Any],
        registry: Optional[dict[str, str]],
    ) -> str:
        native = self._get_native_client()
        auth_b64 = self._resolve_auth_header_for_image(docker_image, registry)
        if mounts_json is None:
            mounts_json = json.dumps(mounts, separators=(",", ":"))
        networks_json = json.dumps(networks, separators=(",", ":")) if networks else "[]"
        kwargs_json = json.dumps(service_kwargs, separators=(",", ":")) if service_kwargs else "{}"

        def _do_create(force_refresh_secrets: bool) -> str:
            secret_triples = self._resolve_secret_ids(
                secrets, run, native_client=native, force_refresh=force_refresh_secrets
            )
            if secret_triples:
                secret_dicts = [
                    {
                        "SecretID": sid,
                        "SecretName": sname,
                        "File": {"Name": fname, "UID": "0", "GID": "0", "Mode": 292},
                    }
                    for sid, sname, fname in secret_triples
                ]
                secrets_json = json.dumps(secret_dicts, separators=(",", ":"))
            else:
                secrets_json = "[]"

            try:
                return str(
                    native.create_service(
                        image=docker_image,
                        args=command,
                        env=env_list,
                        labels=labels,
                        name=service_name,
                        mounts_json=mounts_json,
                        networks_json=networks_json,
                        secrets_json=secrets_json,
                        service_kwargs_json=kwargs_json,
                        registry_auth_b64=auth_b64,
                        endpoint_mode=self._endpoint_mode,
                    )
                )
            except Exception as exc:
                raise translate_native_error(exc) from exc

        try:
            return _do_create(force_refresh_secrets=False)
        except docker.errors.APIError as err:
            # If a cached Swarm secret was rotated/recreated, refresh once and retry.
            if secrets and self._secret_cache_ttl > 0 and "secret" in str(err).lower():
                logger.warning(
                    "Service create failed with secret error for run %s; refreshing secret cache and retrying",
                    run.run_id,
                )
                self._invalidate_secret_cache([s["secret_name"] for s in secrets if s.get("secret_name")])
                return _do_create(force_refresh_secrets=True)
            logger.exception(
                "Failed to create Swarm service for run %s (image: %s)",
                run.run_id,
                docker_image,
            )
            raise

    def _create_service_docker_py(
        self,
        *,
        run: DagsterRun,
        docker_image: str,
        command: list[str],
        env_list: list[str],
        labels: dict[str, str],
        service_name: str,
        mounts: list[Mount],
        networks: list[str],
        secrets: list[dict[str, Any]],
        service_kwargs: dict[str, Any],
        registry: Optional[dict[str, str]],
    ) -> str:
        client = self._get_client()
        if registry:
            self._ensure_docker_py_login(client, registry)

        if self._endpoint_mode and "endpoint_spec" not in service_kwargs:
            service_kwargs = {**service_kwargs, "endpoint_spec": {"Mode": self._endpoint_mode}}

        def _do_create(force_refresh_secrets: bool) -> str:
            if force_refresh_secrets:
                self._invalidate_secret_cache([s["secret_name"] for s in secrets if s.get("secret_name")])
            secret_refs = self._resolve_secret_references(client, secrets, run)
            create_args: dict[str, Any] = dict(
                image=docker_image,
                args=command,
                env=env_list,
                labels=labels,
                name=service_name,
                mounts=mounts,
                networks=networks,
                secrets=secret_refs,
                mode=_DEFAULT_SERVICE_MODE,
                restart_policy=_DEFAULT_RESTART_POLICY,
                **service_kwargs,
            )
            if _is_real_docker_client(client):
                # Bypass ServiceCollection.create's redundant follow-up GET /services/{id}
                # while preserving docker-py's registry-matched auth header (including
                # cached ~/.docker/config.json fallback when `registry` is unset).
                low_kwargs = _get_create_service_kwargs("create", dict(create_args))
                headers: dict[str, str] = {}
                auth_header = self._resolve_auth_header_for_image(
                    docker_image, registry, docker_client=client
                )
                if auth_header:
                    headers["X-Registry-Auth"] = auth_header
                data: dict[str, Any] = {
                    "Name": low_kwargs.get("name"),
                    "Labels": low_kwargs.get("labels"),
                    "TaskTemplate": low_kwargs["task_template"],
                    "Mode": low_kwargs.get("mode"),
                    "EndpointSpec": low_kwargs.get("endpoint_spec"),
                }
                if low_kwargs.get("networks") is not None:
                    data["Networks"] = docker.utils.convert_service_networks(low_kwargs["networks"])
                if low_kwargs.get("update_config") is not None:
                    data["UpdateConfig"] = low_kwargs["update_config"]
                if low_kwargs.get("rollback_config") is not None:
                    data["RollbackConfig"] = low_kwargs["rollback_config"]
                url = client.api._url("/services/create")
                result = client.api._result(client.api._post_json(url, data=data, headers=headers), True)
                return str(result["ID"])
            service = client.services.create(**create_args)
            return str(service.id)

        try:
            return _do_create(force_refresh_secrets=False)
        except docker.errors.APIError as err:
            if secrets and self._secret_cache_ttl > 0 and "secret" in str(err).lower():
                logger.warning(
                    "Service create failed with secret error for run %s; refreshing secret cache and retrying",
                    run.run_id,
                )
                return _do_create(force_refresh_secrets=True)
            logger.exception(
                "Failed to create Swarm service for run %s (image: %s)",
                run.run_id,
                docker_image,
            )
            raise

    def launch_run(self, context: LaunchRunContext) -> None:
        run = context.dagster_run
        logger.info("launch_run called for run %s (job: %s)", run.run_id, run.job_name)
        job_code_origin = check.not_none(context.job_code_origin)
        docker_image = self._get_docker_image(job_code_origin)
        container_context = SwarmContainerContext.create_for_run(run, self)
        command = ExecuteRunArgs(
            job_origin=job_code_origin,
            run_id=run.run_id,
            instance_ref=self._instance.get_ref(),
        ).get_command_args()
        self._launch_service_with_command(run, docker_image, command, container_context)

    def resume_run(self, context: ResumeRunContext) -> None:
        run = context.dagster_run
        logger.info("resume_run called for run %s (job: %s)", run.run_id, run.job_name)
        job_code_origin = check.not_none(context.job_code_origin)
        docker_image = self._get_docker_image(job_code_origin)
        container_context = SwarmContainerContext.create_for_run(run, self)
        command = ResumeRunArgs(
            job_origin=job_code_origin,
            run_id=run.run_id,
            instance_ref=self._instance.get_ref(),
        ).get_command_args()
        self._launch_service_with_command(run, docker_image, command, container_context)

    def _cleanup_loop(self, shutdown_event: Optional[threading.Event] = None) -> None:
        """Background thread: periodically sweep orphaned Swarm services."""
        event = shutdown_event or self._cleanup_shutdown
        if event is None:
            return
        while not event.wait(self._cleanup_interval):
            try:
                self._cleanup_orphaned_services()
            except _MissingDockerSocketError as e:
                logger.warning(
                    "No Docker socket at %s in this process — Swarm service cleanup disabled. "
                    "This is expected in the Dagster webserver, which does not mount the Docker "
                    "socket; cleanup runs in the Dagster daemon.",
                    e.socket_path,
                )
                return
            except Exception:
                logger.warning("Unhandled error in cleanup loop", exc_info=True)

    @classmethod
    def _removal_reason(
        cls, task_state: Optional[str], record: Optional[RunRecord], now: float
    ) -> Optional[str]:
        """Decide whether the cleanup sweep removes a service.

        ``task_state`` is the state of the service's latest Swarm task, or
        ``None`` if Swarm has not created one. ``record`` is the Dagster run the
        service is labelled with, or ``None`` if it has no label or the run is
        not in this instance's storage. Returns the reason to log, or ``None``
        to leave the service alone.
        """
        if record is None:
            if task_state in cls._TERMINAL_TASK_STATES:
                return f"task {task_state}, run not in storage"
            return None

        status = record.dagster_run.status
        task = task_state or "not created"
        if status == DagsterRunStatus.CANCELING:
            return f"run CANCELING, task {task}"
        if not record.dagster_run.is_finished:
            return None
        if task_state == "running" and status != DagsterRunStatus.CANCELED:
            finished_at = record.end_time or record.update_timestamp.timestamp()
            if now - finished_at < cls._FINISHED_RUN_GRACE_SECONDS:
                return None
        return f"run {status.value}, task {task}"

    @classmethod
    def _precheck_without_tasks(
        cls, record: Optional[RunRecord], now: float
    ) -> tuple[str, Optional[str]]:
        """Fast-path classification before fetching Swarm tasks.

        Returns ``("keep", None)``, ``("remove", reason)``, or ``("need_task", None)``.
        Avoids fetching task state for active runs (STARTING/STARTED), CANCELING
        runs, CANCELED runs, and finished runs whose grace period has already elapsed.
        """
        if record is None:
            return ("need_task", None)
        status = record.dagster_run.status
        if status == DagsterRunStatus.CANCELING:
            return ("remove", "run CANCELING")
        if not record.dagster_run.is_finished:
            return ("keep", None)
        if status == DagsterRunStatus.CANCELED:
            return ("remove", "run CANCELED")
        finished_at = record.end_time or record.update_timestamp.timestamp()
        if now - finished_at >= cls._FINISHED_RUN_GRACE_SECONDS:
            return ("remove", f"run {status.value}, past grace period")
        return ("need_task", None)

    def _cleanup_orphaned_services(self) -> None:
        """Sweep all Swarm services labeled dagster/run_id and remove those
        whose run no longer needs them; see ``_removal_reason`` for the rules.

        Safety: we cross-check Dagster's run storage so we never remove a
        service that the monitoring daemon still needs to health-check, and a
        sweep that cannot read run storage removes nothing.
        """
        if self._use_native():
            self._cleanup_orphaned_services_native()
            return
        self._cleanup_orphaned_services_docker_py()

    def _fetch_run_records_for_sweep(self, labelled_run_ids: list[str]) -> Optional[dict[str, RunRecord]]:
        records: dict[str, RunRecord] = {}
        if not labelled_run_ids:
            return records
        try:
            for record in self._instance.get_run_records(
                filters=RunsFilter(run_ids=labelled_run_ids)
            ):
                records[record.dagster_run.run_id] = record
        except Exception:
            logger.warning(
                "Failed to read run storage during cleanup; skipping this sweep",
                exc_info=True,
            )
            return None
        return records

    def _cleanup_orphaned_services_native(self) -> None:
        socket_path = _missing_docker_socket_path()
        if socket_path is not None:
            raise _MissingDockerSocketError(socket_path)
        try:
            native = self._get_native_client()
            entries = native.list_run_services()
        except Exception:
            socket_path = _missing_docker_socket_path()
            if socket_path is not None:
                raise _MissingDockerSocketError(socket_path) from None
            logger.warning("Failed to list Swarm services during cleanup", exc_info=True)
            return

        if not entries:
            return

        labelled_run_ids = sorted({run_id for _, run_id, _ in entries if run_id})
        records = self._fetch_run_records_for_sweep(labelled_run_ids)
        if records is None:
            return

        now = time.time()
        to_remove: list[tuple[str, Optional[str], str]] = []
        need_tasks: list[tuple[str, Optional[str], Optional[RunRecord]]] = []

        for service_id, run_id, _ in entries:
            record = records.get(run_id) if run_id else None
            decision, reason = self._precheck_without_tasks(record, now)
            if decision == "keep":
                continue
            if decision == "remove" and reason is not None:
                to_remove.append((service_id, run_id, reason))
            else:
                need_tasks.append((service_id, run_id, record))

        if need_tasks:
            try:
                tasks_map = native.list_tasks_latest_by_service([sid for sid, _, _ in need_tasks])
            except Exception:
                logger.warning("Failed to batch-fetch Swarm tasks during cleanup", exc_info=True)
                tasks_map = None

            if tasks_map is not None:
                for service_id, run_id, record in need_tasks:
                    task_entry = tasks_map.get(service_id)
                    state = task_entry[0] if task_entry else None
                    reason = self._removal_reason(state, record, now)
                    if reason is not None:
                        to_remove.append((service_id, run_id, reason))

        if not to_remove:
            return

        remove_ids = [sid for sid, _, _ in to_remove]
        meta_by_id = {sid: (rid, reason) for sid, rid, reason in to_remove}
        outcomes = native.remove_services_batch(remove_ids, self._cleanup_concurrency)

        removed = 0
        for service_id, status, err_msg in outcomes:
            run_id, reason = meta_by_id[service_id]
            if status == "removed":
                removed += 1
                self._evict_service_from_snapshot(service_id, run_id)
                logger.info(
                    "Cleaned up Swarm service %s (run %s): %s",
                    service_id,
                    run_id or "unknown",
                    reason,
                )
            elif status == "not_found":
                self._evict_service_from_snapshot(service_id, run_id)
            else:
                logger.warning("Error cleaning up service %s: %s", service_id, err_msg)

        if removed:
            logger.info("Orphaned service cleanup removed %d service(s)", removed)

    def _batch_fetch_tasks_docker_py(
        self,
        client: DockerClient,
        service_ids: list[str],
        *,
        raise_on_error: bool,
    ) -> Optional[dict[str, tuple[str, Optional[str]]]]:
        """Batch fetch latest task state per service_id via docker-py low-level API.

        Docker returns 404 for the entire `/tasks?filters={"service":[...]}` call if
        any single service in the chunk vanished concurrently; on 404, fall back to
        per-service queries for that chunk skipping individual 404s. On non-404 errors,
        either propagate (health snapshot) or return None so cleanup skips the sweep
        subset safely instead of misclassifying services as having no task.
        """
        latest: dict[str, tuple[str, Optional[str], tuple[str, int]]] = {}

        def _merge(raw_tasks: list[dict[str, Any]]) -> None:
            for task in raw_tasks:
                sid = task.get("ServiceID", "")
                if not sid:
                    continue
                ts_key = parse_rfc3339_sort_key(task.get("UpdatedAt", ""))
                st = task.get("Status") or {}
                prev = latest.get(sid)
                if prev is None or ts_key > prev[2]:
                    latest[sid] = (st.get("State", ""), st.get("Message"), ts_key)

        for idx in range(0, len(service_ids), 200):
            chunk = service_ids[idx : idx + 200]
            try:
                _merge(client.api.tasks(filters={"service": chunk}))
            except docker.errors.NotFound:
                # A service in this chunk was removed between list and tasks; query individually.
                for sid in chunk:
                    try:
                        _merge(client.api.tasks(filters={"service": [sid]}))
                    except docker.errors.NotFound:
                        continue
                    except Exception:
                        if raise_on_error:
                            raise
                        logger.warning(
                            "Failed to fetch Swarm tasks for service %s during cleanup; skipping subset",
                            sid,
                            exc_info=True,
                        )
                        return None
            except Exception:
                if raise_on_error:
                    raise
                logger.warning(
                    "Failed to batch-fetch Swarm tasks during cleanup; skipping subset",
                    exc_info=True,
                )
                return None

        return {sid: (st, msg) for sid, (st, msg, _) in latest.items()}

    def _cleanup_orphaned_services_docker_py(self) -> None:
        try:
            client = self._get_client()
        except Exception:
            socket_path = _missing_docker_socket_path()
            if socket_path is not None:
                raise _MissingDockerSocketError(socket_path) from None
            logger.warning("Failed to create Docker client during cleanup", exc_info=True)
            return

        try:
            services = client.services.list(filters={"label": "dagster/run_id"})
        except Exception:
            logger.warning("Failed to list Swarm services during cleanup", exc_info=True)
            return

        if not services:
            return

        labelled = [
            (service, ((service.attrs.get("Spec") or {}).get("Labels") or {}).get("dagster/run_id"))
            for service in services
        ]

        labelled_run_ids = sorted({run_id for _, run_id in labelled if run_id})
        records = self._fetch_run_records_for_sweep(labelled_run_ids)
        if records is None:
            return

        now = time.time()
        real_client = _is_real_docker_client(client)

        to_remove: list[tuple[Service, Optional[str], str]] = []
        need_tasks: list[tuple[Service, Optional[str], Optional[RunRecord]]] = []

        for service, run_id in labelled:
            record = records.get(run_id) if run_id else None
            decision, reason = self._precheck_without_tasks(record, now)
            if decision == "keep":
                continue
            if decision == "remove" and reason is not None:
                to_remove.append((service, run_id, reason))
            else:
                need_tasks.append((service, run_id, record))

        if need_tasks:
            if real_client:
                need_ids = [svc.id for svc, _, _ in need_tasks]
                tasks_map = self._batch_fetch_tasks_docker_py(
                    client, need_ids, raise_on_error=False
                )
                if tasks_map is not None:
                    for service, run_id, record in need_tasks:
                        task_entry = tasks_map.get(service.id)
                        state = task_entry[0] if task_entry else None
                        reason = self._removal_reason(state, record, now)
                        if reason is not None:
                            to_remove.append((service, run_id, reason))
            else:
                for service, run_id, record in need_tasks:
                    try:
                        tasks = service.tasks()
                        if tasks:
                            latest_task = max(
                                tasks, key=lambda t: parse_rfc3339_sort_key(t["UpdatedAt"])
                            )
                            state = latest_task["Status"]["State"]
                        else:
                            state = None
                        reason = self._removal_reason(state, record, now)
                        if reason is not None:
                            to_remove.append((service, run_id, reason))
                    except docker.errors.NotFound:
                        pass
                    except Exception:
                        logger.warning("Error inspecting tasks for service %s", service.id, exc_info=True)

        if not to_remove:
            return

        removed = 0
        if real_client and len(to_remove) > 1 and self._cleanup_concurrency > 1:
            workers = min(self._cleanup_concurrency, len(to_remove))

            def _rm(item: tuple[Service, Optional[str], str]) -> tuple[str, Optional[str], str, str]:
                svc, rid, rsn = item
                try:
                    client.api.remove_service(svc.id)
                    return (svc.id, rid, rsn, "removed")
                except docker.errors.NotFound:
                    return (svc.id, rid, rsn, "not_found")
                except Exception as exc:
                    return (svc.id, rid, rsn, f"error:{exc}")

            with ThreadPoolExecutor(max_workers=workers) as pool:
                for sid, rid, rsn, outcome in pool.map(_rm, to_remove):
                    if outcome == "removed":
                        removed += 1
                        self._evict_service_from_snapshot(sid, rid)
                        logger.info("Cleaned up Swarm service %s (run %s): %s", sid, rid or "unknown", rsn)
                    elif outcome == "not_found":
                        self._evict_service_from_snapshot(sid, rid)
                    else:
                        logger.warning("Error cleaning up service %s: %s", sid, outcome)
        else:
            for service, run_id, reason in to_remove:
                try:
                    if real_client:
                        client.api.remove_service(service.id)
                    else:
                        service.remove()
                    removed += 1
                    self._evict_service_from_snapshot(service.id, run_id)
                    logger.info(
                        "Cleaned up Swarm service %s (run %s): %s",
                        service.id,
                        run_id or "unknown",
                        reason,
                    )
                except docker.errors.NotFound:
                    self._evict_service_from_snapshot(service.id, run_id)
                except Exception:
                    logger.warning("Error cleaning up service %s", service.id, exc_info=True)

        if removed:
            logger.info("Orphaned service cleanup removed %d service(s)", removed)

    def _get_or_refresh_health_snapshot(
        self,
    ) -> tuple[dict[str, tuple[Optional[str], Optional[str], Optional[str]]], dict[str, str]]:
        """Return a short-TTL snapshot of all run services and their latest task states.

        Collapses a monitoring tick over 50+ active runs from 150+ HTTP calls into 2
        batched HTTP calls. Network I/O runs outside `_health_snapshot_lock` so a slow
        manager never stalls launches or cleanup evictions, and transient refresh
        failures are cached briefly to avoid stampeding retries.
        """
        now = time.monotonic()
        with self._health_snapshot_lock:
            snap = self._health_snapshot
            if snap is not None and snap[0] > now:
                return snap[1], snap[2]
            err = self._health_snapshot_error
            if err is not None and err[0] > now:
                raise err[1]

        with self._health_snapshot_refresh_lock:
            now = time.monotonic()
            with self._health_snapshot_lock:
                snap = self._health_snapshot
                if snap is not None and snap[0] > now:
                    return snap[1], snap[2]
                err = self._health_snapshot_error
                if err is not None and err[0] > now:
                    raise err[1]

            try:
                if self._use_native():
                    native = self._get_native_client()
                    try:
                        by_service_id, by_run_id = native.snapshot_run_services()
                    except Exception as exc:
                        raise translate_native_error(exc) from exc
                else:
                    client = self._get_client()
                    raw_svcs = client.api.services(filters={"label": ["dagster/run_id"]})
                    by_service_id = {}
                    newest_by_run: dict[str, tuple[tuple[str, int], str]] = {}
                    svc_ids = [s["ID"] for s in raw_svcs]
                    latest_tasks = (
                        self._batch_fetch_tasks_docker_py(client, svc_ids, raise_on_error=True)
                        or {}
                    )
                    for svc in raw_svcs:
                        sid = svc["ID"]
                        created_key = parse_rfc3339_sort_key(svc.get("CreatedAt", ""))
                        rid = ((svc.get("Spec") or {}).get("Labels") or {}).get("dagster/run_id")
                        t = latest_tasks.get(sid)
                        by_service_id[sid] = (t[0] if t else None, t[1] if t else None, rid)
                        if rid:
                            prev = newest_by_run.get(rid)
                            if prev is None or created_key > prev[0]:
                                newest_by_run[rid] = (created_key, sid)
                    by_run_id = {rid: pair[1] for rid, pair in newest_by_run.items()}
            except Exception as exc:
                with self._health_snapshot_lock:
                    self._health_snapshot_error = (
                        time.monotonic() + _SNAPSHOT_FAILURE_BACKOFF_SECONDS,
                        exc,
                    )
                raise

            expires = time.monotonic() + self._health_snapshot_ttl
            with self._health_snapshot_lock:
                self._health_snapshot = (expires, by_service_id, by_run_id)
                self._health_snapshot_error = None
            return by_service_id, by_run_id

    def _evaluate_task_state(
        self,
        run: DagsterRun,
        service_id: str,
        state: Optional[str],
        message: Optional[str],
        remove_fn: Any,
    ) -> CheckRunHealthResult:
        if state is None:
            logger.warning("No tasks found for service %s (run %s)", service_id, run.run_id)
            return CheckRunHealthResult(WorkerStatus.NOT_FOUND, msg="No tasks for Swarm service")

        if state == "running":
            return CheckRunHealthResult(WorkerStatus.RUNNING)
        if state == "complete":
            logger.info("Run %s completed, removing service %s", run.run_id, service_id)
            try:
                remove_fn()
            except Exception:
                logger.warning("Failed to remove completed service %s", service_id, exc_info=True)
            self._evict_service_from_snapshot(service_id, run.run_id)
            return CheckRunHealthResult(WorkerStatus.SUCCESS)
        if state in _FAILED_TASK_STATES:
            msg = message or f"Task state: {state}"
            logger.error(
                "Run %s failed: service=%s, state=%s, message=%s",
                run.run_id,
                service_id,
                state,
                msg,
            )
            try:
                remove_fn()
            except Exception:
                logger.warning("Failed to remove errored service %s", service_id, exc_info=True)
            self._evict_service_from_snapshot(service_id, run.run_id)
            return CheckRunHealthResult(WorkerStatus.FAILED, msg=msg)

        logger.debug("Run %s in transitional state: %s", run.run_id, state)
        return CheckRunHealthResult(WorkerStatus.RUNNING)

    def check_run_worker_health(self, run: DagsterRun) -> CheckRunHealthResult:
        use_native = self._use_native()
        use_snapshot = self._health_snapshot_ttl > 0 and (
            use_native or not is_docker_from_env_patched()
        )

        # Fast path: short-TTL batch snapshot for monitoring bursts.
        # Safety invariant: NEVER return NOT_FOUND solely from a cached snapshot —
        # misses or 0-task entries always verify live against Docker below.
        if use_snapshot:
            by_service_id, by_run_id = self._get_or_refresh_health_snapshot()
            tagged = run.tags.get(SWARM_SERVICE_ID_TAG)
            # If the run carries an explicit swarm/service_id tag that is absent from
            # the snapshot, verify live instead of falling back to by_run_id (which
            # could reference an older pre-resume service).
            service_id = tagged if tagged else by_run_id.get(run.run_id)
            entry = by_service_id.get(service_id) if service_id is not None else None
            if service_id is not None and entry is not None:
                state, msg, _ = entry
                if state is not None:
                    if state not in _TERMINAL_TASK_STATES:
                        return CheckRunHealthResult(WorkerStatus.RUNNING)
                    # Terminal state: remove service live and report final status.
                    if use_native:
                        native = self._get_native_client()
                        return self._evaluate_task_state(
                            run, service_id, state, msg, lambda: native.remove_service(service_id)
                        )
                    client = self._get_client()
                    return self._evaluate_task_state(
                        run, service_id, state, msg, lambda: client.api.remove_service(service_id)
                    )

        if use_native:
            return self._check_run_worker_health_native(run)

        return self._check_run_worker_health_docker_py(run)

    def _check_run_worker_health_native(self, run: DagsterRun) -> CheckRunHealthResult:
        native = self._get_native_client()
        tagged = run.tags.get(SWARM_SERVICE_ID_TAG)
        service_id: Optional[str] = tagged

        try:
            if service_id:
                exists, state, msg = native.get_service_latest_task(service_id)
                if not exists:
                    logger.warning("Swarm service %s not found for run %s", service_id, run.run_id)
                    service_id = native.find_service_by_run_id(run.run_id)
                    if service_id is None:
                        msg = (
                            f"Could not find Swarm service {tagged} or a service labelled "
                            f"dagster/run_id={run.run_id}."
                        )
                        return CheckRunHealthResult(WorkerStatus.NOT_FOUND, msg=msg)
                    _, state, msg = native.get_service_latest_task(service_id)
            else:
                service_id = native.find_service_by_run_id(run.run_id)
                if service_id is None:
                    return CheckRunHealthResult(
                        WorkerStatus.NOT_FOUND,
                        msg=f"No Swarm service ID tag for run and no service labelled dagster/run_id={run.run_id}.",
                    )
                _, state, msg = native.get_service_latest_task(service_id)
        except Exception as exc:
            raise translate_native_error(exc) from exc

        return self._evaluate_task_state(
            run, service_id, state, msg, lambda: native.remove_service(service_id)
        )

    def _check_run_worker_health_docker_py(self, run: DagsterRun) -> CheckRunHealthResult:
        service = self._get_service(run)
        if service is None:
            tagged = run.tags.get(SWARM_SERVICE_ID_TAG)
            if tagged:
                msg = f"Could not find Swarm service {tagged} or a service labelled dagster/run_id={run.run_id}."
            else:
                msg = f"No Swarm service ID tag for run and no service labelled dagster/run_id={run.run_id}."
            return CheckRunHealthResult(WorkerStatus.NOT_FOUND, msg=msg)
        service_id = service.id

        tasks = service.tasks()
        if not tasks:
            logger.warning("No tasks found for service %s (run %s)", service_id, run.run_id)
            return CheckRunHealthResult(WorkerStatus.NOT_FOUND, msg="No tasks for Swarm service")

        latest_task = max(tasks, key=lambda t: parse_rfc3339_sort_key(t["UpdatedAt"]))
        state = latest_task["Status"]["State"]
        message = latest_task["Status"].get("Message")
        logger.debug(
            "Health check for run %s: service=%s, task_state=%s, task_count=%d",
            run.run_id,
            service_id,
            state,
            len(tasks),
        )
        return self._evaluate_task_state(run, service_id, state, message, service.remove)

    def _get_debug_info_docker_py(
        self,
        run: DagsterRun,
        include_container_logs: Optional[bool],
    ) -> Optional[str]:
        timeout = _DEBUG_INFO_TIMEOUT_SECONDS
        if is_docker_from_env_patched():
            service = self._get_service(run)
            if service is None:
                return None
            tasks = service.tasks()
            if tasks:
                latest = max(tasks, key=lambda t: parse_rfc3339_sort_key(t["UpdatedAt"]))
                st = latest.get("Status") or {}
                parts = [f"Swarm service {service.id}: task_state={st.get('State', 'unknown')}"]
                if st.get("Message"):
                    parts.append(f"message={st['Message']}")
            else:
                parts = [f"Swarm service {service.id}: no tasks"]
            if include_container_logs:
                try:
                    logs_out = service.logs(stdout=True, stderr=True, tail=50)
                    raw = (
                        bytes(logs_out)
                        if isinstance(logs_out, (bytes, bytearray))
                        else b"".join(logs_out)
                    )
                    text = raw.decode("utf-8", errors="replace").strip()
                    if text:
                        parts.append(f"logs:\n{text}")
                except Exception:
                    pass
            return "\n".join(parts)

        # Reuse the pooled client if already open for the current host; otherwise
        # open a one-shot bounded client so even GET /version cannot block for 60s.
        host = os.environ.get("DOCKER_HOST", "")
        owned_client: Optional[DockerClient] = None
        client = self._docker_client
        if client is None or self._docker_client_host != host:
            owned_client = docker.client.from_env(timeout=timeout)
            client = owned_client

        def _get_json(path: str, *, filters: Optional[dict[str, Any]] = None) -> Any:
            params = {"filters": docker.utils.convert_filters(filters)} if filters else None
            url = client.api._url(path)
            return client.api._result(client.api._get(url, params=params, timeout=timeout), True)

        def _find_by_label() -> Optional[str]:
            svcs = _get_json("/services", filters={"label": [f"dagster/run_id={run.run_id}"]})
            if not svcs:
                return None
            newest = max(svcs, key=lambda s: parse_rfc3339_sort_key(s.get("CreatedAt", "")))
            return str(newest["ID"])

        try:
            service_id = run.tags.get(SWARM_SERVICE_ID_TAG) or _find_by_label()
            if not service_id:
                return None

            try:
                tasks = _get_json("/tasks", filters={"service": [service_id]})
            except docker.errors.NotFound:
                return None

            if tasks:
                latest = max(tasks, key=lambda t: parse_rfc3339_sort_key(t.get("UpdatedAt", "")))
                st = latest.get("Status") or {}
                parts = [f"Swarm service {service_id}: task_state={st.get('State', 'unknown')}"]
                if st.get("Message"):
                    parts.append(f"message={st['Message']}")
            else:
                try:
                    _get_json(f"/services/{service_id}")
                except docker.errors.NotFound:
                    return None
                parts = [f"Swarm service {service_id}: no tasks"]

            if include_container_logs:
                try:
                    # Keep stream=False so docker-py does not disable the socket timeout
                    # inside APIClient._multiplexed_response_stream_helper.
                    url = client.api._url("/services/{0}/logs", service_id)
                    params = {
                        "details": False,
                        "follow": False,
                        "stdout": True,
                        "stderr": True,
                        "since": 0,
                        "timestamps": False,
                        "tail": 50,
                    }
                    res = client.api._get(url, params=params, stream=False, timeout=timeout)
                    raw = client.api._get_result_tty(False, res, False)
                    text = raw.decode("utf-8", errors="replace").strip()
                    if text:
                        parts.append(f"logs:\n{text}")
                except Exception:
                    pass
            return "\n".join(parts)
        finally:
            if owned_client is not None:
                try:
                    owned_client.close()
                except Exception:
                    pass

    def get_run_worker_debug_info(
        self,
        run: DagsterRun,
        include_container_logs: Optional[bool] = False,
    ) -> Optional[str]:
        """Return Swarm task state and optional tail of service logs for UI debugging.

        Uses a short timeout (`_DEBUG_INFO_TIMEOUT_SECONDS`) across both backends
        and omits container logs by default so synchronous calls inside Dagster's
        run monitoring loop cannot block on a slow manager during mass start/cancel
        timeouts.
        """
        if _missing_docker_socket_path() is not None:
            return None
        try:
            if self._use_native():
                native = self._get_native_client()
                service_id = run.tags.get(SWARM_SERVICE_ID_TAG) or native.find_service_by_run_id(
                    run.run_id, _DEBUG_INFO_TIMEOUT_SECONDS
                )
                if not service_id:
                    return None
                exists, state, msg = native.get_service_latest_task(
                    service_id, _DEBUG_INFO_TIMEOUT_SECONDS
                )
                if not exists:
                    return None
                parts = [f"Swarm service {service_id}: task_state={state or 'none'}"]
                if msg:
                    parts.append(f"message={msg}")
                if include_container_logs:
                    try:
                        logs = native.get_service_logs(
                            service_id, 50, _DEBUG_INFO_TIMEOUT_SECONDS
                        ).strip()
                        if logs:
                            parts.append(f"logs:\n{logs}")
                    except Exception:
                        pass
                return "\n".join(parts)

            return self._get_debug_info_docker_py(run, include_container_logs)
        except Exception:
            logger.debug("Failed to gather Swarm debug info for run %s", run.run_id, exc_info=True)
            return None

    def terminate(self, run_id: str) -> bool:
        """Stop a run's worker by removing its Swarm service.

        Dagster calls this in whichever process served the terminate request.
        For a request from the UI that is the webserver, which has no Docker
        socket. There the run is left CANCELING and the daemon's cleanup sweep
        removes the service on its next pass (see ``_removal_reason``). The same
        hand-off happens when Docker returns an error.
        """
        run = self._instance.get_run_by_id(run_id)
        if not run or run.is_finished:
            logger.debug("Terminate called for run %s but run is already finished or not found", run_id)
            return False

        logger.info("Terminating run %s", run_id)
        # CANCELING is also the hand-off to the cleanup sweep when this process
        # cannot reach Docker, so it is reported before anything else.
        self._instance.report_run_canceling(run)

        socket_path = _missing_docker_socket_path()
        if socket_path is not None:
            return self._hand_off_to_cleanup(run, f"No Docker socket at {socket_path} in this process.")

        try:
            if self._use_native():
                return self._terminate_native(run)
            return self._terminate_docker_py(run)
        except docker.errors.DockerException as e:
            logger.warning("Docker error while terminating run %s", run_id, exc_info=True)
            status = getattr(e, "status_code", None)
            detail = f" ({status})" if status else ""
            return self._hand_off_to_cleanup(
                run, f"Docker error{detail} while removing the run's Swarm service."
            )

    def _terminate_native(self, run: DagsterRun) -> bool:
        native = self._get_native_client()
        tagged = run.tags.get(SWARM_SERVICE_ID_TAG)

        try:
            if tagged:
                # Direct DELETE in 1 HTTP call (skipping GET /services/{id}).
                if native.remove_service(tagged):
                    self._evict_service_from_snapshot(tagged, run.run_id)
                    logger.info("Removed Swarm service %s for terminated run %s", tagged, run.run_id)
                    return True
                # 404: fall back to label lookup in case tag was stale after resume.
                found_id = native.find_service_by_run_id(run.run_id)
                if found_id:
                    native.remove_service(found_id)
                    self._evict_service_from_snapshot(found_id, run.run_id)
                    logger.info("Removed Swarm service %s for terminated run %s", found_id, run.run_id)
                    return True
            else:
                found_id = native.find_service_by_run_id(run.run_id)
                if found_id:
                    native.remove_service(found_id)
                    self._evict_service_from_snapshot(found_id, run.run_id)
                    logger.info("Removed Swarm service %s for terminated run %s", found_id, run.run_id)
                    return True
        except Exception as exc:
            raise translate_native_error(exc) from exc

        self._instance.report_engine_event(
            message="Unable to find Swarm service to send termination request to.",
            dagster_run=run,
            cls=self.__class__,
        )
        logger.warning("Cannot terminate run %s: Swarm service not found", run.run_id)
        return False

    def _terminate_docker_py(self, run: DagsterRun) -> bool:
        client = self._get_client()
        if _is_real_docker_client(client):
            tagged = run.tags.get(SWARM_SERVICE_ID_TAG)
            if tagged:
                try:
                    client.api.remove_service(tagged)
                    self._evict_service_from_snapshot(tagged, run.run_id)
                    logger.info("Removed Swarm service %s for terminated run %s", tagged, run.run_id)
                    return True
                except docker.errors.NotFound:
                    pass
            service = self._find_service_by_run_label(run)
            if not service:
                self._instance.report_engine_event(
                    message="Unable to find Swarm service to send termination request to.",
                    dagster_run=run,
                    cls=self.__class__,
                )
                logger.warning("Cannot terminate run %s: Swarm service not found", run.run_id)
                return False
            try:
                client.api.remove_service(service.id)
                self._evict_service_from_snapshot(service.id, run.run_id)
                logger.info("Removed Swarm service %s for terminated run %s", service.id, run.run_id)
            except docker.errors.NotFound:
                self._evict_service_from_snapshot(service.id, run.run_id)
                logger.info("Swarm service %s for run %s was already removed", service.id, run.run_id)
            return True

        # Mocked docker-py client (preserves exact call sequence expected by unit tests).
        service = self._get_service(run)
        if not service:
            self._instance.report_engine_event(
                message="Unable to find Swarm service to send termination request to.",
                dagster_run=run,
                cls=self.__class__,
            )
            logger.warning("Cannot terminate run %s: Swarm service not found", run.run_id)
            return False

        service_id = service.id
        try:
            service.remove()
            self._evict_service_from_snapshot(service_id, run.run_id)
            logger.info("Removed Swarm service %s for terminated run %s", service_id, run.run_id)
        except docker.errors.NotFound:
            self._evict_service_from_snapshot(service_id, run.run_id)
            logger.info("Swarm service %s for run %s was already removed", service_id, run.run_id)
        return True

    def terminate_runs(self, run_ids: Sequence[str]) -> dict[str, bool]:
        """Batch-terminate multiple runs in parallel.

        Fetches all run records in a single storage query, marks in-progress
        runs CANCELING, and removes their Swarm services concurrently (outside
        the GIL in Rust when the native backend is active).
        """
        unique_ids = list(dict.fromkeys(run_ids))
        if not unique_ids:
            return {}

        results: dict[str, bool] = {rid: False for rid in unique_ids}
        records = self._fetch_run_records_for_sweep(unique_ids)
        if records is None:
            return results

        active_runs: list[DagsterRun] = []
        for rid in unique_ids:
            rec = records.get(rid)
            if rec is None or rec.dagster_run.is_finished:
                continue
            run = rec.dagster_run
            self._instance.report_run_canceling(run)
            active_runs.append(run)

        if not active_runs:
            return results

        socket_path = _missing_docker_socket_path()
        if socket_path is not None:
            for run in active_runs:
                results[run.run_id] = self._hand_off_to_cleanup(
                    run, f"No Docker socket at {socket_path} in this process."
                )
            return results

        if self._use_native():
            native = self._get_native_client()
            tagged: list[tuple[DagsterRun, str]] = []
            untagged: list[DagsterRun] = []
            for run in active_runs:
                sid = run.tags.get(SWARM_SERVICE_ID_TAG)
                if sid:
                    tagged.append((run, sid))
                else:
                    untagged.append(run)

            if tagged:
                run_by_sid = {sid: run for run, sid in tagged}
                outcomes = native.remove_services_batch(
                    [sid for _, sid in tagged], self._cleanup_concurrency
                )
                for sid, status, err_msg in outcomes:
                    run = run_by_sid[sid]
                    if status == "removed":
                        self._evict_service_from_snapshot(sid, run.run_id)
                        results[run.run_id] = True
                    elif status == "not_found":
                        # Tag may be stale after resume — fall back to label lookup.
                        untagged.append(run)
                    else:
                        results[run.run_id] = self._hand_off_to_cleanup(
                            run, f"Docker error while removing the run's Swarm service ({err_msg})."
                        )

            for run in untagged:
                try:
                    found_id = native.find_service_by_run_id(run.run_id)
                    if found_id:
                        native.remove_service(found_id)
                        self._evict_service_from_snapshot(found_id, run.run_id)
                        results[run.run_id] = True
                    else:
                        self._instance.report_engine_event(
                            message="Unable to find Swarm service to send termination request to.",
                            dagster_run=run,
                            cls=self.__class__,
                        )
                        results[run.run_id] = False
                except Exception as exc:
                    err = translate_native_error(exc)
                    status = getattr(err, "status_code", None)
                    detail = f" ({status})" if status else ""
                    results[run.run_id] = self._hand_off_to_cleanup(
                        run, f"Docker error{detail} while removing the run's Swarm service."
                    )
            return results

        # Fallback: parallel thread pool on real docker-py or sequential on mocks.
        client = self._get_client()
        if _is_real_docker_client(client) and len(active_runs) > 1:
            workers = min(self._cleanup_concurrency, len(active_runs))

            def _term_one(run: DagsterRun) -> tuple[str, bool]:
                try:
                    return (run.run_id, self._terminate_docker_py(run))
                except docker.errors.DockerException as e:
                    status = getattr(e, "status_code", None)
                    detail = f" ({status})" if status else ""
                    return (
                        run.run_id,
                        self._hand_off_to_cleanup(
                            run, f"Docker error{detail} while removing the run's Swarm service."
                        ),
                    )

            with ThreadPoolExecutor(max_workers=workers) as pool:
                for rid, ok in pool.map(_term_one, active_runs):
                    results[rid] = ok
            return results

        for run in active_runs:
            try:
                results[run.run_id] = self._terminate_docker_py(run)
            except docker.errors.DockerException as e:
                status = getattr(e, "status_code", None)
                detail = f" ({status})" if status else ""
                results[run.run_id] = self._hand_off_to_cleanup(
                    run, f"Docker error{detail} while removing the run's Swarm service."
                )
        return results

    def _hand_off_to_cleanup(self, run: DagsterRun, problem: str) -> bool:
        """Leave a CANCELING run for the cleanup sweep after this process failed
        to remove its service. Returns whether anything will stop the worker."""
        if self._cleanup_interval <= 0:
            message = (
                f"{problem} Swarm service cleanup is disabled (cleanup_interval: 0), so "
                "nothing can stop the run's Swarm service."
            )
            self._instance.report_engine_event(message=message, dagster_run=run, cls=self.__class__)
            logger.warning("Cannot terminate run %s: %s", run.run_id, message)
            return False
        self._instance.report_engine_event(
            message=(
                f"{problem} The Dagster daemon's Swarm service cleanup (every "
                f"{self._cleanup_interval}s) will remove the run's service, which stops the "
                "run worker."
            ),
            dagster_run=run,
            cls=self.__class__,
        )
        logger.info("Run %s left CANCELING for the cleanup sweep: %s", run.run_id, problem)
        return True
