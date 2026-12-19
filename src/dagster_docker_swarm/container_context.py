from typing import TYPE_CHECKING, Any, NamedTuple, Optional

if TYPE_CHECKING:
    from dagster._core.storage.dagster_run import DagsterRun

    from dagster_docker_swarm.run_launcher import SwarmRunLauncher


DOCKER_SWARM_CONTAINER_CONTEXT_KEY = "docker_swarm"

_EMPTY_LIST: list[Any] = []
_EMPTY_DICT: dict[str, Any] = {}


def _mount_target_key(mount: dict[str, Any]) -> Optional[str]:
    target = mount.get("target") or mount.get("Target")
    if isinstance(target, str) and target:
        return target.rstrip("/") or "/"
    return None


def _merge_mounts(
    base_mounts: list[dict[str, Any]],
    override_mounts: Optional[list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Merge mount lists, replacing any base mount that shares the same target path.

    Docker Swarm rejects service specs with duplicate mount targets. Deduplicating
    by normalized target lets a code location override an instance-level mount
    (e.g. switching mount options or read-only mode) without collisions.
    """
    if not override_mounts:
        return list(base_mounts)
    if not base_mounts:
        return list(override_mounts)

    merged = list(base_mounts)
    index_by_target: dict[str, int] = {}
    for idx, mount in enumerate(merged):
        key = _mount_target_key(mount)
        if key is not None:
            index_by_target[key] = idx

    for mount in override_mounts:
        key = _mount_target_key(mount)
        if key is not None and key in index_by_target:
            merged[index_by_target[key]] = mount
        else:
            if key is not None:
                index_by_target[key] = len(merged)
            merged.append(mount)
    return merged


class SwarmContainerContext(NamedTuple):
    """Hierarchical configuration context for Swarm services.

    Allows instance-level config (dagster.yaml) to be extended or overridden
    by per-code-location config sourced from
    ``job_code_origin.repository_origin.container_context["docker_swarm"]``.

    Merge rules:
      - registry: code-location replaces instance entirely (None preserves base)
      - env_vars, networks, secrets: lists are concatenated
      - mounts: merged by normalized target path (code-location overrides same target)
      - service_kwargs: shallow dict merge (code-location keys win)
    """

    registry: Optional[dict[str, str]] = None
    env_vars: list[str] = []
    networks: list[str] = []
    mounts: list[dict[str, Any]] = []
    service_kwargs: dict[str, Any] = {}
    secrets: list[dict[str, Any]] = []

    def merge(self, other: "SwarmContainerContext") -> "SwarmContainerContext":
        return SwarmContainerContext(
            registry=other.registry if other.registry is not None else self.registry,
            env_vars=[*self.env_vars, *other.env_vars] if other.env_vars else list(self.env_vars),
            networks=[*self.networks, *other.networks] if other.networks else list(self.networks),
            mounts=_merge_mounts(self.mounts, other.mounts),
            service_kwargs={**self.service_kwargs, **other.service_kwargs}
            if other.service_kwargs
            else dict(self.service_kwargs),
            secrets=[*self.secrets, *other.secrets] if other.secrets else list(self.secrets),
        )

    @classmethod
    def create_from_config(cls, run_launcher: "SwarmRunLauncher") -> "SwarmContainerContext":
        """Build a context from the launcher's instance-level config."""
        return cls(
            registry=run_launcher.registry,
            env_vars=list(run_launcher.env_vars) if run_launcher.env_vars else [],
            networks=list(run_launcher.networks) if run_launcher.networks else [],
            mounts=list(run_launcher.mounts) if run_launcher.mounts else [],
            service_kwargs=dict(run_launcher.service_kwargs) if run_launcher.service_kwargs else {},
            secrets=list(run_launcher.secrets) if run_launcher.secrets else [],
        )

    @classmethod
    def create_from_dict(cls, d: dict[str, Any]) -> "SwarmContainerContext":
        """Build a context from the ``docker_swarm`` sub-dict of a code-location's container_context."""
        if not d:
            return cls(
                registry=None,
                env_vars=[],
                networks=[],
                mounts=[],
                service_kwargs={},
                secrets=[],
            )
        return cls(
            registry=d.get("registry"),
            env_vars=list(d["env_vars"]) if d.get("env_vars") else [],
            networks=list(d["networks"]) if d.get("networks") else [],
            mounts=list(d["mounts"]) if d.get("mounts") else [],
            service_kwargs=dict(d["service_kwargs"]) if d.get("service_kwargs") else {},
            secrets=list(d["secrets"]) if d.get("secrets") else [],
        )

    @classmethod
    def create_for_run(
        cls,
        pipeline_run: "DagsterRun",
        run_launcher: Optional["SwarmRunLauncher"],
    ) -> "SwarmContainerContext":
        """Build a merged context: launcher-level config + per-code-location config.

        Single-pass merge avoids allocating intermediate contexts on every launch.
        """
        swarm_ctx: Optional[dict[str, Any]] = None
        job_code_origin = getattr(pipeline_run, "job_code_origin", None)
        if job_code_origin is not None:
            repo_origin = getattr(job_code_origin, "repository_origin", None)
            if repo_origin is not None:
                container_context = getattr(repo_origin, "container_context", None)
                if container_context:
                    swarm_ctx = container_context.get(DOCKER_SWARM_CONTAINER_CONTEXT_KEY)

        if run_launcher is None:
            return cls.create_from_dict(swarm_ctx) if swarm_ctx else cls(
                registry=None, env_vars=[], networks=[], mounts=[], service_kwargs={}, secrets=[]
            )

        base_registry = run_launcher.registry
        base_env = run_launcher.env_vars or _EMPTY_LIST
        base_nets = run_launcher.networks or _EMPTY_LIST
        base_mounts = run_launcher.mounts or _EMPTY_LIST
        base_kwargs = run_launcher.service_kwargs or _EMPTY_DICT
        base_secrets = run_launcher.secrets or _EMPTY_LIST

        if not swarm_ctx:
            # Always return fresh copies of mutable lists/dicts so callers cannot
            # accidentally mutate the launcher's configuration.
            return cls(
                registry=base_registry,
                env_vars=list(base_env),
                networks=list(base_nets),
                mounts=list(base_mounts),
                service_kwargs=dict(base_kwargs),
                secrets=list(base_secrets),
            )

        cl_registry = swarm_ctx.get("registry")
        cl_env = swarm_ctx.get("env_vars")
        cl_nets = swarm_ctx.get("networks")
        cl_mounts = swarm_ctx.get("mounts")
        cl_kwargs = swarm_ctx.get("service_kwargs")
        cl_secrets = swarm_ctx.get("secrets")

        return cls(
            registry=cl_registry if cl_registry is not None else base_registry,
            env_vars=[*base_env, *cl_env] if cl_env else list(base_env),
            networks=[*base_nets, *cl_nets] if cl_nets else list(base_nets),
            mounts=_merge_mounts(base_mounts, cl_mounts),
            service_kwargs={**base_kwargs, **cl_kwargs} if cl_kwargs else dict(base_kwargs),
            secrets=[*base_secrets, *cl_secrets] if cl_secrets else list(base_secrets),
        )
