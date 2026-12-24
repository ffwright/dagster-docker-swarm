# Changelog

## Unreleased

### Added

- **`placement: least-reserved`**: the launcher can pin each run to the node with
  the most unreserved CPU that meets its constraints and has room for it. Swarm's
  own choice, still the default (`placement: swarm`), is the node with the fewest
  tasks, which can send run after run to one node while others are idle. A run
  that sets its own `platforms` or `preferences` is left to Swarm, as is any run
  when Docker takes more than 5 seconds to answer the launcher's lookups.

## 0.3.1

### Packaging

- Switched build backend from `hatchling` to `maturin` (`>=1.7,<2.0`) to build
  prebuilt native `abi3-py310` wheels containing `dagster_docker_swarm._native`
  while preserving pure-Python fallback to `docker-py` if `_native` is absent.
- Added `.github/workflows/release.yml` (on `v*` tags / `workflow_dispatch`)
  building and verifying `manylinux_2_28` (`x86_64`, `aarch64`), `macos`
  (`aarch64`), and `sdist` artifacts with `PyO3/maturin-action`.
- Updated `.github/workflows/ci.yml` to verify both pure-Python fallback
  (`HAS_NATIVE is False`) and the built `manylinux_2_28_x86_64` wheel
  (`HAS_NATIVE is True`) plus compatibility matrix builds with Rust.

### Fixed

- **DELETE retry race hardening (`rust/src/http.rs`)**: Tracked whether any
  request bytes were written in `write_all_tracked` so mutating methods
  (`DELETE`, `POST`) are only retried on reused keep-alive sockets when zero
  bytes left the client (never on partial write, flush error, or read failure),
  preventing a dropped response after a successful `DELETE` from turning into a
  spurious `404`. Added unit and Unix-socket regression tests.
- **`get_run_worker_debug_info` 5s timeout parity**: Applied
  `_DEBUG_INFO_TIMEOUT_SECONDS` consistently across both backends, including
  native `find_service_by_run_id` when `swarm/service_id` is absent and
  `docker-py` service, task, log, and cold-start `/version` requests (keeping
  `stream=False` on log reads so `docker-py` does not disable the socket
  timeout).
- **Mount-target deduplication (`SwarmContainerContext`)**: Merging instance
  and per-code-location mounts now deduplicates by normalized `target` path
  (code-location mount overrides instance mount on the same target) instead of
  blindly concatenating and triggering Docker Swarm's `duplicate mount point`
  rejection.

## 0.3.0

### Performance

- **Optional Rust native Engine API client (`dagster_docker_swarm._native`)**:
  Direct HTTP/1.1 keep-alive Unix-socket and TCP client written in Rust (PyO3,
  `abi3-py310`) that runs all socket I/O, JSON serialization/deserialization,
  and parallel service removals outside the Python GIL (`py.detach`). Falls
  back transparently to the optimized `docker-py` backend on Windows, TLS/SSH
  endpoints, pure-Python installs, or mocked test clients.
- **Zero-regex Rust OCI image validator** with LRU caching (84%+ faster).
- **Eliminated per-call `docker.client.from_env()` churn**: Both backends reuse
  a thread-safe persistent connection pool (eliminating per-call `GET /version`,
  `~/.docker/config.json` disk reads, and leaked socket pools) and close cleanly
  in `dispose()`.
- **Eliminated launch bottlenecks (98%+ faster `launch_run` / `resume_run`)**:
  - Batched + TTL-cached Swarm secret lookups (`secret_cache_ttl`, default 300s)
    with automatic cache invalidation and retry on secret rotation errors.
  - Direct `X-Registry-Auth` header encoding (eliminating per-launch `POST /auth`
    registry round-trips and `docker-credential-*` subprocess forks).
  - Direct `POST /services/create` returning only the service ID (eliminating
    `docker-py`'s redundant follow-up `GET /services/{id}`).
  - Pre-built launcher base `SwarmContainerContext` and `Mount` objects, plus
    single-pass `SwarmContainerContext.create_for_run` (82%+ faster).
  - `add_run_tags` now runs before `report_engine_event` to narrow the startup
    tag race window with `PIPELINE_START`.
- **Batched health-check snapshots (98%+ faster `check_run_worker_health`)**:
  Short-TTL snapshot (`health_snapshot_ttl`, default 5s) collapses a monitoring
  tick over 50+ runs from 150+ HTTP calls into 2 calls (`GET /services` +
  `GET /tasks`), while always verifying misses and empty-task entries live
  against Docker before ever reporting `NOT_FOUND`.
- **Skip-active + parallel cleanup sweeps (95%+ faster `_cleanup_orphaned_services`)**:
  Classifies active (`STARTING`/`STARTED`), `CANCELING`, `CANCELED`, and
  past-grace finished runs from run storage BEFORE fetching any Swarm tasks,
  batch-fetches tasks only for the remaining grace-window/unregistered subset,
  and removes orphaned services concurrently (`cleanup_concurrency`, default 8).
- **Direct `terminate` & parallel `terminate_runs`**:
  `terminate` issues a direct `DELETE /services/{id}` (skipping `GET /services/{id}`
  and `GET /version`), falling back to label lookup only on 404. Added
  `terminate_runs(run_ids)` for parallel bulk cancellation.

### Added

- `endpoint_mode` config option (`"dnsrr"` or `"vip"`): setting `"dnsrr"` halves
  overlay IP usage per one-shot run container and avoids cluster-wide IPVS VIP
  churn.
- `get_run_worker_debug_info(run, include_container_logs=True)` implementation
  returning Swarm task state, error messages, and demultiplexed service logs.
- Configurable tuning options: `backend`, `secret_cache_ttl`,
  `health_snapshot_ttl`, `cleanup_concurrency`, `endpoint_mode`, and
  `registry_auth_cache_ttl`.

## 0.2.3

### Fixed

- The cleanup sweep removes the Swarm service of every finished run, whatever
  its task is doing. Before, it removed a service only once Swarm reported the
  task ended. A run that Dagster's monitoring daemon failed on its start
  timeout kept a pending task forever, holding addresses on the overlay
  network, and the worker of a run cancelled from the UI kept running. Now a
  CANCELED or CANCELING run's worker is stopped on the next sweep, and a worker
  still running 60 seconds after its run ended SUCCESS or FAILURE is stopped.
  Run storage is read once per sweep; if it cannot be read, the sweep removes
  nothing.
- Terminating a run from a process without the Docker socket (normally the
  webserver) marks the run CANCELING and leaves the service to the daemon's
  next sweep, instead of failing. The same applies when Docker returns an error
  during `terminate`.
- A transient Docker API error during a health check (a 503 during a manager
  election, say) no longer reports the run's worker as not found, which made
  run monitoring fail a healthy run. Only a 404 means "no service"; other
  errors propagate and monitoring checks again on its next poll.
- Health checks, sweeps and `terminate` no longer log in to the registry. Only
  a launch does, as only creating a service needs registry credentials.
- Setting `labels` in `service_kwargs` no longer fails every launch with a
  TypeError. Your labels are merged with the launcher's `dagster/run_id` and
  `dagster/job_name`, which win on conflict. The other keys the launcher sets
  itself (`args`, `env`, `image`, `mode`, `mounts`, `name`, `networks`,
  `restart_policy`, `secrets`) still fail the launch, now with an error naming
  each key and the field to use instead.
- A `resources` entry in `service_kwargs` with a top-level key other than
  `Limits` or `Reservations`, such as docker-py's `mem_limit`, fails the launch.
  The engine ignores such keys, so the run used to start with no limits.
- Mount entries pass `read_only`, `consistency`, `propagation`, `no_copy`,
  `labels`, `tmpfs_size` and `tmpfs_mode` to Docker. They were dropped before,
  so a mount with `read_only: true` was writable. A `tmpfs` mount no longer
  needs a `source`, and unknown keys are logged as ignored.
- The sdist contains only the package, tests and metadata. Earlier sdists could
  include untracked files from the machine that built them.

### Upgrade notes

- Set `run_monitoring.cancel_timeout_seconds` to at least `cleanup_interval` +
  60 (420 with the default interval), so that a run cancelled from the UI
  records its own cancellation. See *Terminating runs* in the README.
- A mount with `read_only: true` is now read-only.
- A `service_kwargs.resources` written with docker-py's names (`mem_limit`,
  `cpu_limit`, ...) now fails every launch; it never applied any limits.
  Rewrite it as `Limits` and `Reservations` with `MemoryBytes` and `NanoCPUs`.

### Other

- Tested on Python 3.10 to 3.14, and from the lowest supported versions
  (`dagster` 1.9.0, `docker` 7.0.0) to the latest.
- Continuous integration on GitHub Actions.

## 0.2.2 (2026-10-14)

- Find a run's service by its `dagster/run_id` label when the run's
  `swarm/service_id` tag is missing or names a service that no longer exists,
  instead of reporting a live run as not found.

## 0.2.1 (2026-08-20)

- Stop the cleanup thread in a process that has no Docker socket (the
  webserver), instead of logging an error on every sweep.

## 0.2.0 (2026-05-28)

- Per-code-location configuration through `container_context["docker_swarm"]`.
- Swarm secrets, mounted at `/run/secrets/<filename>`.

Earlier releases: see the git history.
