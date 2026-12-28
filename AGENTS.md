# tandem

## Commands

- `scripts/run_static_checks.sh`: every static check of CI's `checks` job but the types, from any directory; it stops at the first failure.
- `uv run pyright` and `uv run pyright --verifytypes tandem --ignoreexternal`: the types, which CI's `checks` job checks in two steps of its own.
- `quality check`: runs the gate's rules locally at the release `.github/workflows/ci.yml` pins; needs an installed quality that runs as the pinned release.
- `scripts/run_redis_tests.sh <pytest argument>...`: the tests against throwaway Redis containers, for example `scripts/run_redis_tests.sh tests/test_wake_basic.py`; it waits for a low load and removes its containers and an image it pulled when it ends. CI runs the suite through it. Run only the modules that prove a change, with `PYTEST_XDIST_AUTO_NUM_WORKERS=4`.
- `scripts/regenerate_build_constraints.sh`: regenerates `.github/requirements-build.txt` after a change to the setuptools floor in `[build-system]` of `pyproject.toml`.
- `gh workflow run release.yml -R overnightworks/tandem -f version=X.Y.Z`: an agent dispatches the release once the review and CI of the release pull request are green on `main`; `main` must carry X.Y.Z in `tandem.__version__`.

## Rules

- `tandem.__version__` is the one version. It stays a plain string literal and is raised alone, in the pull request before the release.
- A tag is never moved or re-created; a broken release gets the next patch tag. While no tag exists, whatever failed, dispatch the release again once the cause is gone; if the `tag` job failed after creating the tag, re-run the failed jobs, never all jobs.
- Redis and logline are the two runtime dependencies; fakeredis, pytest and the other test tools are dev-only, and `.importlinter` keeps them out of `tandem`. `pyproject.toml` declares logline as a version range by name in `[project.dependencies]` and its git tag only in the dev group (`tool.uv.sources`); the host pins the tag.
- Every log point is a literal `<noun>.<verb_past>` event on `tandem.<module>` with its fields in `extra=`; tandem never calls logline's `configure` or structlog. The event names are public (`docs/reference.md`, "What tandem logs").
- Every name tandem gives in Redis is built in `tandem.keys`; no other module writes a key or channel literal.
- Tests run every cell against a real Redis through `scripts/run_redis_tests.sh`; outages go through `tests/support/proxy.py`; waits are barriers and bounded waits, never sleeps; a stimulus that is time itself waits on the loop clock through `until`, or through `block_loop_for` in a handler that cannot await. Each test uses the `key_prefix` fixture, so tests share one server in parallel. Branch coverage stays 100 %.
- The published channel name and the `Resubscribed` ordering are a contract between pods of different releases: a change to `<prefix>:tandem:v2:wake` raises the version segment.
- A name is public when `tandem/__init__.py`'s or `tandem/testing.py`'s `__all__` lists it. A pull request that changes a public name states its **Breaking** line and the hosts' migration or "No migration".

## Owners

- An agent dispatches `release.yml` once review and CI are green on `main`.
- The Redis the fleet's apps share, its ACLs and its restarts are the platform's.

## Documents

- `README.md`: read when you change what a host needs first. `docs/reference.md`: read when you change what a host calls, configures or must do.
- `docs/ARCHITECTURE.md`: read when you change which module owns what, or a boundary.
- `docs/VISION.md`: read when you judge whether a capability belongs in tandem.
