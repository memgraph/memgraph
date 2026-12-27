# AGENTS.md

Guidance for coding agents working in the Memgraph repository. The `AGENTS.md` CI workflow (`tools/github/check_agents_md.py`) checks its commands, flags, versions and paths against the repository: when you change one of those, update this file in the same PR.

## Repository overview

Memgraph is an in-memory graph database written in C++.

- `src/` — the database itself
- `query_modules/` — built-in query modules
- `tests/` — all test suites (see Tests below)
- `libs/` — vendored third-party dependencies, populated by setup scripts. **Do not edit.**
- `mgcxx/` — third-party text/vector search. **Do not edit.**
- `environment/` — OS dependency setup
- `release/` — packaging and the containerised builder
- `ADRs/` — architecture decision records: one significant, hard-to-reverse decision each (see `ADRs/README.md`)
- `specs/` — product-level feature specifications: what a feature does, the behavior users can rely on, and its limitations (see `specs/README.md`)
- `skills/` — agent skills that ship with the repo

## Build

**Do not run `cmake` directly.** Dependencies are resolved by Conan 2 and the CMake presets are generated. A plain `mkdir build && cmake .. && make` will not work.

Full guide: [Build Memgraph from source](https://memgraph.com/docs/database/getting-started/install-memgraph/build-from-source). Short version:

First time on a new machine — system packages, the toolchain, and Rust:

```
sudo ./environment/os/install_deps.sh install TOOLCHAIN_RUN_DEPS
sudo ./environment/os/install_deps.sh install MEMGRAPH_BUILD_DEPS
wget https://s3-eu-west-1.amazonaws.com/deps.memgraph.io/toolchain-v8/toolchain-v8-binaries-x86_64.tar.gz
sudo tar xzvfm toolchain-v8-binaries-x86_64.tar.gz -C /opt   # aarch64 archive on ARM
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
```

Memgraph compiles with **its own toolchain (v8)**, not the system compiler. It must be at `/opt/toolchain-v8`, or `MG_TOOLCHAIN_ROOT` must point at it. Python 3.10+ is required; set `MG_PYTHON` if the default `python3` is older.

First time in a fresh clone:

```
./init-dev      # git hooks + pre-commit (installs black 26.5.0, isort 5.12.*)
./init-test     # test environment: Neo4j 5.6.0 into libs/, Python venv from tests/requirements
```

Then:

```
./build.sh                       # Release (default)
./build.sh --build-type Debug    # also: RelWithDebInfo
./build.sh --dev                 # incremental, skips dependency checks — use while iterating
./build.sh --target <target>     # build one target
```

`build.sh` runs three stages: `conan install . --build=missing`, then `cmake --preset conan-release|conan-debug|conan-relwithdebinfo`, then `cmake --build build --preset <preset>`.

Other flags worth knowing: `--mage off|on|only`, `--no-python`, `--reserve-cores N`, `--compile-jobs N`, `--link-jobs N`, `--skip-os-deps`.

## Tests

Locally, after a build:

```
./build/memgraph --version     # check the build works at all
ctest -R unit -j$(nproc)       # unit tests
```

CI runs every suite through the containerised builder instead:

```
./release/package/mgbuild.sh --toolchain $TOOLCHAIN --os $OS --arch $ARCH \
  test-memgraph <suite>
```

Suites: `unit`, `gql-behave`, `query_modules_unit`, `query_modules_e2e`, `e2e-parallel`, `stress-plain`, `stress-ssl`, `durability`, `durability-large`.

To run e2e tests locally, after a build and `./init-test`:

```
source /opt/toolchain-v8/activate
source tests/ve3/bin/activate
cd tests/e2e
./run.sh                          # every workload
./run.sh "<workload name>"        # one workload; names are in each folder's workloads.yaml
./run_parallel.sh 8               # in 8 processes, as CI's e2e-parallel suite
```

- The tests run from `build/tests/e2e`, so rebuild after changing anything under `tests/e2e`, even a Python file.
- GraphQL workloads need Node; set `DISABLE_NODE=true` to skip them. Stream workloads need Kafka and Pulsar; CI sets `KAFKA_BOOTSTRAP_SERVERS`, `PULSAR_SERVICE_URL` and `PULSAR_ADMIN_URL`.

Rules:

- If you fix a bug or add code that should be tested, add a test.
- Suites covering Enterprise-gated behaviour need `MEMGRAPH_ENTERPRISE_LICENSE` and `MEMGRAPH_ORGANIZATION_NAME` in the environment. Without them Memgraph falls back to community mode and those paths are silently not exercised — the run passes without testing what you changed.

## Style and formatting

Formatting is enforced by pre-commit. Run it instead of reformatting by hand:

```
pre-commit run --all-files
```

- **C++** — `clang-format`, Google C++ Style Guide. Config is `.clang-format` at the root.
- **Python** — pre-commit runs `black` 23.1.0 and `isort` 5.12.0, pinned in `.pre-commit-config.yaml`. `init-dev` also installs `black` 26.5.0, which formats differently, so format through pre-commit, not by calling `black` directly.
- A `.clang-tidy` config exists but its pre-commit hook is disabled. Do not assume clang-tidy runs on your change.
- `grappolo/`, `conan_recipes/` and `approval_tests/` are excluded from the formatting hooks. Leave their formatting alone.

## Conventions

- Pull requests target `master`.
- Read the relevant record in `ADRs/` and spec in `specs/` before changing an area they cover.
- If a change makes a significant, hard-to-reverse architectural decision, propose an ADR as `ADRs/README.md` describes; the most senior engineer on the project decides whether one is needed. Never edit an existing ADR's content: amend it or supersede it with a new one.
- If a change alters behavior a spec describes, amend the spec and note what changed and why.
- Claim an issue by commenting on it before starting, so work is not duplicated.

## Commit messages

Conventional Commits. `CONTRIBUTING.md` does not say so, but `master` is consistent:

```
<type>(<scope>): <summary>
```

- **type** — one of `fix`, `feat`, `refactor`, `test`, `perf`, `build`, `docs`, `chore`.
- **scope** — optional but usual: the area touched, lowercase. Common ones are `query`, `storage`, `ci`, `utils`, `cmake`, `rpc`, `metrics`, `communication`. Omit it for repo-wide changes.
- **summary** — lowercase, no trailing full stop.
- The `(#1234)` suffix is appended automatically when the PR is squash-merged. **Do not type it yourself.**

Example: `fix(storage): add unique-constraint entries only for what a commit wrote`

## Skills in this repo

`skills/` holds portable agent skills for working on this codebase, following the Agent Skills Standard. They are for agents **working on Memgraph**, not for agents using it.

- `memgraph-storage-reviewer` — expert reviewer for the storage layer: MVCC, WAL, DDL, indices.

**If you are changing storage code, load it before reviewing your own work.** `skills/README.md` has the per-tool setup — for Claude Code, symlink into `.claude/skills/` and invoke `/memgraph-storage-reviewer`; there are equivalents for Cursor, Copilot, Windsurf and Aider.

## Do not

- Do not run plain `cmake`/`make`, or hand-edit the generated presets in `build/`.
- Do not edit `libs/` or `mgcxx/` — third-party, managed by the setup scripts.
- Do not commit before `./init-dev` has installed the hooks; a commit that skips pre-commit will fail CI on formatting alone.
