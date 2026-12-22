#!/usr/bin/env python3
"""Check that AGENTS.md still matches the repository.

Agents follow AGENTS.md literally, so a stale command or version there turns
into wrong code. This reads the facts AGENTS.md states and checks each one
against the file it comes from. Run it from the repository root:

    python3 tools/github/check_agents_md.py
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
errors = []


def read(path):
    return (ROOT / path).read_text()


def check(ok, message):
    if not ok:
        errors.append(message)


def section(text, heading):
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", text, re.S | re.M)
    if not match:
        errors.append(f"AGENTS.md has no '## {heading}' section")
        return ""
    return match.group(1)


agents = read("AGENTS.md")
build_sh = read("build.sh")
init_dev = read("init-dev")
init_test = read("init-test")
precommit = read(".pre-commit-config.yaml")
mgbuild = read("release/package/mgbuild.sh")

# Paths named in the repository overview exist.
for path in re.findall(r"^- `([^`]+)/`", section(agents, "Repository overview"), re.M):
    check((ROOT / path).is_dir(), f"Repository overview names `{path}/`, which doesn't exist")

# Scripts the commands call exist.
for script in [
    "build.sh",
    "init-dev",
    "init-test",
    "environment/os/install_deps.sh",
    "release/package/mgbuild.sh",
    "tests/e2e/run.sh",
    "tests/e2e/run_parallel.sh",
]:
    check((ROOT / script).is_file(), f"AGENTS.md runs `{script}`, which doesn't exist")

# Every build.sh flag AGENTS.md mentions is one build.sh accepts.
build = section(agents, "Build")
accepted = set(re.findall(r"^\s+(--[a-z-]+)\)", build_sh, re.M))
mentioned = set(re.findall(r"\./build\.sh[^\n]*?(--[a-z-]+)", build))
other = re.search(r"Other flags worth knowing:(.*)", build)
if other:
    mentioned |= set(re.findall(r"`(--[a-z-]+)", other.group(1)))
for flag in sorted(mentioned - accepted):
    errors.append(f"AGENTS.md mentions `./build.sh {flag}`, which build.sh doesn't accept")

# The toolchain version matches the one build.sh uses.
documented = set(re.findall(r"toolchain-v(\d+)", agents))
used = set(re.findall(r"/opt/toolchain-v(\d+)", build_sh))
check(documented == used, f"AGENTS.md names toolchain v{sorted(documented)}, build.sh uses v{sorted(used)}")

# The dependency groups passed to install_deps.sh exist.
for group in set(re.findall(r"install_deps\.sh install (\w+)", agents)):
    found = any(re.search(rf"^{group}=", p.read_text(), re.M) for p in (ROOT / "environment/os").glob("*.sh"))
    check(found, f"AGENTS.md installs `{group}`, which no environment/os/*.sh defines")

# Formatter versions match .pre-commit-config.yaml, which is what pre-commit runs.
for tool, repo in [("black", "psf/black"), ("isort", "pycqa/isort")]:
    rev = re.search(rf"{repo}\n\s+rev: v?([\d.]+)", precommit)
    python_line = re.search(r"^- \*\*Python\*\* — pre-commit runs (.*)$", agents, re.M)
    stated = re.search(rf"`{tool}` ([\d.*]+)", python_line.group(1)) if python_line else None
    if rev and stated:
        check(
            stated.group(1) == rev.group(1),
            f"AGENTS.md says pre-commit runs {tool} {stated.group(1)}, .pre-commit-config.yaml pins {rev.group(1)}",
        )
    else:
        errors.append(f"Can't find the {tool} version in AGENTS.md or .pre-commit-config.yaml")

# The versions init-dev installs match what AGENTS.md says it installs.
for tool, version in re.findall(r"`init-dev` also installs `(\w+)` ([\d.*]+)", agents):
    check(f"{tool}=={version}" in init_dev, f"AGENTS.md says init-dev installs {tool} {version}; init-dev doesn't")

# Directories said to be excluded from formatting are excluded, and clang-tidy is still disabled.
for name in re.findall(r"`(\w+)/`", re.search(r"^- (`grappolo/`.*)$", agents, re.M).group(1)):
    check(
        name in precommit,
        f"AGENTS.md says `{name}/` is excluded from formatting; .pre-commit-config.yaml doesn't mention it",
    )
check(
    not re.search(r"^\s+- id: clang-tidy", precommit, re.M),
    "AGENTS.md says the clang-tidy hook is disabled, but .pre-commit-config.yaml enables it",
)

# The Neo4j version init-test installs.
for version in re.findall(r"Neo4j ([\d.]+)", agents):
    check(
        f"neo4j-community-{version}" in init_test,
        f"AGENTS.md says init-test installs Neo4j {version}; init-test doesn't",
    )

# Every suite listed is one mgbuild.sh test-memgraph accepts.
body = re.search(r"^test_memgraph\(\) \{\n(.*?)^\}", mgbuild, re.S | re.M)
suites = set(re.findall(r"^    ([a-z0-9_-]+)\)", body.group(1), re.M)) if body else set()
listed = re.search(r"^Suites: (.*)$", agents, re.M)
for suite in re.findall(r"`([^`]+)`", listed.group(1)) if listed else []:
    check(suite in suites, f"AGENTS.md lists the suite `{suite}`, which mgbuild.sh test-memgraph doesn't accept")

# Environment variables named for e2e are the ones CI sets.
for var in ["KAFKA_BOOTSTRAP_SERVERS", "PULSAR_SERVICE_URL", "PULSAR_ADMIN_URL", "DISABLE_NODE"]:
    if var in agents:
        check(var in mgbuild, f"AGENTS.md names `{var}`, which mgbuild.sh doesn't set")

# Skills listed exist.
for skill in re.findall(r"^- `([a-z0-9-]+)` —", section(agents, "Skills in this repo"), re.M):
    check(
        (ROOT / "skills" / skill / "SKILL.md").is_file(),
        f"AGENTS.md lists the skill `{skill}`, which skills/ doesn't have",
    )

if errors:
    print("AGENTS.md is out of date:\n" + "\n".join(f"- {e}" for e in errors))
    sys.exit(1)
print("AGENTS.md matches the repository.")
