#!/bin/bash
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
source "$SCRIPT_DIR/utils.bash"

check_container_mgagent() {
    # Check that the memgraph-agent package left both its binary and its EULA
    # in the image. The EULA lives under /usr/share/doc, which Ubuntu images
    # exclude by default, so it only survives through the path-include the
    # Dockerfiles add for it.
    echo "Checking mgagent..."

    if ! docker exec memgraph_smoke bash -c "test -x /usr/bin/mgagent" > /dev/null 2>&1; then
        echo "Error: mgagent binary not found (or not executable) at /usr/bin/mgagent"
        exit 1
    fi
    echo "mgagent binary found"

    if ! docker exec memgraph_smoke bash -c "test -s /usr/share/doc/memgraph-agent/EULA.txt" > /dev/null 2>&1; then
        echo "Error: mgagent EULA not found (or empty) at /usr/share/doc/memgraph-agent/EULA.txt"
        exit 1
    fi
    echo "mgagent EULA found"

    # A volume mounted on the settings dir takes the image dir's ownership, so
    # it must exist and be writable by memgraph for mgagent to open its db.
    if ! docker exec memgraph_smoke bash -c "test -d ~/.mgagent && test -w ~/.mgagent" > /dev/null 2>&1; then
        echo "Error: /home/memgraph/.mgagent missing or not writable by $(docker exec memgraph_smoke whoami 2>/dev/null)"
        exit 1
    fi
    echo "mgagent settings directory is writable"

    # `docker exec` starts in WORKDIR; mgagent writes files relative to it, and
    # the docs tell users it is /home/memgraph.
    local workdir
    workdir=$(docker exec memgraph_smoke pwd 2>/dev/null)
    if [[ "$workdir" != "/home/memgraph" ]]; then
        echo "Error: docker exec working directory is '$workdir', expected /home/memgraph"
        exit 1
    fi
    if ! docker exec memgraph_smoke bash -c 'test -w "$PWD"' > /dev/null 2>&1; then
        echo "Error: docker exec working directory ($workdir) is not writable"
        exit 1
    fi
    echo "docker exec working directory is /home/memgraph and writable"

    # mgagent runs Python scripts in a venv, which needs ensurepip.
    if ! docker exec memgraph_smoke bash -c 'd=$(mktemp -d) && python3 -m venv "$d/venv" && rm -rf "$d"' > /dev/null 2>&1; then
        echo "Error: python3 -m venv failed (is python3-venv installed?)"
        exit 1
    fi
    echo "python3 -m venv works"

    # The container runs without a TTY, so stdout is block-buffered: the
    # startup message only reaches `docker logs` if memgraph flushes it. It is
    # printed before the Bolt server starts, and the caller has already waited
    # for Bolt, so it must be there by now.
    if ! docker logs memgraph_smoke 2>&1 | grep -qF "is installed in this image. Try it with: docker exec -it <container> mgagent"; then
        echo "Error: mgagent startup message not found in docker logs (not flushed?)"
        exit 1
    fi
    echo "mgagent startup message found in docker logs"
}
