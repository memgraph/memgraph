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

    # `docker exec` starts in WORKDIR; mgagent writes files relative to it.
    # Only the MAGE images set a writable WORKDIR: the memgraph image keeps
    # /usr/lib/memgraph, so mgagent there needs `docker exec -w /home/memgraph`.
    if [[ "$IMAGE_TYPE" == "mage" ]]; then
        if ! docker exec memgraph_smoke bash -c 'test -w "$PWD"' > /dev/null 2>&1; then
            echo "Error: docker exec working directory ($(docker exec memgraph_smoke pwd 2>/dev/null)) is not writable"
            exit 1
        fi
        echo "docker exec working directory is writable"
    fi

    # mgagent runs Python scripts in a venv, which needs ensurepip.
    if ! docker exec memgraph_smoke bash -c 'd=$(mktemp -d) && python3 -m venv "$d/venv" && rm -rf "$d"' > /dev/null 2>&1; then
        echo "Error: python3 -m venv failed (is python3-venv installed?)"
        exit 1
    fi
    echo "python3 -m venv works"
}
