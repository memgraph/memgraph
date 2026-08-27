#!/bin/bash
set -euo pipefail

# runs Python, Rust and C++ tests for MAGE inside build container
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$(dirname "$SCRIPT_DIR")")"
source "$REPO_ROOT/environment/util.sh"

# Color codes
RED_BOLD='\033[1;31m'
GREEN_BOLD='\033[1;32m'
RESET='\033[0m'

CONTAINER_NAME=mgbuild
# The toolchain to activate inside the container. MG_TOOLCHAIN_ROOT overrides
# it, for a container where the toolchain is not where it usually is.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" &> /dev/null && pwd)"
source "$SCRIPT_DIR/../../environment/toolchain/default_toolchain.sh"
TOOLCHAIN_ROOT="${MG_TOOLCHAIN_ROOT:-/opt/toolchain-$MG_TOOLCHAIN_DEFAULT}"
CI=false
CACHE_PRESENT=false
CUDA=false
ARCH=amd
RUST_VERSION="$MG_RUST_VERSION"
while [[ $# -gt 0 ]]; do
  case $1 in
    --container-name)
      CONTAINER_NAME=$2
      shift 2
    ;;
    --ci)
      CI=true
      shift
      ;;
    --cache-present)
      CACHE_PRESENT=$2
      shift 2
      ;;
    --cuda)
      CUDA=$2
      shift 2
      ;;
    --arch)
      ARCH="$2"
      shift 2
      ;;
    *)
      echo "Unknown option: $1"
      exit 1
    ;;
  esac
done

exit_handler() {
  local exit_code=${1:-$?}
  if [[ $exit_code -ne 0 ]]; then
    echo -e "${RED_BOLD}Failed to run tests${RESET}"
  fi
  exit $exit_code
}

trap exit_handler ERR EXIT

echo -e "${GREEN_BOLD}Running tests in container: $CONTAINER_NAME${RESET}"

echo -e "${GREEN_BOLD}Installing Rust${RESET}"
docker exec -i -u mg $CONTAINER_NAME bash -c "source \$HOME/memgraph/environment/util.sh && retry_install install_rust $RUST_VERSION"

echo -e "${GREEN_BOLD}Running Rust tests${RESET}"
docker exec -i -u mg $CONTAINER_NAME bash -c "source $TOOLCHAIN_ROOT/activate && source \$HOME/.cargo/env && cd \$HOME/memgraph/src/mage/rust/rsmgp-sys && cargo fmt -- --check && RUST_BACKTRACE=1 cargo test"


echo -e "${GREEN_BOLD}Running C++ tests${RESET}"
# MAGE unit tests are registered in the root build tree with the mage__
# prefix (the standalone src/mage/cpp/build no longer exists).
docker exec -i -u mg $CONTAINER_NAME bash -c "cd \$HOME/memgraph/build && ctest -R mage__ --output-on-failure -j\$(nproc)"


echo -e "${GREEN_BOLD}Running Python tests${RESET}"
if [[ "$CUDA" == true ]]; then
  requirements_file="requirements-gpu.txt"
else
  requirements_file="requirements.txt"
fi
docker cp src/mage/python/$requirements_file $CONTAINER_NAME:/tmp/$requirements_file
docker cp src/auth/reference_modules/requirements.txt $CONTAINER_NAME:/tmp/auth_module-requirements.txt
docker exec -i -u mg $CONTAINER_NAME bash -c "export PIP_DEFAULT_TIMEOUT=120 PIP_RETRIES=8 && cd \$HOME/memgraph/release/package/mage/ && \
  ./install_python_requirements.sh --ci --cache-present $CACHE_PRESENT --cuda $CUDA --arch $ARCH && \
  pip install -r \$HOME/memgraph/src/mage/python/tests/requirements.txt --break-system-packages"
docker exec -i -u mg $CONTAINER_NAME bash -c "cd \$HOME/memgraph/src/mage/python/ && python3 -m pytest ."
