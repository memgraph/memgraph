# Multi-stage Dockerfile producing three targets:
#
#   prod            stripped binary, runtime deps only. Customer-facing image.
#   relwithdebinfo  prod + memgraph-debuginfo package + gdb / perf / libc-dbg
#                   + a source code copy + run_with_gdb.sh. Interactive-debug
#                   image.
#   prod-fips       FIPS 140-3 variant: the validated OpenSSL FIPS provider in
#                   approved mode, and a Memgraph built without Python.
#
# The relwithdebinfo target is layered on top of prod (FROM prod AS …) so the
# common memgraph install isn't redone — we only add the symbols and the
# debugging tooling. Build the variant you want with `docker build --target`.

# mgagent (Memgraph Agent) package, from Memgraph's download site. Bumping
# MGAGENT_VERSION is all an upgrade needs.
ARG MGAGENT_VERSION=v0.2.0
ARG MGAGENT_BASE_URL=https://download.memgraph.com/memgraph-agent/${MGAGENT_VERSION}
# Selects the per-arch stage below. Defaults to TARGETARCH, but package_docker
# passes --build-arg TARGETARCH="" (so the package mount paths resolve), so it
# sets MGAGENT_ARCH explicitly.
ARG MGAGENT_ARCH=${TARGETARCH}

# Per-arch stages because the artifacts are named x86_64/aarch64 rather than
# Docker's amd64/arm64; BuildKit only builds the one MGAGENT_ARCH selects.
FROM scratch AS mgagent-amd64
ARG MGAGENT_BASE_URL
ARG MGAGENT_VERSION
ADD ${MGAGENT_BASE_URL}/linux-x86_64/memgraph-agent-${MGAGENT_VERSION}-linux-x86_64.deb /memgraph-agent.deb

FROM scratch AS mgagent-arm64
ARG MGAGENT_BASE_URL
ARG MGAGENT_VERSION
ADD ${MGAGENT_BASE_URL}/linux-aarch64/memgraph-agent-${MGAGENT_VERSION}-linux-aarch64.deb /memgraph-agent.deb

FROM mgagent-${MGAGENT_ARCH} AS mgagent

FROM ubuntu:24.04 AS ubuntu-updated
ARG CUSTOM_MIRROR=false

RUN --mount=type=secret,id=ubuntu_sources,target=/ubuntu.sources,required=false \
  --mount=type=bind,source=./mirrors,target=/mirrors,ro \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /ubuntu.sources ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources.backup; \
    cp -v /ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh apply; \
  fi && \
  /mirrors/retry.sh -- apt-get update && \
  DEBIAN_FRONTEND=noninteractive /mirrors/retry.sh -- apt-get upgrade -y && \
  rm -rf /var/lib/apt/lists/* /var/tmp/* && \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /etc/apt/sources.list.d/ubuntu.sources.backup ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources.backup /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh restore; \
  fi

###############################################################################
# python-base: shared runtime venv for both image flavours.
###############################################################################
FROM ubuntu-updated AS python-base
ARG CUSTOM_MIRROR=false
ARG TARGETARCH
ARG CACHE_PRESENT=false
ENV DEBIAN_FRONTEND=noninteractive

USER root
COPY auth-module-requirements.txt /tmp/auth-module-requirements.txt
RUN --mount=type=secret,id=ubuntu_sources,target=/ubuntu.sources,required=false \
  --mount=type=bind,source=./mirrors,target=/mirrors,ro \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /ubuntu.sources ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources.backup; \
    cp -v /ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh apply; \
  fi && \
  /mirrors/retry.sh -- apt-get update && /mirrors/retry.sh -- apt-get install -y \
  python3 libpython3.12 python3-pip adduser curl binutils \
  --no-install-recommends && \
  rm -rf /var/lib/apt/lists/* /var/tmp/* && \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /etc/apt/sources.list.d/ubuntu.sources.backup ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources.backup /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh restore; \
  fi && \
  groupadd -g 103 memgraph && \
  useradd -u 101 -g memgraph -m -d /home/memgraph -s /bin/bash memgraph


COPY wheels /tmp/wheels

USER memgraph
RUN pip3 install --no-cache-dir --break-system-packages --find-links=/tmp/wheels --only-binary=gssapi -r /tmp/auth-module-requirements.txt && \
    pip3 install --no-cache-dir --break-system-packages --only-binary :all: \
      numpy==1.26.4 scipy==1.13.0 networkx==3.4.2 xmlsec==1.3.16

###############################################################################
# prod: shipping image. Stripped memgraph binary + runtime dependencies only.
###############################################################################
FROM ubuntu-updated AS prod
# NOTE: If you change the base distro update release/package as well.

ARG BINARY_NAME
ARG EXTENSION
ARG TARGETARCH
ARG CUSTOM_MIRROR

RUN --mount=type=secret,id=ubuntu_sources,target=/ubuntu.sources,required=false \
  --mount=type=bind,source="./${BINARY_NAME}${TARGETARCH}.${EXTENSION}",target=/${BINARY_NAME}${TARGETARCH}.${EXTENSION},ro \
  --mount=type=bind,source="./openssl",target=/openssl,ro \
  --mount=type=bind,source=./mirrors,target=/mirrors,ro \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /ubuntu.sources ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources.backup; \
    cp -v /ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh apply; \
  fi && \
  /mirrors/retry.sh -- apt-get update && \
  /mirrors/retry.sh -- apt-get install -y \
    /openssl/openssl*.deb \
    /openssl/libssl3t64*.deb \
    --no-install-recommends && \
  /mirrors/retry.sh -- apt-get install -y \
    libcurl4 libseccomp2 python3 python3-pip python3-venv libpython3.12 libatomic1 adduser ca-certificates \
    --no-install-recommends && \
  /mirrors/retry.sh -- apt install -y libxmlsec1 && \
  groupadd -g 103 memgraph && \
  useradd -u 101 -g memgraph -m -d /home/memgraph -s /bin/bash memgraph && \
  # Ubuntu Docker images exclude /usr/share/doc/* but only include copyright and changelog files
  # Add an exception for memgraph to include all files in /usr/share/doc/memgraph/
  if [ -f /etc/dpkg/dpkg.cfg.d/excludes ]; then \
    echo "" >> /etc/dpkg/dpkg.cfg.d/excludes && \
    echo "# Include all memgraph documentation files (licenses, etc.)" >> /etc/dpkg/dpkg.cfg.d/excludes && \
    echo "path-include=/usr/share/doc/memgraph/*" >> /etc/dpkg/dpkg.cfg.d/excludes; \
  fi && \
  # MG_SKIP_PYTHON_DEPS: the postinst would pip-install the query-module
  # python deps into the image layer, duplicating what the python-base
  # stage already provides (COPYed into /home/memgraph/.local below).
  MG_SKIP_PYTHON_DEPS=1 dpkg -i "${BINARY_NAME}${TARGETARCH}.deb" && \
  apt remove adduser -y && \
  apt autoremove -y && \
  rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/* && \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /etc/apt/sources.list.d/ubuntu.sources.backup ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources.backup /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh restore; \
  fi

RUN --mount=type=bind,from=mgagent,source=/memgraph-agent.deb,target=/memgraph-agent.deb,ro \
  if [ -f /etc/dpkg/dpkg.cfg.d/excludes ]; then \
    echo "path-include=/usr/share/doc/memgraph-agent/*" >> /etc/dpkg/dpkg.cfg.d/excludes; \
  fi && \
  DEBIAN_FRONTEND=noninteractive MGAGENT_ACCEPT_EULA=yes dpkg -i /memgraph-agent.deb && \
  install -d -o memgraph -g memgraph -m 0755 /home/memgraph/.mgagent

# Memgraph listens for Bolt Protocol on this port by default.
EXPOSE 7687
# Snapshots and logging volumes
VOLUME /var/log/memgraph
VOLUME /var/lib/memgraph
# Configuration volume
VOLUME /etc/memgraph

# Stable telemetry ID for containers — /etc/machine-id is regenerated on each
# container start and would over-count unique installs. Picked up at runtime
# by GetMachineId() in src/utils/system_info.cpp. This is what lets a single
# memgraph build serve both the standalone deb and the docker image.
ENV MEMGRAPH_TELEMETRY_ID=DOCKER

COPY --from=python-base --chown=memgraph:memgraph /home/memgraph/.local /home/memgraph/.local

USER memgraph
WORKDIR /usr/lib/memgraph

ENTRYPOINT ["/usr/lib/memgraph/memgraph"]
CMD []

###############################################################################
# relwithdebinfo: prod + memgraph-debuginfo + interactive debug tooling.
#
# Same memgraph binary as prod; this layer only adds:
#   * memgraph-debuginfo package — the .debug sidecars (gdb auto-finds them
#     next to the installed binaries via .gnu_debuglink).
#   * gdb + procps + perf (linux-tools-*) + libc6-dbg for live diagnosis.
#   * python3-pip / venv (some debugging scripts need them).
#   * A source-code copy so backtraces can list local frames.
#   * run_with_gdb.sh — alternative entrypoint that wraps memgraph in gdb.
###############################################################################
FROM prod AS relwithdebinfo

ARG DEBUGINFO_BINARY_NAME
ARG EXTENSION
ARG TARGETARCH
ARG SOURCE_CODE
ARG CUSTOM_MIRROR

USER root
RUN --mount=type=secret,id=ubuntu_sources,target=/ubuntu.sources,required=false \
  --mount=type=bind,source="./${DEBUGINFO_BINARY_NAME}${TARGETARCH}.${EXTENSION}",target=/${DEBUGINFO_BINARY_NAME}${TARGETARCH}.${EXTENSION},ro \
  --mount=type=bind,source=./mirrors,target=/mirrors,ro \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /ubuntu.sources ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources.backup; \
    cp -v /ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh apply; \
  fi && \
  /mirrors/retry.sh -- apt-get update && /mirrors/retry.sh -- apt-get install -y \
    python3-pip python3.12-venv \
    gdb procps linux-tools-common linux-tools-generic libc6-dbg \
    --no-install-recommends && \
  dpkg -i "/${DEBUGINFO_BINARY_NAME}${TARGETARCH}.deb" && \
  rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/* && \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /etc/apt/sources.list.d/ubuntu.sources.backup ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources.backup /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh restore; \
  fi

COPY "${SOURCE_CODE}" /home/mg/memgraph/src

# Alternative entrypoint that wraps memgraph in gdb. Default ENTRYPOINT
# (inherited from prod) still runs memgraph directly; users wanting gdb
# override with --entrypoint /usr/lib/memgraph/run_with_gdb.sh.
COPY run_with_gdb.sh /usr/lib/memgraph/run_with_gdb.sh

USER memgraph

###############################################################################
# python-fips: site-packages for the FIPS image.
#
# The main difference to `python-base` is that we install custom-built packages
# which link dynamically to OpenSSl, rather than statically.
#
###############################################################################
FROM ubuntu-updated AS python-fips
ARG CUSTOM_MIRROR=false
ARG TARGETARCH
ENV DEBIAN_FRONTEND=noninteractive

USER root
COPY auth-module-requirements.txt /tmp/auth-module-requirements.txt
RUN --mount=type=secret,id=ubuntu_sources,target=/ubuntu.sources,required=false \
  --mount=type=bind,source=./mirrors,target=/mirrors,ro \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /ubuntu.sources ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources.backup; \
    cp -v /ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh apply; \
  fi && \
  /mirrors/retry.sh -- apt-get update && /mirrors/retry.sh -- apt-get install -y \
  python3 libpython3.12 python3-pip \
  libxml2 libxslt1.1 libxmlsec1t64 libxmlsec1t64-openssl \
  --no-install-recommends && \
  rm -rf /var/lib/apt/lists/* /var/tmp/* && \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /etc/apt/sources.list.d/ubuntu.sources.backup ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources.backup /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh restore; \
  fi

COPY fips-wheels /tmp/fips-wheels

# The order of these installs matters: custom packages first
RUN pip3 install --no-cache-dir --break-system-packages --no-index --no-deps /tmp/fips-wheels/*.whl && \
    pip3 install --no-cache-dir --break-system-packages --only-binary :all: -r /tmp/auth-module-requirements.txt && \
    pip3 install --no-cache-dir --break-system-packages --only-binary :all: numpy==1.26.4 scipy==1.13.0 networkx==3.4.2

# This script runs on interpreter init - overriding _md5 when in approved mode
# so that hashlib can't fallback to it.
COPY fips-python/memgraph_fips_hashlib.py fips-python/zz-memgraph-fips.pth \
     /usr/local/lib/python3.12/dist-packages/

###############################################################################
# prod-fips: FIPS 140-3 variant.
#
# Differs from prod in three ways, all of which force a parallel stage rather
# than `FROM prod`:
#
#   1. OpenSSL. The openssl-fips-provider package Depends on an exact
#      libssl3t64 version (…+fipsN.N.N) that differs from the stock one prod
#      installs, so it cannot be layered on top.
#   2. Python. The PyPI wheels for cryptography and xmlsec embed their own
#      statically linked OpenSSL — a second, unvalidated crypto module inside
#      the image, on the SAML/JWT auth path. prod COPYs those in as a layer,
#      and a layer cannot be removed by a descendant stage, so the FIPS image
#      builds its own site-packages from python-fips instead.
#   3. The Memgraph package itself is a -DMG_FIPS=ON build. It has the embedded
#      interpreter like prod's, but omits the pieces whose crypto cannot come
#      from the validated OpenSSL - today the Kerberos auth module, because
#      Ubuntu's MIT krb5 uses its own builtin crypto rather than OpenSSL's.
###############################################################################
FROM ubuntu-updated AS prod-fips

ARG BINARY_NAME
ARG EXTENSION
ARG TARGETARCH
ARG CUSTOM_MIRROR

RUN --mount=type=secret,id=ubuntu_sources,target=/ubuntu.sources,required=false \
  --mount=type=bind,source="./${BINARY_NAME}${TARGETARCH}.${EXTENSION}",target=/${BINARY_NAME}${TARGETARCH}.${EXTENSION},ro \
  --mount=type=bind,source="./openssl",target=/openssl,ro \
  --mount=type=bind,source=./mirrors,target=/mirrors,ro \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /ubuntu.sources ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources.backup; \
    cp -v /ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh apply; \
  fi && \
  /mirrors/retry.sh -- apt-get update && \
  /mirrors/retry.sh -- apt-get install -y \
    /openssl/openssl*.deb \
    /openssl/libssl3t64*.deb \
    --no-install-recommends && \
  /mirrors/retry.sh -- apt-get install -y \
    libcurl4 libseccomp2 libatomic1 adduser ca-certificates \
    python3 libpython3.12 \
    libxml2 libxslt1.1 libxmlsec1t64 libxmlsec1t64-openssl \
    --no-install-recommends && \
  groupadd -g 103 memgraph && \
  useradd -u 101 -g memgraph -m -d /home/memgraph -s /bin/bash memgraph && \
  # Ubuntu Docker images exclude /usr/share/doc/* but only include copyright and changelog files
  # Add an exception for memgraph to include all files in /usr/share/doc/memgraph/
  if [ -f /etc/dpkg/dpkg.cfg.d/excludes ]; then \
    echo "" >> /etc/dpkg/dpkg.cfg.d/excludes && \
    echo "# Include all memgraph documentation files (licenses, etc.)" >> /etc/dpkg/dpkg.cfg.d/excludes && \
    echo "path-include=/usr/share/doc/memgraph/*" >> /etc/dpkg/dpkg.cfg.d/excludes; \
  fi && \
  MG_SKIP_PYTHON_DEPS=1 dpkg -i "${BINARY_NAME}${TARGETARCH}.deb" && \
  apt remove adduser -y && \
  apt autoremove -y && \
  rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/* && \
  if [ "$CUSTOM_MIRROR" = "true" ] && [ -f /etc/apt/sources.list.d/ubuntu.sources.backup ]; then \
    mv -v /etc/apt/sources.list.d/ubuntu.sources.backup /etc/apt/sources.list.d/ubuntu.sources; \
  else \
    /mirrors/pin_mirrors.sh restore; \
  fi

# Approved mode is opt-in per process via OPENSSL_CONF; the provider package
# installs the module but activates nothing. openssl-fips.cnf activates fips +
# base only (no default provider), sets default_properties=fips=yes, and pins
# MinProtocol to TLSv1.2. fipsmodule.cnf next to it carries the HMAC-SHA256
# integrity value over fips.so and the approved-mode settings.
ENV OPENSSL_CONF=/etc/ssl/openssl-fips.cnf

# Fail the build rather than ship an image that silently is not in approved
# mode. Everything here is cheap and catches the failure modes that would
# otherwise surface as a container that won't start (exit 14) or, worse, one
# that starts and quietly uses unvalidated crypto.
RUN set -eu; \
  modulesdir="$(openssl version -m | sed -e 's/^MODULESDIR: //' -e 's/"//g')"; \
  echo "MODULESDIR=${modulesdir}"; \
  # Proves libcrypto searches where the provider package installed fips.so
  # (/usr/lib/ossl-modules is a symlink to the multiarch dir). If these ever
  # diverge, set OPENSSL_MODULES rather than moving the module.
  test -f "${modulesdir}/fips.so" \
    || { echo "fips.so is not in libcrypto's MODULESDIR (${modulesdir})" >&2; exit 1; }; \
  openssl list -providers | grep -q "OpenSSL FIPS Provider" \
    || { echo "FIPS provider is not active under ${OPENSSL_CONF}" >&2; exit 1; }; \
  # Loaded is not the same as operational: a module that fails a power-on
  # self-test still appears in the list, with a non-active status.
  openssl list -providers | grep -A3 "^  fips" | grep -q "status: active" \
    || { echo "FIPS provider is present but not operational" >&2; exit 1; }; \
  # The DRBG is instantiated lazily and cached for the process lifetime, so a
  # default-provider DRBG here would mean every salt and nonce came from an
  # unvalidated source while everything else looked correct.
  openssl list -random-instances | grep -q "@ fips" \
    || { echo "DRBG is not being supplied by the FIPS provider" >&2; exit 1; }; \
  # Approved mode must actually remove non-approved algorithms, not merely
  # prefer approved ones.
  echo test | openssl dgst -sha256 >/dev/null \
    || { echo "SHA-256 unavailable in approved mode" >&2; exit 1; }; \
  if echo test | openssl dgst -md5 >/dev/null 2>&1; then \
    echo "MD5 is still reachable — the default provider is active" >&2; exit 1; \
  fi; \
  echo "FIPS approved mode verified."

# Memgraph listens for Bolt Protocol on this port by default.
EXPOSE 7687
# Snapshots and logging volumes
VOLUME /var/log/memgraph
VOLUME /var/lib/memgraph
# Configuration volume
VOLUME /etc/memgraph

ENV MEMGRAPH_TELEMETRY_ID=DOCKER

COPY --from=python-fips /usr/local/lib/python3.12/dist-packages /usr/local/lib/python3.12/dist-packages

USER memgraph
WORKDIR /usr/lib/memgraph

ENTRYPOINT ["/usr/lib/memgraph/memgraph"]
CMD []
