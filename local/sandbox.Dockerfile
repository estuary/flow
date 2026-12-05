# Image of sandboxes which the control plane's Docker provider runs locally
# (crates/control-plane-api/src/sandboxes/docker.rs). `mise run
# local:sandbox-image` builds it for a stack, as `flow-sandbox:<stack>`.
#
# Its last layer is the stack's flowctl and flow-connector-init, from the
# `flow-bin` build context, so a rebuild after a new build of them reuses every
# other layer. flowctl links the host's glibc, so this base must ship at least
# the same version (Fedora 45 has 2.44). flow-connector-init is static (musl):
# flowctl copies it into each connector container.
#
# The provider runs `flowctl raw sandbox-init` as the container's command, and
# it's PID 1. Commands run as the same ordinary user, without sudo, so tools
# they need are installed here.
FROM fedora:45

# Agents wrangle catalog and collection data, build custom connectors in
# Python, map the APIs of the systems those connectors reach, and diagnose
# connectivity to sources and destinations, which sandboxes can egress to.
# Fedora's `yq` is mikefarah's, which agents expect.
#
# Python is 3.14, which connectors run in their images (capture-python and
# others), rather than Fedora's default, so connectors are developed with the
# Python they deploy with. Upgrade them together. `python3` and `python` are
# 3.14 too. gcc and the headers build packages which lack wheels.
RUN dnf install -y --setopt=install_weak_deps=False \
        bash bind-utils ca-certificates curl diffutils file findutils gcc git \
        gzip jq less nmap-ncat nodejs npm openssl postgresql procps-ng \
        python3.14 python3.14-devel ripgrep sqlite tar unzip uv which xz yq \
        zip zstd \
    && dnf clean all \
    && ln -s /usr/bin/python3.14 /usr/local/bin/python3 \
    && ln -s /usr/bin/python3.14 /usr/local/bin/python

# Tools which Fedora lacks, as pinned releases.
ARG TARGETARCH
ARG DUCKDB_VERSION=v2.0.1
ARG BRUNO_VERSION=4.3.0
RUN curl -fsSL "https://github.com/duckdb/duckdb/releases/download/${DUCKDB_VERSION}/duckdb-cli-linux-${TARGETARCH}.tar.gz" \
        | tar -xz -C /usr/local/bin duckdb \
    && npm install --global --no-fund --no-audit "@usebruno/cli@${BRUNO_VERSION}" \
    && npm cache clean --force

# Rootless Podman runs connector containers, as flowctl's generate, discover,
# and preview do, through DOCKER_CLI. Its configuration is stock, but for the
# settings below.
ENV DOCKER_CLI=podman

# Fedora's newuidmap and newgidmap carry file capabilities rather
# than setuid root, which nested containers need: a setuid writer of a user
# namespace's ID map needs CAP_SYS_ADMIN, which containers lack, while one whose
# euid owns the namespace needs only CAP_SETUID or CAP_SETGID. The base image
# drops those capabilities, so `rpm --setcaps` restores them.
RUN dnf install -y --setopt=install_weak_deps=False podman \
    && dnf clean all \
    && rpm --setcaps shadow-utils

# These drop-ins add to the vendor's configuration of Fedora. Images and
# containers are temporary state, rather than under HOME, which is a workspace
# in /work. They're pulled again after a restart.
COPY <<EOF /etc/containers/storage.rootless.conf.d/sandbox.conf
[storage]
rootless_storage_path = "/tmp/containers/storage"
EOF

# Containers get no cgroups, because no subtree of /sys/fs/cgroup is delegated
# to the sandbox. Then the --memory and --cpus limits which flowctl passes are
# accepted but not enforced, where crun would otherwise refuse them. Fedora's
# default log driver is journald, which sandboxes don't run, so `podman logs`
# would show nothing. And Fedora's default sysctl, which lets containers' users
# open ICMP sockets, can't be written from a sandbox, so crun would fail to
# start any container.
COPY <<EOF /etc/containers/containers.conf.d/sandbox.conf
[containers]
cgroups = "disabled"
default_sysctls = []
log_driver = "k8s-file"
EOF

# /work holds durable state, which snapshots keep, and /tmp holds temporary
# state, which they don't. A command's HOME is its workspace, so caches go to
# /tmp rather than to snapshots. uv's is the exception: venvs hardlink one copy
# of each package from it, which needs it on their filesystem, and it keeps
# builds warm across restarts. Every workspace shares it, and snapshots store
# the hardlinked files once. uv uses the image's Python 3.14, rather than
# downloading one into /work.
ENV XDG_CACHE_HOME=/tmp/cache \
    npm_config_cache=/tmp/cache/npm \
    UV_PYTHON=3.14 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON_PREFERENCE=only-system \
    UV_CACHE_DIR=/work/.cache/uv

# `sandbox` takes uid 1000, and a range of subordinate IDs for Podman.
RUN useradd --create-home --shell /bin/bash sandbox

# Commands trust the CA of local stacks (`mise run local:tls-cert`), which
# signs their brokers and reactors. It comes from the `flow-local` build
# context, because a container's root filesystem is read-only.
COPY --from=flow-local ca.crt /etc/pki/ca-trust/source/anchors/flow-local.crt
RUN update-ca-trust
ENV NODE_EXTRA_CA_CERTS=/etc/pki/ca-trust/source/anchors/flow-local.crt \
    REQUESTS_CA_BUNDLE=/etc/pki/tls/certs/ca-bundle.crt

USER sandbox
WORKDIR /work

# flowctl finds flow-connector-init beside itself, rather than pulling an image
# to extract one.
COPY --from=flow-bin flowctl flow-connector-init /usr/local/bin/
