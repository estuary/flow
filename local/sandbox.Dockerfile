# Image of sandboxes, which Cloud Run instances run in production
# (crates/control-plane-api/src/sandboxes/cloud_run.rs), and local stacks run
# as Docker containers (sandboxes/docker.rs). It has two targets:
#
# - `release` is the image which production runs. `mise run
#   build:sandbox-image` builds and pushes it.
# - `local` adds the CA of local stacks. `mise run local:sandbox-image` builds
#   it for a stack, as `flow-sandbox:<stack>`.
#
# Both end with flowctl and flow-connector-init, from the `flow-bin` build
# context, so a rebuild after a new build of them reuses every other layer.
# flowctl links glibc, so this base must ship at least the version of its build
# host (Fedora 45 has 2.44). flow-connector-init is static (musl): flowctl
# copies it into each connector container.
#
# Its entrypoint is `sandbox-entry`, and a provider passes `flowctl raw
# sandbox-init ...` as its arguments. Commands run as the same ordinary user,
# without sudo, so tools they need are installed here.
FROM fedora:45 AS release

# Agents wrangle catalog and collection data, build custom connectors in
# Python, map the APIs of the systems those connectors reach, and diagnose
# connectivity to sources and destinations, which sandboxes can egress to.
# Fedora's `yq` is mikefarah's, which agents expect. util-linux provides
# `unshare` and `setpriv` to sandbox-entry (util-linux-core lacks `setpriv`).
#
# Python is 3.14, which connectors run in their images (capture-python and
# others), rather than Fedora's default, so connectors are developed with the
# Python they deploy with. Upgrade them together. `python3` and `python` are
# 3.14 too. gcc and the headers build packages which lack wheels.
RUN dnf install -y --setopt=install_weak_deps=False \
        bash bind-utils ca-certificates curl diffutils file findutils gcc git \
        gzip jq less nmap-ncat nodejs npm openssl postgresql procps-ng \
        python3.14 python3.14-devel ripgrep sqlite tar unzip util-linux uv \
        which xz yq zip zstd \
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
# and preview do, through DOCKER_CLI.
#
# Sandboxes can't set up Podman's usual user namespace. Commands run with
# NoNewPrivs, under which newuidmap's file capabilities don't apply, and
# there's no /dev/net/tun for pasta. So sandbox-entry starts sandbox-init in a
# user namespace which maps only the sandbox's user, and Podman runs within it.
# `sandbox` has no subordinate IDs, so Podman maps only that user too, and
# there's no newuidmap to call. Containers use the host's network, and
# flowctl gives each connector its own loopback port
# (FLOWCTL_CONNECTOR_NETWORK).
RUN dnf install -y --setopt=install_weak_deps=False podman \
    && dnf clean all

# These drop-ins add to the vendor's configuration of Fedora. Images and
# containers are temporary state, rather than under HOME, which is a workspace
# in /work. They're pulled again after a restart. /tmp is a tmpfs, which
# Podman's overlay storage needs: it can't stack on the root overlayfs. With a
# single ID mapping, an image's files owned by other IDs can't be chowned, and
# keep the sandbox's user.
COPY <<EOF /etc/containers/storage.rootless.conf.d/sandbox.conf
[storage]
rootless_storage_path = "/tmp/containers/storage"

[storage.options]
ignore_chown_errors = "true"
EOF

# Containers get no cgroups, because no subtree of /sys/fs/cgroup is delegated
# to the sandbox. Then the --memory and --cpus limits which flowctl passes are
# accepted but not enforced, where crun would otherwise refuse them. Fedora's
# default log driver is journald, which sandboxes don't run, so `podman logs`
# would show nothing. Fedora's default sysctl, which lets containers' users
# open ICMP sockets, can't be written from a sandbox, so crun would fail to
# start any container. And containers share the sandbox's network namespace.
COPY <<EOF /etc/containers/containers.conf.d/sandbox.conf
[containers]
cgroups = "disabled"
default_sysctls = []
log_driver = "k8s-file"
netns = "host"
EOF

COPY --chmod=0755 <<'EOF' /usr/local/bin/sandbox-entry
#!/bin/bash
# Runs its arguments, sandbox-init, in a user and mount namespace of the
# sandbox, so that every command it starts inherits the namespace.
set -euo pipefail

if [ -z "${SANDBOX_ENTRY_NS:-}" ]; then
  SANDBOX_ENTRY_NS=1 exec unshare --user --mount --map-current-user --keep-caps -- "$0" "$@"
fi
unset SANDBOX_ENTRY_NS

# Podman refuses cgroup v1, which a hybrid layout presents at /sys/fs/cgroup.
if [ -d /sys/fs/cgroup/unified ]; then
  mount --bind /sys/fs/cgroup/unified /sys/fs/cgroup
fi

# Commands get no capabilities in the namespace.
exec setpriv --inh-caps=-all --ambient-caps=-all -- "$@"
EOF

COPY --chmod=0755 <<'EOF' /usr/local/bin/podman-sandbox
#!/bin/bash
# DOCKER_CLI of sandboxes, which run Podman with a single UID mapping
# (sandbox-entry).
set -euo pipefail

# Podman's pause process (catatonit) holds its user namespace. A command can
# kill it, as with `kill -9 -1`, and Podman then refuses to run until its run
# directory is gone. Podman treats a missing run directory as a reboot, and
# keeps pulled images. A zombie is dead too: sandbox-init reaps it within a
# second. Under the lock, a new pause process starts before any other call
# checks, so no call removes the state of another.
{
  flock 9
  if ! ps -C catatonit -o stat= | grep -qv '^Z'; then
    rm -rf "${XDG_RUNTIME_DIR:-/tmp/storage-run-$(id -u)}"
    podman unshare true
  fi
} 9>/tmp/podman-sandbox.lock

# Containers have only uid 0, so they run as it. Connectors which set a
# non-root user do so only to shed privilege.
if [ "${1:-}" = run ]; then
  shift
  exec podman run --user=0:0 "$@"
fi
exec podman "$@"
EOF

ENV DOCKER_CLI=/usr/local/bin/podman-sandbox \
    FLOWCTL_CONNECTOR_NETWORK=host

# /work holds durable state, which snapshots keep, and /tmp holds temporary
# state, which they don't. /var/tmp is /tmp, so every temporary write falls
# under /tmp's size limit. A command's HOME is its workspace, so caches go to
# /tmp rather than to snapshots. uv's is the exception: venvs hardlink one copy
# of each package from it, which needs it on their filesystem, and it keeps
# builds warm across restarts. Every workspace shares it, and snapshots store
# the hardlinked files once. uv uses the image's Python 3.14, rather than
# downloading one into /work.
RUN rm -rf /var/tmp && ln -s /tmp /var/tmp
ENV XDG_CACHE_HOME=/tmp/cache \
    npm_config_cache=/tmp/cache/npm \
    UV_PYTHON=3.14 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON_PREFERENCE=only-system \
    UV_CACHE_DIR=/work/.cache/uv \
    REQUESTS_CA_BUNDLE=/etc/pki/tls/certs/ca-bundle.crt

# `sandbox` takes uid 1000, without subordinate IDs.
RUN useradd --create-home --shell /bin/bash \
        -K SUB_UID_COUNT=0 -K SUB_GID_COUNT=0 sandbox

USER sandbox
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/sandbox-entry"]

# flowctl finds flow-connector-init beside itself, rather than pulling an image
# to extract one.
COPY --from=flow-bin flowctl flow-connector-init /usr/local/bin/


FROM release AS local

# Commands trust the CA of local stacks (`mise run local:tls-cert`), which
# signs their brokers and reactors. It comes from the `flow-local` build
# context.
USER root
COPY --from=flow-local ca.crt /etc/pki/ca-trust/source/anchors/flow-local.crt
RUN update-ca-trust
ENV NODE_EXTRA_CA_CERTS=/etc/pki/ca-trust/source/anchors/flow-local.crt
USER sandbox
