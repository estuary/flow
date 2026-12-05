# Image of sandboxes which the control plane's Docker provider runs locally
# (crates/control-plane-api/src/sandboxes/docker.rs). Build with
# `mise run local:sandbox-image`.
#
# flowctl isn't installed: local stacks bind-mount the directory of the host's
# build at /opt/estuary/bin. That build links the host's glibc, so this base
# must ship at least the same version (Ubuntu 24.04 has 2.39).
#
# The provider runs `flowctl raw sandbox-init` as the container's command, and
# it's PID 1. Commands run as the same ordinary user, without sudo, so tools
# they need are installed here.
FROM ubuntu:24.04

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash ca-certificates curl git gzip jq less procps tar sqlite3 \
    && rm -rf /var/lib/apt/lists/*

# The base image's `ubuntu` user is removed so `sandbox` takes uid 1000.
RUN userdel --remove ubuntu \
    && useradd --create-home --shell /bin/bash sandbox

# /etc/profile.d reaches every login shell, which is how commands run.
RUN echo 'case ":${PATH}:" in *:/opt/estuary/bin:*) ;; *) export PATH="/opt/estuary/bin:${PATH}" ;; esac' \
    > /etc/profile.d/estuary.sh
ENV PATH=/opt/estuary/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

# The entrypoint adds a CA mounted at /opt/estuary/ca.crt to a bundle of the
# system's CAs, which sandbox-init and its commands inherit through the
# environment. So the image holds no CA of its own, and it needs no root.
COPY --chmod=0755 <<'EOF' /usr/local/bin/sandbox-entrypoint
#!/bin/sh
set -e
if [ -f /opt/estuary/ca.crt ]; then
    bundle=/tmp/ca-certificates.crt
    cat /etc/ssl/certs/ca-certificates.crt /opt/estuary/ca.crt > "$bundle"
    export SSL_CERT_FILE="$bundle" CURL_CA_BUNDLE="$bundle" \
        REQUESTS_CA_BUNDLE="$bundle" GIT_SSL_CAINFO="$bundle" \
        NODE_EXTRA_CA_CERTS=/opt/estuary/ca.crt
fi
exec "$@"
EOF
ENTRYPOINT ["/usr/local/bin/sandbox-entrypoint"]

USER sandbox
WORKDIR /work
