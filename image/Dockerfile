# syntax=docker/dockerfile:1
# Build the guest boot carrier first with `just boot-image`, then build this
# systemd guest OCI image with `just image`.
ARG GUEST_BOOT=haven-guest-boot:local
ARG BASE_IMAGE=debian:bookworm-slim

FROM ${GUEST_BOOT} AS boot

FROM ${BASE_IMAGE}
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    systemd systemd-sysv ca-certificates python3 curl iproute2 procps \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd --gid 1000 sandbox \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/sh sandbox \
    && mkdir -p /boot /usr/local/libexec /etc/systemd/system/sysinit.target.wants /var/lib/dbus /workspace \
    && chown 1000:1000 /workspace \
    && rm -f /etc/machine-id /var/lib/dbus/machine-id \
    && touch /etc/machine-id \
    && ln -s /etc/machine-id /var/lib/dbus/machine-id
# Write an empty regular /etc/resolv.conf directly into the layer (RUN cannot
# replace /etc/resolv.conf while Docker bind-mounts it for DNS resolution).
COPY --chmod=0644 <<EOF /etc/resolv.conf
EOF
COPY --from=boot /boot/vmlinux /boot/vmlinux
COPY --from=boot /boot/initramfs /boot/initramfs
COPY --from=boot /usr/local/libexec/sandbox-agent /usr/local/libexec/sandbox-agent
COPY --from=boot /etc/systemd/system/sandbox-agent.service /etc/systemd/system/sandbox-agent.service
RUN ln -s ../sandbox-agent.service /etc/systemd/system/sysinit.target.wants/sandbox-agent.service
WORKDIR /workspace
# Haven boots systemd through sandbox-init; OCI CMD and ENTRYPOINT are ignored.
