# syntax=docker/dockerfile:1
# Standard Linux carrier image bundling the pinned guest kernel, static musl
# sandbox-init initramfs, static musl sandbox-agent, and its systemd unit.
# Business guest images consume this carrier via `COPY --from=boot / /`.

FROM debian:bookworm-slim AS kbuild
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    build-essential bc bison flex libelf-dev libssl-dev \
    xz-utils curl ca-certificates python3 ripgrep \
    && rm -rf /var/lib/apt/lists/*

ARG KERNEL_MIRROR=https://cdn.kernel.org/pub/linux/kernel
WORKDIR /linux
COPY image/boot/kernel-version /tmp/kernel-version
COPY image/boot/kernel-sha256 /tmp/kernel-sha256

RUN set -eu; \
    ver=$(tr -d '[:space:]' < /tmp/kernel-version); \
    rel="v${ver%%.*}.x/linux-${ver}.tar.xz"; \
    for mirror in "${KERNEL_MIRROR}" \
                  https://cdn.kernel.org/pub/linux/kernel \
                  https://mirrors.edge.kernel.org/pub/linux/kernel \
                  https://mirrors.tuna.tsinghua.edu.cn/kernel; do \
        echo "fetching ${mirror}/${rel}"; \
        if curl -fSL --connect-timeout 15 --max-time 600 "${mirror}/${rel}" -o "/tmp/linux-${ver}.tar.xz"; then \
            break; \
        fi; \
    done; \
    (cd /tmp && sha256sum -c /tmp/kernel-sha256); \
    tar -xJf "/tmp/linux-${ver}.tar.xz" --strip-components=1; \
    rm -f "/tmp/linux-${ver}.tar.xz"

COPY image/kernel.config /tmp/kernel.config

ARG TARGETARCH=amd64
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) make x86_64_defconfig kvm_guest.config ;; \
      arm64) make defconfig ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    ./scripts/kconfig/merge_config.sh -m .config /tmp/kernel.config; \
    make olddefconfig; \
    while IFS= read -r req; do \
      case "$req" in ""|\#*) continue ;; esac; \
      rg --fixed-strings --line-regexp --quiet "$req" .config \
        || { echo "required built-in kernel option lost after olddefconfig: $req" >&2; exit 1; }; \
    done < /tmp/kernel.config; \
    if [ "${TARGETARCH}" = amd64 ]; then \
      make -j"$(nproc)" bzImage && cp arch/x86/boot/bzImage /linux/boot-kernel; \
    else \
      make -j"$(nproc)" Image && cp arch/arm64/boot/Image /linux/boot-kernel; \
    fi

FROM rust:1-bookworm AS guestbuild
ARG TARGETARCH=amd64
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    musl-tools binutils cpio ripgrep \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY guest ./guest
COPY scripts/package-guest.sh ./scripts/package-guest.sh

RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) target=x86_64-unknown-linux-musl ;; \
      arm64) target=aarch64-unknown-linux-musl ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    rustup target add "$target"; \
    cargo build --locked --release --target "$target" -p sandbox-agent -p sandbox-init; \
    bash scripts/package-guest.sh "/src/target/${target}/release"

FROM scratch
COPY --from=kbuild /linux/boot-kernel /boot/vmlinux
COPY --from=guestbuild /src/build/guest/initramfs /boot/initramfs
COPY --from=guestbuild /src/build/guest/sandbox-agent /usr/local/libexec/sandbox-agent
COPY guest/systemd/sandbox-agent.service /etc/systemd/system/sandbox-agent.service
CMD ["/boot"]
