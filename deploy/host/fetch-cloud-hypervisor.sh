#!/usr/bin/env bash
set -euo pipefail
# Download and verify the pinned upstream Cloud Hypervisor static release into
# INSTALL_DIR and emit the trusted cloud-hypervisor.json receipt.
: "${1:?usage: fetch-cloud-hypervisor.sh INSTALL_DIR [ARCH]}"
install_dir=$1
arch=${2:-$(uname -m)}
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
version=$(<"$script_dir/cloud-hypervisor-version")
revision=$(<"$script_dir/cloud-hypervisor-revision")

case "$arch" in
    x86_64|amd64)
        asset="cloud-hypervisor-static"
        ;;
    aarch64|arm64)
        asset="cloud-hypervisor-static-aarch64"
        ;;
    *)
        printf 'Unsupported architecture: %s\n' "$arch" >&2
        exit 1
        ;;
esac

expected_digest=$(awk -v target="$asset" '$2 == target { print $1; exit }' "$script_dir/cloud-hypervisor-sha256")
if [[ -z "$expected_digest" ]]; then
    printf 'Missing pinned sha256 entry for %s\n' "$asset" >&2
    exit 1
fi

tmp_dir=$(mktemp -d)
trap 'rm -rf -- "$tmp_dir"' EXIT

url="https://github.com/cloud-hypervisor/cloud-hypervisor/releases/download/${version}/${asset}"
curl -fsSL --proto '=https' --tlsv1.2 -o "$tmp_dir/$asset" "$url"

read -r actual_digest _ < <(sha256sum "$tmp_dir/$asset")
if [[ "$actual_digest" != "$expected_digest" ]]; then
    printf 'SHA256 mismatch for %s: got %s, expected %s\n' "$asset" "$actual_digest" "$expected_digest" >&2
    exit 1
fi

install -d -m 0755 "$install_dir"
install -m 0755 "$tmp_dir/$asset" "$install_dir/cloud-hypervisor"
# Upstream cloud-hypervisor-static releases are musl static builds with the
# default kvm + io_uring features and compiled-in seccomp; the engine also
# forces --seccomp true at execution.
printf '{"version":"%s","commit":"%s","sha256":"sha256:%s","features":"kvm,io_uring,seccomp"}\n' \
    "$version" "$revision" "$actual_digest" > "$tmp_dir/cloud-hypervisor.json"
install -m 0644 "$tmp_dir/cloud-hypervisor.json" "$install_dir/cloud-hypervisor.json"
