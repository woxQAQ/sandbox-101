set shell := ["bash", "-euo", "pipefail", "-c"]

root := justfile_directory()
go_roots := "cmd internal protocol sdk types"

default: build

# Build silo, silo-egress, siloctl, and the Rust guest workspace.
build:
    mkdir -p bin
    go build -o '{{root}}/bin/silo' ./cmd/silo
    go build -o '{{root}}/bin/silo-egress' ./cmd/silo-egress
    go build -o '{{root}}/bin/siloctl' ./cmd/siloctl
    cargo build --locked --workspace

# Remove local build binaries, Rust target outputs, test/packaging artifacts, and profile files.
clean:
    rm -rf -- '{{root}}/bin' '{{root}}/build' '{{root}}/target'
    (rg --files --no-ignore -g '*.prof' -g '!third_party/**' -0 . || [ $? -eq 1 ]) | xargs -0 -r rm -f --

# Run Go and Rust unit/component tests.
test:
    #!/usr/bin/env bash
    set -euo pipefail
    failed=()
    run() {
      local name=$1; shift
      echo "==> $name"
      if ! "$@"; then failed+=("$name"); fi
    }
    run "go test" go test ./... -count=1 -timeout=2m
    run "cargo test" cargo test --locked --workspace --all-targets --no-fail-fast
    if (( ${#failed[@]} > 0 )); then
      printf 'FAILED (%d):\n' "${#failed[@]}" >&2
      printf '  - %s\n' "${failed[@]}" >&2
      exit 1
    fi

# Run Python and JS (Node.js & Bun) native SDK test suites.
test-sdks:
    #!/usr/bin/env bash
    set -euo pipefail
    failed=()
    run_in() {
      local name=$1 dir=$2; shift 2
      echo "==> $name"
      if ! (cd "$dir" && "$@"); then failed+=("$name"); fi
    }
    run_in "python sdk (pytest)" sdk/python uv run --locked pytest -v
    run_in "js sdk (node)" sdk/js node --test test/wire.test.ts test/client.test.ts
    run_in "js sdk (bun)" sdk/js bun test test/
    if (( ${#failed[@]} > 0 )); then
      printf 'FAILED (%d):\n' "${#failed[@]}" >&2
      printf '  - %s\n' "${failed[@]}" >&2
      exit 1
    fi

# Build the Rust unix fixture and run Python, Node.js, and Bun native SDK integration tests.
integration-sdks:
    cargo build --locked -p sandbox-agent --example unix_fixture
    SANDBOX_REQUIRE_SDK_TESTS=1 \
      SANDBOX_AGENT_FIXTURE='{{root}}/target/debug/examples/unix_fixture' \
      go test -tags=integration ./test/integration -run '^TestNativeSDKsThroughRustAgent$' -count=1 -timeout=2m

# Run Go tests with the race detector enabled.
test-race:
    go test -race ./... -count=1 -timeout=10m

# Run Go race tests with native EROFS and umoci tools required.
test-native:
    SANDBOX_REQUIRE_EROFS_TESTS=1 go test -race ./... -count=1 -timeout=5m

# Mount a loopback Btrfs subvolume and run COW, doctor, and SQLite store race tests (user + root).
test-btrfs:
    bash scripts/run-btrfs-storage.sh

# Run Go vet, Rust fmt check, and Clippy.
check:
    #!/usr/bin/env bash
    set -euo pipefail
    failed=()
    run() {
      local name=$1; shift
      echo "==> $name"
      if ! "$@"; then failed+=("$name"); fi
    }
    run "go vet" go vet ./...
    run "cargo fmt --check" cargo fmt --all -- --check
    run "cargo clippy" cargo clippy --locked --workspace --all-targets -- -D warnings
    if (( ${#failed[@]} > 0 )); then
      printf 'FAILED (%d):\n' "${#failed[@]}" >&2
      printf '  - %s\n' "${failed[@]}" >&2
      exit 1
    fi

# Run golangci-lint across the root module.
lint:
    golangci-lint run ./...

# Run golangci-lint with auto-fix.
lint-fix:
    golangci-lint run --fix ./...

# Format Go structs, Go source, and Rust workspace.
fmt:
    rg --files "$PWD" -g '*.go' -g '!**/internal/dbgen/**' -g '!third_party/**' -g '!target/**' -0 | xargs -0 go tool -modfile=tools/go.mod structfmt -split-fields -w
    golangci-lint fmt ./...
    cargo fmt --all

# Report Go conditions and parameter lists exceeding limits (excludes dbgen and third_party).
check-loong *args:
    go tool -modfile=tools/go.mod loong -ignore dbgen {{args}} {{go_roots}}

# Report Go functions and methods exceeding the line limit (excludes dbgen and third_party).
check-funclen *args:
    go tool -modfile=tools/go.mod funclen -ignore dbgen {{args}} {{go_roots}}

# Regenerate sqlc bindings from root sqlc.yaml.
generate-sql:
    go tool -modfile=tools/go.mod sqlc generate -f '{{root}}/sqlc.yaml'

# Verify checked-in sqlc bindings match sqlc.yaml without modifying the tree.
check-sql:
    python3 -I scripts/check-sql.py

# Build silo/siloctl + Rust unix fixture and run unprivileged cross-process integration tests.
integration: build
    cargo build --locked -p sandbox-agent --example unix_fixture
    SANDBOX_AGENT_FIXTURE='{{root}}/target/debug/examples/unix_fixture' \
      SANDBOX_SILO_BIN='{{root}}/bin/silo' \
      SANDBOX_SILOCTL_BIN='{{root}}/bin/siloctl' \
      go test -tags=integration ./test/integration -count=1 -timeout=2m

# Build static musl guest binaries and package initramfs into build/guest.
guest target="x86_64-unknown-linux-musl":
    case '{{target}}' in x86_64-unknown-linux-musl|aarch64-unknown-linux-musl) ;; *) printf 'unsupported static guest target: %s\n' '{{target}}' >&2; exit 1;; esac
    cargo build --manifest-path '{{root}}/Cargo.toml' --locked --release --target '{{target}}' -p sandbox-agent -p sandbox-init
    bash scripts/package-guest.sh '{{root}}/target/{{target}}/release'

# Package prebuilt static guest binaries into build/guest.
package-guest artifact_dir:
    bash scripts/package-guest.sh '{{artifact_dir}}'

# Build the guest boot carrier image (pinned Linux kernel + static sandbox-init/agent).
boot-image tag="silo-guest-boot:local":
    docker build -f image/boot/Dockerfile -t '{{tag}}' .

# Build the systemd guest OCI image on top of the guest boot carrier.
# Optionally pass egress_root_ca=/path/to/root.crt to pre-bake the Egress Root CA into the system trust store.
image tag="silo-guest:local" boot_image="silo-guest-boot:local" egress_root_ca="":
    if [ -n '{{egress_root_ca}}' ]; then \
      docker build -f image/Dockerfile --build-arg GUEST_BOOT='{{boot_image}}' --build-arg EGRESS_ROOT_CA_PEM="$(cat '{{egress_root_ca}}')" -t '{{tag}}' .; \
    else \
      docker build -f image/Dockerfile --build-arg GUEST_BOOT='{{boot_image}}' -t '{{tag}}' .; \
    fi

# L2 · Kernel/namespace boundary tests (no Silo daemon, no VM).

# Exercise cross-UID snapshot capture isolation in fresh namespaces.
kernel-capture-isolation:
    bash scripts/run-capture-isolation.sh

# Exercise Linux network policy and cgroup limits in delegated namespaces.
kernel-host-policy artifacts_dir=(root / "build/host-policy"):
    bash scripts/run-host-policy.sh '{{artifacts_dir}}'

# L4 · Real-KVM / Cloud Hypervisor E2E suites.

# Boot both OCI layouts in Cloud Hypervisor and verify file metadata and snapshot COW.
e2e-guest-image materials_dir rootfs_dir guest_dir=(root / "build/guest") artifacts_dir=(root / "build/guest-image"):
    GUEST_ROOTFS_DIR='{{rootfs_dir}}' bash scripts/run-guest-image.sh '{{materials_dir}}' '{{guest_dir}}' '{{artifacts_dir}}'

# Start a private Silo daemon and exercise adoption, lifecycle, warm pool, direct TCP, and proxy/secret egress.
e2e-runtime materials_dir oci_layout artifacts_dir=(root / "build/runtime"):
    bash scripts/run-runtime.sh '{{materials_dir}}' '{{oci_layout}}' '{{artifacts_dir}}'

# Exercise sandbox lifecycle against a caller-provisioned private Silo deployment (SANDBOX_E2E_*).
e2e-external:
    go test -tags=privileged ./test/e2e/runtime -run '^TestExternalMicroVMLifecycle$' -count=1 -timeout=10m
