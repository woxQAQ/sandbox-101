set shell := ["bash", "-euo", "pipefail", "-c"]

root := justfile_directory()
go_roots := "../cmd ../internal ../protocol ../sdk ../test ../types ."

default: build

# Build haven, havenctl, and the Rust guest workspace.
build:
    mkdir -p bin
    go build -o '{{root}}/bin/haven' ./cmd/haven
    go build -o '{{root}}/bin/havenctl' ./cmd/havenctl
    cargo build --locked --workspace

# Remove local build binaries, Rust target outputs, test/packaging artifacts, and profile files.
clean:
    rm -rf -- '{{root}}/bin' '{{root}}/build' '{{root}}/target'
    (rg --files --no-ignore -g '*.prof' -g '!references/**' -g '!third_party/**' -0 . || [ $? -eq 1 ]) | xargs -0 -r rm -f --

# Run Go, tools, and Rust unit/component tests.
test:
    go test ./... -count=1 -timeout=2m
    go -C tools test ./... -count=1 -timeout=2m
    cargo test --locked --workspace --all-targets

# Run Go and tools tests with the race detector enabled.
test-race:
    go test -race ./... -count=1 -timeout=10m
    go -C tools test -race ./... -count=1 -timeout=10m

# Run Go race tests with native EROFS and umoci tools required.
test-native:
    SANDBOX_REQUIRE_EROFS_TESTS=1 go test -race ./... -count=1 -timeout=5m

# Run Go vet, Rust fmt check, and Clippy.
check:
    go vet ./...
    go -C tools vet ./...
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets -- -D warnings

# Run golangci-lint across root and tools modules.
lint:
    golangci-lint run ./...
    (cd tools && golangci-lint run ./...)

# Run golangci-lint with auto-fix.
lint-fix:
    golangci-lint run --fix ./...
    (cd tools && golangci-lint run --fix ./...)

# Format Go structs, Go source, and Rust workspace.
fmt:
    rg --files "$PWD" -g '*.go' -g '!**/internal/dbgen/**' -g '!references/**' -g '!third_party/**' -g '!target/**' -0 | xargs -0 go -C tools tool structfmt -split-fields -w
    golangci-lint fmt ./...
    (cd tools && golangci-lint fmt ./...)
    cargo fmt --all

# Report Go functions exceeding the parameter limit (excludes dbgen, references, third_party).
check-funcparams *args:
    go -C tools tool long-funcparam-detectorgo -ignore dbgen {{args}} {{go_roots}}

# Report Go conditions exceeding the logical term limit (default 4).
check-longconds *args:
    go -C tools tool longcond {{args}} {{go_roots}}

# Regenerate sqlc bindings from root sqlc.yaml.
generate-sql:
    go -C tools tool sqlc generate -f '{{root}}/sqlc.yaml'

# Verify checked-in sqlc bindings match sqlc.yaml without modifying the tree.
check-sql:
    python3 -I scripts/check-sql.py

# Build haven/havenctl + Rust unix fixture and run unprivileged cross-process integration tests.
integration: build
    cargo build --locked -p sandbox-agent --example unix_fixture
    SANDBOX_AGENT_FIXTURE='{{root}}/target/debug/examples/unix_fixture' \
      SANDBOX_HAVEN_BIN='{{root}}/bin/haven' \
      SANDBOX_HAVENCTL_BIN='{{root}}/bin/havenctl' \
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
boot-image tag="haven-guest-boot:local":
    docker build -f image/boot/Dockerfile -t '{{tag}}' .

# Build the systemd guest OCI image on top of the guest boot carrier.
image tag="haven-guest:local" boot_image="haven-guest-boot:local":
    docker build -f image/Dockerfile --build-arg GUEST_BOOT='{{boot_image}}' -t '{{tag}}' .

# L2 · Kernel/namespace boundary tests (no Haven daemon, no VM).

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

# Start a private Haven daemon and exercise adoption, lifecycle, warm pool, direct TCP, and proxy/secret egress.
e2e-runtime materials_dir oci_layout artifacts_dir=(root / "build/runtime"):
    bash scripts/run-runtime.sh '{{materials_dir}}' '{{oci_layout}}' '{{artifacts_dir}}'

# Exercise sandbox lifecycle against a caller-provisioned private Haven deployment (SANDBOX_E2E_*).
e2e-external:
    go test -tags=privileged ./test/e2e/runtime -run '^TestExternalMicroVMLifecycle$' -count=1 -timeout=10m
