set shell := ["bash", "-euo", "pipefail", "-c"]

root := justfile_directory()
packages := "./..."
GUEST_TARGET := env_var_or_default("GUEST_TARGET", "x86_64-unknown-linux-musl")
GUEST_ARTIFACT_DIR := env_var_or_default("GUEST_ARTIFACT_DIR", "")
IMAGE_TAG := env_var_or_default("IMAGE_TAG", "sandbox-guest:local")
VM_MATERIALS_DIR := env_var_or_default("VM_MATERIALS_DIR", "")
GUEST_DIR := env_var_or_default("GUEST_DIR", root / "build/guest")
GUEST_IMAGE_ARTIFACTS_DIR := env_var_or_default("GUEST_IMAGE_ARTIFACTS_DIR", root / "build/guest-image")
GUEST_ROOTFS_DIR := env_var_or_default("GUEST_ROOTFS_DIR", "")
HOST_POLICY_ARTIFACTS_DIR := env_var_or_default("HOST_POLICY_ARTIFACTS_DIR", root / "build/host-policy")
RUNTIME_OCI_LAYOUT := env_var_or_default("RUNTIME_OCI_LAYOUT", "")
RUNTIME_ARTIFACTS_DIR := env_var_or_default("RUNTIME_ARTIFACTS_DIR", root / "build/runtime")

all: build

build:
    mkdir -p bin
    go build -o '{{root}}/bin/haven' ./cmd/haven
    go build -o '{{root}}/bin/havenctl' ./cmd/havenctl
    cargo build --locked --workspace

test:
    go test {{packages}} -p=1 -count=1 -timeout=120s
    go -C tools test ./... -p=1 -count=1 -timeout=120s
    cargo test --locked --workspace --all-targets

test-native:
    @SANDBOX_REQUIRE_EROFS_TESTS=1 go test -json -race {{packages}} -p=1 -count=1 -timeout=300s

test-race:
    go test -race {{packages}} -p=1 -count=1 -timeout=10m
    go -C tools test -race ./... -p=1 -count=1 -timeout=10m

check:
    go vet {{packages}}
    go -C tools vet ./...
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets -- -D warnings

lint:
    golangci-lint run {{packages}}
    (cd tools && golangci-lint run ./...)

# Report Go functions with too many parameters; extra arguments are detector flags.
check-funcparams *args:
    go -C tools tool long-funcparam-detectorgo -ignore dbgen {{args}} ..

# Report Go conditions exceeding the logical term limit (default 4).
check-longconds *args:
    go -C tools tool longcond {{args}} ..

lint-fix:
    golangci-lint run --fix {{packages}}
    (cd tools && golangci-lint run --fix ./...)

fmt:
    rg --files "$PWD" -g '*.go' -g '!**/internal/dbgen/**' -g '!references/**' -g '!third_party/**' -g '!target/**' -0 | xargs -0 go -C tools tool structfmt -split-fields -w
    golangci-lint fmt {{packages}}
    (cd tools && golangci-lint fmt ./...)
    cargo fmt --all

generate-sql:
    go -C tools tool sqlc generate -f '{{root}}/sqlc.yaml'

check-sql:
    python3 -I scripts/check-sql.py

guest:
    if [ -n '{{GUEST_ARTIFACT_DIR}}' ]; then bash scripts/package-guest.sh '{{GUEST_ARTIFACT_DIR}}'; else bash scripts/build-guest.sh '{{GUEST_TARGET}}'; fi

# Supply a kernel with the built-in drivers in image/kernel.config, and its .config.
image: guest
    bash scripts/check-kernel.sh build/kernel.config
    docker build -f image/Dockerfile -t '{{IMAGE_TAG}}' .

integration:
    cargo build --locked -p sandbox-agent --example unix_fixture
    SANDBOX_AGENT_FIXTURE='{{root}}/target/debug/examples/unix_fixture' go test -tags=integration ./integration -count=1 -timeout=90s

smoke: build
    python3 -I scripts/smoke.py '{{root}}'

# Exercise a sandbox lifecycle against a configured private Haven deployment.
privileged-e2e:
    go test -tags=privileged ./integration -run TestMicroVM -count=1 -timeout=10m

# Boot both OCI layouts and check guest file metadata and snapshot COW.
guest-image-e2e:
    GUEST_ROOTFS_DIR='{{GUEST_ROOTFS_DIR}}' bash scripts/run-guest-image.sh '{{VM_MATERIALS_DIR}}' '{{GUEST_DIR}}' '{{GUEST_IMAGE_ARTIFACTS_DIR}}'

# Exercise Linux network policy and cgroup limits in delegated namespaces.
host-policy-e2e:
    bash scripts/run-host-policy.sh '{{HOST_POLICY_ARTIFACTS_DIR}}'

guest-fs-isolation-e2e:
    bash scripts/run-guest-fs-isolation.sh

capture-isolation-e2e:
    bash scripts/run-capture-isolation.sh

# Start a private Haven daemon and exercise VM provisioning, adoption and guest networking.
runtime-e2e:
    bash scripts/run-runtime.sh '{{VM_MATERIALS_DIR}}' '{{RUNTIME_OCI_LAYOUT}}' '{{RUNTIME_ARTIFACTS_DIR}}'
