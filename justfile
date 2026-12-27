set shell := ["bash", "-euo", "pipefail", "-c"]

root := justfile_directory()
go_roots := "cmd internal protocol sdk types"

default: build

# Build silo, silo-egress, siloctl, the standalone e2e module, and the Rust guest workspace.
build:
    mkdir -p bin
    go build -o '{{root}}/bin/silo' ./cmd/silo
    go build -o '{{root}}/bin/silo-egress' ./cmd/silo-egress
    go build -o '{{root}}/bin/siloctl' ./cmd/siloctl
    cd '{{root}}/e2e' && go test -c -o /dev/null ./...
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

# Run Go tests with the race detector enabled.
test-race:
    go test -race ./... -count=1 -timeout=10m

# Run standalone top-level black-box e2e suites.
e2e:
    cd '{{root}}/e2e' && go test ./... -count=1

# Keep developer environments reusable without changing either dependency manifest.
_sdk-deps:
    cd sdk/python && uv sync --frozen
    cd sdk/js && if [[ ! -x node_modules/.bin/tsc || ! -d node_modules/@types/node ]]; then npm install --no-package-lock --ignore-scripts --no-audit --no-fund; fi

# Exercise the wire and HTTP contracts without a hypervisor.
test-sdks: _sdk-deps
    cd sdk/python && uv run --no-sync pytest tests/test_wire.py tests/test_http.py
    cd sdk/js && node_modules/.bin/tsc -p tsconfig.json --noEmit && node_modules/.bin/tsc -p tsconfig.build.json
    cd sdk/js && bun test ./test/wire.test.ts ./test/http.ts
    cd sdk/js && node --test test/wire.test.ts test/http.ts

# Use the same binaries, guest and delegated cgroup as the Go microVM suite.
e2e-sdks: _sdk-deps
    cd sdk/python && uv run --no-sync pytest tests/test_microvm.py
    cd sdk/js && bun test test/client.test.ts
    cd sdk/js && node --test test/client.test.ts

# Run Go vet, e2e build check, Rust fmt check, and Clippy.
check:
    #!/usr/bin/env bash
    set -euo pipefail
    failed=()
    run() {
      local name=$1; shift
      echo "==> $name"
      if ! "$@"; then failed+=("$name"); fi
    }
    check_gopls() {
      rg --files "$PWD" -g '*.go' -g '!**/internal/dbgen/**' -g '!third_party/**' -g '!target/**' -g '!e2e/**' -0 \
        | xargs -0 -r gopls check
    }

    run "gopls check" check_gopls
    run "go vet" go vet ./...
    run "e2e contracts" just _check-e2e
    run "cargo fmt --check" cargo fmt --all -- --check
    run "cargo clippy" cargo clippy --locked --workspace --all-targets -- -D warnings
    if (( ${#failed[@]} > 0 )); then
      printf 'FAILED (%d):\n' "${#failed[@]}" >&2
      printf '  - %s\n' "${failed[@]}" >&2
      exit 1
    fi

# The standalone test module and SDK overlay are outside the root lint scope.
_check-e2e:
    #!/usr/bin/env bash
    set -euo pipefail
    cd e2e
    check_suite() {
      local imports
      imports=$(go list -deps -test "$@")
      if [[ $imports == *github.com/woxQAQ/silo/internal/* ]]; then
        echo 'Black-box tests must exercise public interfaces only' >&2
        exit 1
      fi
      go test -run '^$' "$@"
    }
    check_suite ./...
    check_suite -overlay=../sdk/python/tests/testdata/overlay.json node_test.go image_test.go egress_test.go lifecycle_test.go
    go vet ./testdata/fixture.go

# Run golangci-lint across the root module.
lint:
    golangci-lint run ./...

# Run golangci-lint with auto-fix.
lint-fix:
    golangci-lint run --fix ./...

# Format Go structs, Go source, and Rust workspace.
fmt:
    rg --files "$PWD" -g '*.go' -g '!**/internal/dbgen/**' -g '!third_party/**' -g '!target/**' -g '!e2e/**' -0 | xargs -0 -r go tool -modfile=tools/go.mod structfmt -split-fields -w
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
