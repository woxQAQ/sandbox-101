#!/usr/bin/env bash
set -euo pipefail
project_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
artifacts_dir=${1:-"$project_root/build/host-policy"}
mkdir -p -- "$artifacts_dir"
artifacts_dir=$(realpath -- "$artifacts_dir")
export SANDBOX_HOST_POLICY_ARTIFACTS="$artifacts_dir"
net_binary="$artifacts_dir/host-policy-net.test"
ch_binary="$artifacts_dir/host-policy-ch.test"
test_pattern=${SANDBOX_HOST_POLICY_TEST_PATTERN:-'^TestHostPolicyRootless(Network|Cgroup)$'}
go -C "$project_root" test -c -tags=host_policy -o "$net_binary" ./internal/host/net
go -C "$project_root" test -c -tags=host_policy -o "$ch_binary" ./internal/host/ch

run_suite() {
  local failed=()
  if ! "$net_binary" -test.run="$test_pattern" -test.v -test.count=1 -test.timeout=3m; then
    failed+=("host-policy-net")
  fi
  if ! "$ch_binary" -test.run="$test_pattern" -test.v -test.count=1 -test.timeout=3m; then
    failed+=("host-policy-ch")
  fi
  if (( ${#failed[@]} > 0 )); then
    printf 'FAILED (%d):\n' "${#failed[@]}" >&2
    printf '  - %s\n' "${failed[@]}" >&2
    return 1
  fi
}

# DIRECT is for an already delegated test process. Missing namespaces or
# controllers fail the test; this runner never turns missing proof into a skip.
if [[ ${SANDBOX_HOST_POLICY_DIRECT:-0} == 1 ]]; then
  run_suite 2>&1 | tee "$artifacts_dir/test.log"
  exit
fi

# Request one fresh transient USER service. The user manager supplies delegation;
# no existing cgroup, unit definition, permission, or system policy is edited.
# DelegateSubgroup keeps the delegated root empty so tests can create their own
# sibling subtree and enable controllers only within that newly owned subtree.
unit="sandbox-host-policy-$(date +%s)-$$.service"
printf '%s\n' "$unit" > "$artifacts_dir/systemd-unit.txt"
cleanup() {
  local result=$?
  trap - EXIT
  timeout 10s systemctl --user stop "$unit" >/dev/null 2>&1 || true
  exit "$result"
}
trap cleanup EXIT
systemd-run --user --wait --pipe --collect --service-type=exec --unit="$unit" \
  --property='Delegate=cpu memory io pids' \
  --property=DelegateSubgroup=runner \
  --property=CPUAccounting=yes --property=MemoryAccounting=yes \
  --property=TasksAccounting=yes --property=IOAccounting=yes \
  --property=TimeoutStopSec=5s --property=RuntimeMaxSec=180s \
  --setenv="PATH=$PATH" --setenv="HOME=$HOME" \
  --setenv="SANDBOX_HOST_POLICY_ARTIFACTS=$artifacts_dir" \
  --setenv="SANDBOX_HOST_POLICY_USER_UNIT=$unit" \
  bash -euo pipefail -c '
    failed=()
    if ! "$1" -test.run="$3" -test.v -test.count=1 -test.timeout=3m; then failed+=("host-policy-net"); fi
    if ! "$2" -test.run="$3" -test.v -test.count=1 -test.timeout=3m; then failed+=("host-policy-ch"); fi
    if (( ${#failed[@]} > 0 )); then
      printf "FAILED (%d):\n" "${#failed[@]}" >&2
      printf "  - %s\n" "${failed[@]}" >&2
      exit 1
    fi
  ' \
  -- "$net_binary" "$ch_binary" "$test_pattern" 2>&1 | tee "$artifacts_dir/test.log"
