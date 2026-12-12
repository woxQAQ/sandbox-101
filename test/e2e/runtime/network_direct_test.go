//go:build privileged

package runtime_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	rtharness "github.com/woxQAQ/silo/test/harness/runtime"
	"github.com/woxQAQ/silo/types"
)

// runGuestDirectTCP proves real guest virtio/TAP + nftables + SNAT TCP enforcement
// across direct source, denied CIDR, none policy, fork, and pause/auto-resume.
// Both public IPv4 targets exist solely on the isolated namespace's loopback.
func runGuestDirectTCP(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	const allowed, denied = "93.184.216.34", "93.184.216.35"
	for _, addr := range []string{allowed, denied} {
		if out, err := exec.CommandContext(ctx, "ip", "addr", "replace", addr+"/32", "dev", "lo").CombinedOutput(); err != nil {
			t.Fatalf("assign loopback target %s: %v: %s", addr, err, out)
		}
	}

	listener, err := net.Listen("tcp4", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port

	type observation struct {
		Stage    string `json:"stage"`
		RemoteIP string `json:"remote_ip"`
	}
	observed := make(chan observation, 16)
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			line, err := bufio.NewReaderSize(conn, 256).ReadString('\n')
			if err == nil && len(line) < 128 {
				stage := strings.TrimSpace(line)
				_, _ = fmt.Fprintf(conn, "reply-%s\n", stage)
				observed <- observation{
					Stage:    stage,
					RemoteIP: conn.RemoteAddr().(*net.TCPAddr).IP.String(),
				}
			}
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-serverDone
	})

	tenant := dep.NewTenant(t, ctx, "direct-tcp", 4, 6144)
	var proof []observation

	probe := func(sb *rtharness.SandboxHandle, stage, address string, wantAllowed bool) {
		t.Helper()
		script := fmt.Sprintf(
			"exec 9<>/dev/tcp/%s/%d; printf '%s\\n' >&9; IFS= read -r reply <&9; test \"$reply\" = 'reply-%s'",
			address, port, stage, stage,
		)
		command := fmt.Sprintf(
			`timeout_bin=$(command -v timeout 2>/dev/null || true); if [ -z "$timeout_bin" ] && tool=$(/bin/readlink /bin/cat 2>/dev/null); then timeout_bin="${tool%%/*}/timeout"; fi; bash_bin=$(command -v bash 2>/dev/null || printf /bin/sh); [ -x "$timeout_bin" ] || exit 127; [ -x "$bash_bin" ] || exit 126; if "$timeout_bin" 4 "$bash_bin" -c '%s'; then printf allowed; else printf blocked; fi`,
			strings.ReplaceAll(script, "'", "'\\''"),
		)
		got := sb.MustExec(t, ctx, command)
		want := "blocked"
		if wantAllowed {
			want = "allowed"
		}
		if got != want {
			t.Fatalf("guest TCP %s: got %q, want %q", stage, got, want)
		}
		vm := dep.Inventory.AssertVerified(t, ctx, sb.VMID())
		if !wantAllowed {
			select {
			case ev := <-observed:
				t.Fatalf("denied guest TCP %s unexpectedly reached listener: %+v", stage, ev)
			default:
			}
			return
		}
		if !vm.NetworkActual || !vm.NetworkEnabled || vm.NetworkPolicyInstance != vm.Instance {
			t.Fatalf("allowed TCP %s lacks verified direct policy: %+v", stage, vm)
		}
		select {
		case ev := <-observed:
			if ev.Stage != stage || !strings.HasPrefix(ev.RemoteIP, "10.200.") {
				t.Fatalf("TCP %s did not cross owned SNAT: %+v", stage, ev)
			}
			proof = append(proof, ev)
		case <-time.After(time.Second):
			t.Fatalf("guest TCP %s succeeded without listener observation", stage)
		}
	}

	direct := tenant.Claim(t, ctx, "tcp-direct", types.ClaimSandboxRequest{
		Policy: types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{allowed + "/32"},
			MaxConnections: 16,
		},
	})
	probe(direct, "source", allowed, true)
	probe(direct, "denied-cidr", denied, false)

	none := tenant.Claim(t, ctx, "tcp-none", types.ClaimSandboxRequest{
		Policy: types.Policy{
			Mode: types.PolicyModeNone,
		},
	})
	probe(none, "none-policy", allowed, false)
	none.Release(t, ctx, "tcp-release-none")

	branches := tenant.Fork(t, ctx, "tcp-fork", direct.ID(), types.ForkRequest{
		Count: 1,
	})
	probe(branches[0], "fork", allowed, true)
	probe(branches[0], "fork-denied", denied, false)

	if _, err := tenant.Client.Pause(ctx, direct.ID(), "tcp-pause"); err != nil {
		t.Fatalf("pause direct sandbox: %v", err)
	}
	direct.MustExec(t, ctx, "printf resumed")
	direct.Refresh(t, ctx)
	probe(direct, "resume", allowed, true)
	probe(direct, "resume-denied", denied, false)

	data, err := json.MarshalIndent(proof, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	dep.WriteArtifact(t, "guest-tcp.json", data)
	t.Log("real guest virtio/TAP + nftables policy + SNAT TCP passed for source, fork, and resume")
}
