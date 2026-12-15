//go:build privileged

package runtime_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	rtharness "github.com/woxQAQ/silo/test/harness/runtime"
	"github.com/woxQAQ/silo/types"
)

type wakeSample struct {
	TS        int64
	Host      string
	MachineID string
	UUID      string
	Net       string
}

type wakeBaseline struct {
	id     string
	host   string
	uuid   string
	baseTS int64
}

type wakeSpec struct {
	dep        *rtharness.Deployment
	tenant     *rtharness.TenantScope
	prefix     string
	policy     types.Policy
	credVer    string
	probeFn    string
	assertHits func(t *testing.T, forkSamples []wakeSample, resumed wakeSample)
}

func runFreezerDaemonWake(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	t.Run("proxy", func(t *testing.T) {
		runFreezerProxyWake(t, ctx, dep)
	})
	t.Run("direct", func(t *testing.T) {
		runFreezerDirectWake(t, ctx, dep)
	})
}

func runFreezerProxyWake(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	const (
		realSecretValue   = "e2e-wake-host-secret-88412"
		customPlaceholder = "silo-wake-placeholder"
	)
	assignLoopbackIP(t, ctx, rtharness.ProxyAllowedIP)

	srv, port, getSeen := startWakeTLSUpstream(t, dep.UpstreamTLSCert, realSecretValue)
	defer func() {
		_ = srv.Close()
	}()

	tenant := dep.NewTenant(t, ctx, "wake-proxy", 10, 16384)
	cred := tenant.CreateCredentials(t, ctx, types.CredentialsRequest{
		Credentials: map[string]types.CredentialInput{
			"API_KEY": {
				Value:       realSecretValue,
				Hosts:       []string{rtharness.ProxyAllowedIP},
				Header:      "X-API-Key",
				Placeholder: customPlaceholder,
			},
		},
	})

	probeFn := fmt.Sprintf(`probe_wake() {
  body=$(curl -fsS --max-time 10 -H "X-API-Key: $API_KEY" "https://%s:%d/wake?mid=${mid}&host=${host}") || return 1
  case "$body" in "upstream-ok leaked="*) ;; *) return 2 ;; esac
  case "$body" in *"%s"*) return 3 ;; esac
  return 0
}`, rtharness.ProxyAllowedIP, port, realSecretValue)

	verifyWakeBatch(t, ctx, wakeSpec{
		dep:    dep,
		tenant: tenant,
		prefix: "wake-proxy",
		policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{rtharness.ProxyAllowedIP},
		},
		credVer: cred.Version,
		probeFn: probeFn,
		assertHits: func(t *testing.T, forkSamples []wakeSample, resumed wakeSample) {
			assertWakeHits(t, getSeen(), forkSamples, resumed)
		},
	})
}

func runFreezerDirectWake(t *testing.T, ctx context.Context, dep *rtharness.Deployment) {
	const allowed = "93.184.216.34"
	assignLoopbackIP(t, ctx, allowed)

	ln, port, getSeen := startWakeTCPUpstream(t)
	defer func() {
		_ = ln.Close()
	}()

	probeFn := fmt.Sprintf(`probe_wake() {
  timeout_bin=$(command -v timeout 2>/dev/null || true)
  if [ -z "$timeout_bin" ] && tool=$(/bin/readlink /bin/cat 2>/dev/null); then timeout_bin="${tool%%%%/*}/timeout"; fi
  bash_bin=$(command -v bash 2>/dev/null || printf /bin/sh)
  "$timeout_bin" 5 "$bash_bin" -c 'exec 9<>/dev/tcp/%s/%d; printf "wake-%%s-%%s\n" "$1" "$2" >&9; IFS= read -r reply <&9; test "$reply" = "reply-wake-$1-$2"' _ "$mid" "$host"
}`, allowed, port)

	tenant := dep.NewTenant(t, ctx, "wake-direct", 10, 16384)
	verifyWakeBatch(t, ctx, wakeSpec{
		dep:    dep,
		tenant: tenant,
		prefix: "wake-direct",
		policy: types.Policy{
			Mode:           types.PolicyModeDirect,
			AllowedCIDRs:   []string{allowed + "/32"},
			MaxConnections: 16,
		},
		probeFn: probeFn,
		assertHits: func(t *testing.T, forkSamples []wakeSample, resumed wakeSample) {
			assertWakeHits(t, getSeen(), forkSamples, resumed)
		},
	})
}

func verifyWakeBatch(t *testing.T, ctx context.Context, spec wakeSpec) {
	t.Helper()
	source := spec.tenant.Claim(t, ctx, spec.prefix+"-claim", types.ClaimSandboxRequest{
		TTLSeconds:         600,
		Policy:             spec.policy,
		CredentialsVersion: spec.credVer,
	})
	base := wakeBaseline{
		id:   strings.TrimSpace(source.MustMachineID(t)),
		host: strings.TrimSpace(source.MustExec(t, ctx, "uname -n")),
		uuid: strings.TrimSpace(source.MustExec(t, ctx, "cat /proc/sys/kernel/random/uuid")),
	}
	base.baseTS = startWakeDaemon(t, ctx, source, spec.probeFn)

	oldVMID := source.VMID()
	if _, err := spec.tenant.Client.Pause(ctx, source.ID(), spec.prefix+"-pause"); err != nil {
		t.Fatalf("pause %s: %v", source.ID(), err)
	}
	spec.dep.Inventory.AssertExited(t, ctx, oldVMID)
	if wait := time.Until(time.Unix(base.baseTS+10, 0)); wait > 0 {
		time.Sleep(wait)
	}

	branches := spec.tenant.Fork(t, ctx, spec.prefix+"-fork", source.ID(), types.ForkRequest{
		Count:              8,
		Policy:             spec.policy,
		CredentialsVersion: spec.credVer,
	})
	if len(branches) != 8 {
		t.Fatalf("fork returned %d branches, want 8", len(branches))
	}
	forkSamples, seenUUIDs := verifyForkWakeSamples(t, ctx, branches, base)
	for i, branch := range branches {
		branch.Release(t, ctx, fmt.Sprintf("%s-rel-%d", spec.prefix, i))
	}

	if _, err := spec.tenant.Client.Resume(ctx, source.ID(), spec.prefix+"-resume"); err != nil {
		t.Fatalf("resume %s: %v", source.ID(), err)
	}
	source.Refresh(t, ctx)
	resumed := awaitWakeSample(t, ctx, source)
	assertResumedWakeSample(t, resumed, base, seenUUIDs)
	spec.assertHits(t, forkSamples, resumed)
	source.Release(t, ctx, spec.prefix+"-rel-source")
}

func startWakeDaemon(t *testing.T, ctx context.Context, sb *rtharness.SandboxHandle, probeFn string) int64 {
	t.Helper()
	cmd := fmt.Sprintf(`%s
rm -f /tmp/daemon.ready /tmp/daemon.wake /tmp/daemon.wake.tmp
base_ts=$(date +%%s)
printf '%%s\n' "$base_ts" > /tmp/daemon.ready
target_ts=$((base_ts + 8))
while [ "$(date +%%s)" -lt "$target_ts" ]; do
  sleep 0.05
done
ts=$(date +%%s)
host=$(uname -n)
mid=$(cat /etc/machine-id)
uuid=$(cat /proc/sys/kernel/random/uuid)
if probe_wake; then
  net="ok"
else
  net="fail:$?"
fi
printf '%%s|%%s|%%s|%%s|%%s\n' "$ts" "$host" "$mid" "$uuid" "$net" > /tmp/daemon.wake.tmp
mv /tmp/daemon.wake.tmp /tmp/daemon.wake`, probeFn)
	sb.StartDetached(t, ctx, cmd)

	deadline := time.Now().Add(15 * time.Second)
	for {
		code, out, _, err := sb.Exec(ctx, "cat /tmp/daemon.ready 2>/dev/null || true")
		if err == nil && code == 0 {
			if ts, parseErr := strconv.ParseInt(strings.TrimSpace(out), 10, 64); parseErr == nil && ts > 0 {
				return ts
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for /tmp/daemon.ready on %s", sb.ID())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func awaitWakeSample(t *testing.T, ctx context.Context, sb *rtharness.SandboxHandle) wakeSample {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for {
		code, out, _, err := sb.Exec(ctx, "cat /tmp/daemon.wake 2>/dev/null || true")
		if err == nil && code == 0 && strings.TrimSpace(out) != "" {
			parts := strings.Split(strings.TrimSpace(out), "|")
			if len(parts) != 5 {
				t.Fatalf("invalid wake sample on %s: %q", sb.ID(), out)
			}
			ts, parseErr := strconv.ParseInt(parts[0], 10, 64)
			if parseErr != nil {
				t.Fatalf("invalid wake timestamp on %s: %q (%v)", sb.ID(), out, parseErr)
			}
			return wakeSample{
				TS:        ts,
				Host:      parts[1],
				MachineID: parts[2],
				UUID:      parts[3],
				Net:       parts[4],
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for /tmp/daemon.wake on %s", sb.ID())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func verifyForkWakeSamples(t *testing.T, ctx context.Context, branches []*rtharness.SandboxHandle, base wakeBaseline) ([]wakeSample, map[string]bool) {
	t.Helper()
	seenIDs := map[string]bool{
		base.id: true,
	}
	seenHosts := map[string]bool{
		base.host: true,
	}
	seenUUIDs := map[string]bool{
		base.uuid: true,
	}
	samples := make([]wakeSample, len(branches))
	for i, branch := range branches {
		s := awaitWakeSample(t, ctx, branch)
		assertWakeTimingAndNet(t, s, base.baseTS, fmt.Sprintf("fork[%d]", i))
		if s.Host == "" || seenHosts[s.Host] {
			t.Fatalf("fork[%d] duplicated or empty hostname %q (orig=%q)", i, s.Host, base.host)
		}
		if len(s.MachineID) != 32 || seenIDs[s.MachineID] {
			t.Fatalf("fork[%d] duplicated or invalid machine-id %q (orig=%q)", i, s.MachineID, base.id)
		}
		if s.UUID == "" || seenUUIDs[s.UUID] {
			t.Fatalf("fork[%d] duplicated or empty post-thaw uuid %q", i, s.UUID)
		}
		seenHosts[s.Host] = true
		seenIDs[s.MachineID] = true
		seenUUIDs[s.UUID] = true
		samples[i] = s
	}
	return samples, seenUUIDs
}

func assertResumedWakeSample(t *testing.T, s wakeSample, base wakeBaseline, seenUUIDs map[string]bool) {
	t.Helper()
	assertWakeTimingAndNet(t, s, base.baseTS, "resume")
	if s.Host != base.host || s.MachineID != base.id {
		t.Fatalf("resumed identity changed: got=(%q,%q) want=(%q,%q)", s.Host, s.MachineID, base.host, base.id)
	}
	if s.UUID == "" || seenUUIDs[s.UUID] {
		t.Fatalf("resumed sandbox produced duplicate or empty post-thaw uuid %q", s.UUID)
	}
}

func assertWakeTimingAndNet(t *testing.T, s wakeSample, baseTS int64, label string) {
	t.Helper()
	if s.Net != "ok" {
		t.Fatalf("%s first post-thaw outbound request failed: %+v", label, s)
	}
	if s.TS < baseTS+8 {
		t.Fatalf("%s woke before target deadline (clock_sync stale?): ts=%d base=%d", label, s.TS, baseTS)
	}
	diff := time.Now().Unix() - s.TS
	if diff < 0 {
		diff = -diff
	}
	if diff > 15 {
		t.Fatalf("%s guest wake clock drifted from host: guest=%d diff=%ds", label, s.TS, diff)
	}
}

func assertWakeHits(t *testing.T, seen map[string]string, forkSamples []wakeSample, resumed wakeSample) {
	t.Helper()
	wantCount := len(forkSamples) + 1
	if len(seen) != wantCount {
		t.Fatalf("upstream saw %d distinct identities, want %d: %+v", len(seen), wantCount, seen)
	}
	for i, s := range forkSamples {
		if got := seen[s.MachineID]; got != s.Host {
			t.Fatalf("fork[%d] upstream observation mismatch: got %q, want %q", i, got, s.Host)
		}
	}
	if got := seen[resumed.MachineID]; got != resumed.Host {
		t.Fatalf("resumed upstream observation mismatch: got %q, want %q", got, resumed.Host)
	}
}

func assignLoopbackIP(t *testing.T, ctx context.Context, ip string) {
	t.Helper()
	if out, err := exec.CommandContext(ctx, "ip", "addr", "replace", ip+"/32", "dev", "lo").CombinedOutput(); err != nil {
		t.Fatalf("assign loopback target %s: %v: %s", ip, err, out)
	}
}

func startWakeTLSUpstream(t *testing.T, cert tls.Certificate, secret string) (*http.Server, int, func() map[string]string) {
	t.Helper()
	ln, err := tls.Listen("tcp4", rtharness.ProxyAllowedIP+":0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	})
	if err != nil {
		t.Fatalf("listen wake HTTPS upstream: %v", err)
	}
	var mu sync.Mutex
	seen := map[string]string{}
	srv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-API-Key") != secret {
				http.Error(w, "missing injected secret", http.StatusForbidden)
				return
			}
			mid := r.URL.Query().Get("mid")
			host := r.URL.Query().Get("host")
			mu.Lock()
			seen[mid] = host
			mu.Unlock()
			w.Header().Set("Content-Type", "text/plain")
			_, _ = fmt.Fprintf(w, "upstream-ok leaked=%s", secret)
		}),
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	return srv, ln.Addr().(*net.TCPAddr).Port, func() map[string]string {
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(seen)
	}
}

func startWakeTCPUpstream(t *testing.T) (net.Listener, int, func() map[string]string) {
	t.Helper()
	ln, err := net.Listen("tcp4", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen wake TCP upstream: %v", err)
	}
	var mu sync.Mutex
	seen := map[string]string{}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			line, readErr := bufio.NewReaderSize(conn, 256).ReadString('\n')
			if readErr == nil {
				msg := strings.TrimSpace(line)
				remote := conn.RemoteAddr().(*net.TCPAddr).IP.String()
				if rest, ok := strings.CutPrefix(msg, "wake-"); ok {
					if mid, host, sepOK := strings.Cut(rest, "-"); sepOK && strings.HasPrefix(remote, "10.200.") {
						mu.Lock()
						seen[mid] = host
						mu.Unlock()
						_, _ = fmt.Fprintf(conn, "reply-%s\n", msg)
					}
				}
			}
			_ = conn.Close()
		}
	}()
	return ln, ln.Addr().(*net.TCPAddr).Port, func() map[string]string {
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(seen)
	}
}
