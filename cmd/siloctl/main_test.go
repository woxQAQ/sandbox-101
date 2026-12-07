package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func TestBuildSnapshot(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var command types.Command
		if r.URL.Path != "/v1/builds" || r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != "build-key" {
			t.Errorf("unexpected build request %s %s", r.Method, r.URL)
		}
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil || command.Image != "fixture-image" || command.Shape.VCPUs != 1 {
			t.Errorf("unexpected build intent %+v, %v", command, err)
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(types.Checkpoint{
			ID:         "snap-built",
			SnapshotID: "snap-built",
		})
	}))
	defer server.Close()
	dir := t.TempDir()
	token, intent := filepath.Join(dir, "token"), filepath.Join(dir, "build.json")
	if err := os.WriteFile(token, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intent, []byte(`{"image":"fixture-image","shape":{"vcpus":1}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runWithOutput([]string{
		"--endpoint",
		server.URL,
		"--token-file",
		token,
		"--key",
		"build-key",
		"--request-file",
		intent,
		"build",
	}, &out); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 {
		t.Fatalf("server received %d requests, want 1", hits.Load())
	}
	var got types.Checkpoint
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || got.ID != "snap-built" {
		t.Fatalf("unexpected CLI JSON output %q (%v)", out.String(), err)
	}
}

func TestRequestFileRejectedForUnsupportedCommands(t *testing.T) {
	dir := t.TempDir()
	for _, command := range []string{"status", "list", "checkpoints", "get", "exec", "unknown"} {
		t.Run(command, func(t *testing.T) {
			var out bytes.Buffer
			err := runWithOutput([]string{
				"--token-file",
				filepath.Join(dir, "missing-token"),
				"--request-file",
				filepath.Join(dir, "intent.json"),
				command,
			}, &out)
			if err == nil || !strings.Contains(err.Error(), "--request-file") {
				t.Fatalf("expected --request-file rejection before reading credentials, got %v", err)
			}
		})
	}
}

func TestForkCheckpoint(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/v1/checkpoints/source/fork" || r.Header.Get("Idempotency-Key") != "fork-key" || r.Header.Get("X-Tenant-ID") != "tenant" {
			t.Errorf("unexpected checkpoint request %s %s", r.Method, r.URL)
		}
		var command types.Command
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil || command.Count != 2 {
			t.Errorf("unexpected fork intent %+v, %v", command, err)
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(types.ForkDelivery{
			Sandboxes: []types.Sandbox{
				{
					ID: "sb-1",
				},
				{
					ID: "sb-2",
				},
			},
		})
	}))
	defer server.Close()
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	intent := filepath.Join(dir, "intent.json")
	if err := os.WriteFile(token, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intent, []byte(`{"count":2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runWithOutput([]string{
		"--endpoint",
		server.URL,
		"--token-file",
		token,
		"--tenant",
		"tenant",
		"--key",
		"fork-key",
		"--request-file",
		intent,
		"fork-checkpoint",
		"source",
	}, &out); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 {
		t.Fatalf("server received %d requests, want 1", hits.Load())
	}
	var got types.ForkDelivery
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || len(got.Sandboxes) != 2 {
		t.Fatalf("unexpected CLI JSON output %q (%v)", out.String(), err)
	}
}

func TestAdminQuarantineCommands(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "management.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = ln.Close()
	}()

	var received []types.ManagementRequest
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/manage" || r.Method != http.MethodPost {
				t.Errorf("unexpected management request %s %s", r.Method, r.URL)
			}
			var req types.ManagementRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode management request: %v", err)
			}
			received = append(received, req)
			_ = json.NewEncoder(w).Encode(types.ManagementResponse{
				Quarantine: &types.QuarantineReport{
					Op: req.Quarantine.Op,
				},
			})
		}),
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	defer func() {
		_ = srv.Close()
	}()

	cases := []struct {
		args []string
		want types.QuarantineOptions
	}{
		{
			args: []string{"admin", "--socket", sock, "quarantine", "list"},
			want: types.QuarantineOptions{
				Op: types.QuarantineOpList,
			},
		},
		{
			args: []string{
				"admin",
				"--socket",
				sock,
				"quarantine",
				"inspect",
				"--kind",
				"sandbox",
				"--id",
				"sb-1",
			},
			want: types.QuarantineOptions{
				Op:   types.QuarantineOpInspect,
				Kind: types.QuarantineKindSandbox,
				ID:   "sb-1",
			},
		},
		{
			args: []string{
				"admin",
				"--socket",
				sock,
				"quarantine",
				"purge",
				"vm",
				"vm-9",
				"--force",
			},
			want: types.QuarantineOptions{
				Op:    types.QuarantineOpPurge,
				Kind:  types.QuarantineKindVM,
				ID:    "vm-9",
				Force: true,
			},
		},
	}

	for i, tc := range cases {
		var out bytes.Buffer
		if err := runWithOutput(tc.args, &out); err != nil {
			t.Fatalf("case %d (%v) failed: %v", i, tc.args, err)
		}
		if len(received) != i+1 || received[i].Action != types.ManagementActionQuarantine || received[i].Quarantine == nil || *received[i].Quarantine != tc.want {
			t.Fatalf("case %d sent %+v, want %+v", i, received[i], tc.want)
		}
	}

	for _, bad := range [][]string{
		{"admin", "--socket", sock, "quarantine"},
		{"admin", "--socket", sock, "quarantine", "list", "--force"},
		{"admin", "--socket", sock, "quarantine", "inspect", "vm", "vm-1", "--force"},
		{"admin", "--socket", sock, "quarantine", "purge", "--kind", "vm", "vm", "vm-1"},
	} {
		var out bytes.Buffer
		if err := runWithOutput(bad, &out); err == nil {
			t.Fatalf("expected validation error for %v", bad)
		}
	}
}
