package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func TestQuarantineAndFlagBoundaries(t *testing.T) {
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
			args: []string{"--socket", sock, "quarantine", "list"},
			want: types.QuarantineOptions{
				Op: types.QuarantineOpList,
			},
		},
		{
			args: []string{
				"quarantine",
				"inspect",
				"--socket",
				sock,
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
			args: []string{"quarantine", "purge", "--socket", sock, "vm", "vm-9", "--force"},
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
		{"--socket", sock, "quarantine"},
		{"--socket", sock, "quarantine", "list", "--force"},
		{"--socket", sock, "quarantine", "inspect", "vm", "vm-1", "--force"},
		{"--socket", sock, "quarantine", "purge", "--kind", "vm", "vm", "vm-1"},
		{"--socket", sock, "quarantine", "purge", "vm", "vm-1", "--dry-run"},
		{"--socket", sock, "image", "import", "--dry-run", "--oci-layout", "/tmp/oci", "--digest", "sha256:abc"},
		{"--socket", sock, "gc", "--force"},
		{"--socket", sock, "status", "--dry-run"},
		{"--socket", sock, "sandbox", "list"},
		{"--socket", sock, "admin", "status"},
	} {
		var out bytes.Buffer
		before := len(received)
		if err := runWithOutput(bad, &out); err == nil {
			t.Fatalf("expected validation error for %v", bad)
		}
		if len(received) != before {
			t.Fatalf("command %v unexpectedly sent management request before validation failed", bad)
		}
	}
}
