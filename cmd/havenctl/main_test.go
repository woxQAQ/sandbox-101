package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/types"
)

func TestBuildSnapshot(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var command types.Command
		if r.URL.Path != "/v1/builds" || r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != "build-key" {
			t.Errorf("unexpected build request %s %s", r.Method, r.URL)
		}
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil || command.Image != "fixture-image" || command.Shape.VCPUs != 1 {
			t.Errorf("unexpected build intent %+v, %v", command, err)
		}
		_ = json.NewEncoder(w).Encode(types.Result{
			OperationID: "accepted",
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
	if err := run([]string{
		"--endpoint",
		server.URL,
		"--token-file",
		token,
		"--key",
		"build-key",
		"--request-file",
		intent,
		"build",
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRequestFileRejectedForUnsupportedCommands(t *testing.T) {
	dir := t.TempDir()
	for _, command := range []string{
		"status",
		"list",
		"checkpoints",
		"get",
		"operation",
		"exec",
		"unknown",
	} {
		t.Run(command, func(t *testing.T) {
			err := run([]string{
				"--token-file",
				filepath.Join(dir, "missing-token"),
				"--request-file",
				filepath.Join(dir, "intent.json"),
				command,
			})
			if err == nil || !strings.Contains(err.Error(), "--request-file") {
				t.Fatalf("expected --request-file rejection before reading credentials, got %v", err)
			}
		})
	}
}

func TestForkCheckpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/checkpoints/source/fork" || r.Header.Get("Idempotency-Key") != "fork-key" || r.Header.Get("X-Tenant-ID") != "tenant" {
			t.Errorf("unexpected checkpoint request %s %s", r.Method, r.URL)
		}
		var command types.Command
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil || command.Count != 2 {
			t.Errorf("unexpected fork intent %+v, %v", command, err)
		}
		_ = json.NewEncoder(w).Encode(types.Result{
			OperationID: "accepted",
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
	if err := run([]string{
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
	}); err != nil {
		t.Fatal(err)
	}
}
