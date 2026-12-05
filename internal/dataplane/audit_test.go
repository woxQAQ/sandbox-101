package dataplane_test

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/dataplane"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/workflow"
)

func TestAuditLogAppendsDurablyAndRotates(t *testing.T) {
	dir := t.TempDir()
	log, err := dataplane.OpenAuditLog(dir, 256, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if err = log.Record(egress.AuditEvent{
			Time:      time.Now().UTC(),
			TenantID:  "tenant",
			SandboxID: "sandbox",
			Action:    "inject",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var archives int
	var activeFound bool
	for _, entry := range entries {
		switch {
		case entry.Name() == dataplane.AuditActiveName:
			activeFound = true
			info, err := entry.Info()
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() > 256 {
				t.Fatal("active segment exceeded the rotation bound", info.Size())
			}
		case strings.HasPrefix(entry.Name(), "audit-"):
			archives++
			info, err := entry.Info()
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != 0o400 {
				t.Fatalf("archive %s is not read-only: %v", entry.Name(), info.Mode())
			}
		default:
			t.Fatalf("unexpected audit directory entry %s", entry.Name())
		}
	}
	if !activeFound || archives == 0 {
		t.Fatalf("rotation did not archive segments: active=%t archives=%d", activeFound, archives)
	}
	records := readAuditEvents(t, dir)
	if len(records) != 20 {
		t.Fatalf("lost records across archives: %d", len(records))
	}
}

func TestAuditLogRepairsUnfinishedTailAndRejectsAnomalies(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, dataplane.AuditActiveName)
	if err := os.WriteFile(active, []byte(`{"tenant_id":"tenant","action":"inject"}`+"\n"+`{"tenant_id":"ten`), 0o600); err != nil {
		t.Fatal(err)
	}
	log, err := dataplane.OpenAuditLog(dir, 1<<20, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.Record(egress.AuditEvent{
		TenantID: "tenant",
		Action:   "second",
	}); err != nil {
		t.Fatal(err)
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	records := readAuditEvents(t, dir)
	if len(records) != 2 || records[0].Action != "inject" || records[1].Action != "second" {
		t.Fatalf("repair changed record order or content: %+v", records)
	}

	// Corrupt complete record fails closed.
	corrupt := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(corrupt, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(corrupt, dataplane.AuditActiveName), []byte("not json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = dataplane.OpenAuditLog(corrupt, 1<<20, nil, false); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("corrupt complete record accepted: %v", err)
	}

	// Malformed archive counter suffix fails closed instead of matching prefix digits.
	badArchive := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(badArchive, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(badArchive, "audit-0000000000000001junk.jsonl"), []byte{}, 0o400); err != nil {
		t.Fatal(err)
	}
	if _, err = dataplane.OpenAuditLog(badArchive, 1<<20, nil, false); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("malformed archive name accepted: %v", err)
	}

	// Oversized line fails closed without unbounded memory consumption.
	oversized := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(oversized, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(oversized, dataplane.AuditActiveName), append([]byte(`"`), append([]byte(strings.Repeat("a", (1<<20)+64)), '"', '\n')...), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = dataplane.OpenAuditLog(oversized, 2<<20, nil, false); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("oversized audit record accepted: %v", err)
	}

	// Symlink at active segment fails closed without following or truncating target.
	symDir := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(symDir, 0o700); err != nil {
		t.Fatal(err)
	}
	victim := filepath.Join(t.TempDir(), "victim")
	if err = os.WriteFile(victim, []byte("keep-me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(victim, filepath.Join(symDir, dataplane.AuditActiveName)); err != nil {
		t.Fatal(err)
	}
	if _, err = dataplane.OpenAuditLog(symDir, 1<<20, nil, false); err == nil {
		t.Fatal("symlink active segment accepted")
	}
	if body, err := os.ReadFile(victim); err != nil || string(body) != "keep-me" {
		t.Fatalf("symlink victim was modified: %q, %v", body, err)
	}
}

func TestAuditLogLifetimeCloseAndRestartContinuity(t *testing.T) {
	dir := t.TempDir()
	lifetime := workflow.NewLifetime(t.Context())
	log, err := dataplane.OpenAuditLog(dir, 1, lifetime, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.Record(egress.AuditEvent{
		Action: "first",
	}); err != nil {
		t.Fatal(err)
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	if err = log.Record(egress.AuditEvent{
		Action: "second",
	}); !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("closed audit log accepted an append: %v", err)
	}
	// A restart with an existing archive must never reuse its name.
	next, err := dataplane.OpenAuditLog(dir, 1, lifetime, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Record(egress.AuditEvent{
		Action: "after-restart",
	}); err != nil {
		t.Fatal(err)
	}
	if err = next.Close(); err != nil {
		t.Fatal(err)
	}
	records := readAuditEvents(t, dir)
	if len(records) != 2 || records[0].Action != "first" || records[1].Action != "after-restart" {
		t.Fatalf("restart lost or reordered records: %+v", records)
	}
	// Manual recovery blocks appends even when open.
	recoveryLog, err := dataplane.OpenAuditLog(dir, 1<<20, lifetime, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = recoveryLog.Close()
	}()
	if err = recoveryLog.Record(egress.AuditEvent{
		Action: "blocked",
	}); !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("manual recovery audit log accepted append: %v", err)
	}
}

func readAuditEvents(t *testing.T, dir string) []egress.AuditEvent {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var archives []string
	hasActive := false
	for _, entry := range entries {
		name := entry.Name()
		if name == dataplane.AuditActiveName {
			hasActive = true
		} else if strings.HasPrefix(name, "audit-") && strings.HasSuffix(name, ".jsonl") {
			archives = append(archives, name)
		}
	}
	sort.Strings(archives)
	names := archives
	if hasActive {
		names = append(names, dataplane.AuditActiveName)
	}
	var out []egress.AuditEvent
	for _, name := range names {
		file, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 64<<10), (1<<20)+1)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}
			var event egress.AuditEvent
			if err = json.Unmarshal(line, &event); err != nil {
				_ = file.Close()
				t.Fatal(err)
			}
			out = append(out, event)
		}
		if err = scanner.Err(); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err = file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return out
}
