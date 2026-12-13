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

	"github.com/woxQAQ/silo/internal/dataplane"
	egresstypes "github.com/woxQAQ/silo/internal/egress/types"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
)

func TestAuditLogAppendsDurablyAndRotates(t *testing.T) {
	dir := t.TempDir()
	log, err := dataplane.OpenAuditLog(dir, dataplane.AuditOptions{
		MaxBytes: 256,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if err = log.Record(egresstypes.AuditEvent{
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
	log, err := dataplane.OpenAuditLog(dir, dataplane.AuditOptions{
		MaxBytes: 1 << 20,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.Record(egresstypes.AuditEvent{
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
	if _, err = dataplane.OpenAuditLog(corrupt, dataplane.AuditOptions{
		MaxBytes: 1 << 20,
	}, nil); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("corrupt complete record accepted: %v", err)
	}

	// Malformed archive counter suffix fails closed.
	badArchive := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(badArchive, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(badArchive, "audit-0000000000000001junk.jsonl"), []byte{}, 0o400); err != nil {
		t.Fatal(err)
	}
	if _, err = dataplane.OpenAuditLog(badArchive, dataplane.AuditOptions{
		MaxBytes: 1 << 20,
	}, nil); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("malformed archive name accepted: %v", err)
	}

	// Oversized line fails closed.
	oversized := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(oversized, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(oversized, dataplane.AuditActiveName), append([]byte(`"`), append([]byte(strings.Repeat("a", (1<<20)+64)), '"', '\n')...), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = dataplane.OpenAuditLog(oversized, dataplane.AuditOptions{
		MaxBytes: 2 << 20,
	}, nil); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("oversized audit record accepted: %v", err)
	}

	// Symlink at active segment fails closed without modifying target.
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
	if _, err = dataplane.OpenAuditLog(symDir, dataplane.AuditOptions{
		MaxBytes: 1 << 20,
	}, nil); err == nil {
		t.Fatal("symlink active segment accepted")
	}
	if body, err := os.ReadFile(victim); err != nil || string(body) != "keep-me" {
		t.Fatalf("symlink victim was modified: %q, %v", body, err)
	}

	// Symlink masquerading as a rotated archive fails closed.
	symArchiveDir := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(symArchiveDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(victim, filepath.Join(symArchiveDir, "audit-0000000000000001.jsonl")); err != nil {
		t.Fatal(err)
	}
	if _, err = dataplane.OpenAuditLog(symArchiveDir, dataplane.AuditOptions{
		MaxBytes: 1 << 20,
	}, nil); !errors.Is(err, store.ErrRecovery) {
		t.Fatalf("symlink archive accepted: %v", err)
	}

	// Negative bounds fail closed.
	for _, opts := range []dataplane.AuditOptions{
		{
			MaxBytes: -1,
		},
		{
			MaxArchives: -1,
		},
		{
			MaxAge: -time.Second,
		},
	} {
		if _, err = dataplane.OpenAuditLog(t.TempDir(), opts, nil); !errors.Is(err, dataplane.ErrInvalid) {
			t.Fatalf("negative audit options %+v accepted: %v", opts, err)
		}
	}
}

func TestAuditLogLifetimeCloseAndRestartContinuity(t *testing.T) {
	dir := t.TempDir()
	lifetime := syncutil.NewLifetime(t.Context())
	log, err := dataplane.OpenAuditLog(dir, dataplane.AuditOptions{
		MaxBytes: 1,
	}, lifetime)
	if err != nil {
		t.Fatal(err)
	}
	if err = log.Record(egresstypes.AuditEvent{
		Action: "first",
	}); err != nil {
		t.Fatal(err)
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}
	if err = log.Record(egresstypes.AuditEvent{
		Action: "second",
	}); !errors.Is(err, dataplane.ErrConflict) {
		t.Fatalf("closed audit log accepted an append: %v", err)
	}
	next, err := dataplane.OpenAuditLog(dir, dataplane.AuditOptions{
		MaxBytes: 1,
	}, lifetime)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Record(egresstypes.AuditEvent{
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
}

func TestAuditLogPrunesExcessArchivesAndPreservesMonotonicCounter(t *testing.T) {
	dir := t.TempDir()
	log, err := dataplane.OpenAuditLog(dir, dataplane.AuditOptions{
		MaxBytes:    1,
		MaxArchives: 3,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 8 {
		if err = log.Record(egresstypes.AuditEvent{
			Action: "inject",
			Reason: string(rune('a' + i)),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err = log.Close(); err != nil {
		t.Fatal(err)
	}

	gotArchives := listAuditArchives(t, dir)
	wantArchives := []string{
		"audit-0000000000000005.jsonl",
		"audit-0000000000000006.jsonl",
		"audit-0000000000000007.jsonl",
	}
	if strings.Join(gotArchives, ",") != strings.Join(wantArchives, ",") {
		t.Fatalf("archives after rotation = %v, want %v", gotArchives, wantArchives)
	}
	// Active segment holds record 8 ('h'); total retained = 3 archives + 1 active.
	records := readAuditEvents(t, dir)
	if len(records) != 4 || records[0].Reason != "e" || records[3].Reason != "h" {
		t.Fatalf("retained records = %+v, want e..h", records)
	}

	// Restart with a tighter archive cap prunes on open and continues counter at 8.
	next, err := dataplane.OpenAuditLog(dir, dataplane.AuditOptions{
		MaxBytes:    1,
		MaxArchives: 1,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := listAuditArchives(t, dir); len(got) != 1 || got[0] != "audit-0000000000000007.jsonl" {
		t.Fatalf("archives after startup prune = %v, want [audit-0000000000000007.jsonl]", got)
	}
	if err = next.Record(egresstypes.AuditEvent{
		Action: "inject",
		Reason: "i",
	}); err != nil {
		t.Fatal(err)
	}
	if err = next.Close(); err != nil {
		t.Fatal(err)
	}
	if got := listAuditArchives(t, dir); len(got) != 1 || got[0] != "audit-0000000000000008.jsonl" {
		t.Fatalf("archives after post-restart rotation = %v, want [audit-0000000000000008.jsonl]", got)
	}
}

func TestAuditLogPrunesByMaxAgeWhileRetainingNewestArchive(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	// Seed three rotated archives at -90m, -40m, and -10m on disk.
	ages := []struct {
		name string
		age  time.Duration
	}{
		{"audit-0000000000000001.jsonl", 90 * time.Minute},
		{"audit-0000000000000002.jsonl", 40 * time.Minute},
		{"audit-0000000000000003.jsonl", 10 * time.Minute},
	}
	for _, a := range ages {
		p := filepath.Join(dir, a.name)
		if err := os.WriteFile(p, []byte(`{"action":"inject"}`+"\n"), 0o400); err != nil {
			t.Fatal(err)
		}
		ts := now.Add(-a.age)
		if err := os.Chtimes(p, ts, ts); err != nil {
			t.Fatal(err)
		}
	}

	// OpenAuditLog prunes archive 1 (>1h old) on startup and retains archives 2 and 3.
	log, err := dataplane.OpenAuditLog(dir, dataplane.AuditOptions{
		MaxBytes:    1,
		MaxArchives: 10,
		MaxAge:      time.Hour,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = log.Close()
	}()
	wantMid := []string{"audit-0000000000000002.jsonl", "audit-0000000000000003.jsonl"}
	if got := listAuditArchives(t, dir); strings.Join(got, ",") != strings.Join(wantMid, ",") {
		t.Fatalf("archives after startup age prune = %v, want %v", got, wantMid)
	}

	// PruneAt far in the future removes archive 2 but keeps newest archive 3
	// so restart counter continuity is never broken.
	if err = log.PruneAt(now.Add(24 * time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := listAuditArchives(t, dir); len(got) != 1 || got[0] != "audit-0000000000000003.jsonl" {
		t.Fatalf("archives after full age prune = %v, want [audit-0000000000000003.jsonl]", got)
	}
}

func listAuditArchives(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var archives []string
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "audit-") && strings.HasSuffix(name, ".jsonl") {
			archives = append(archives, name)
		}
	}
	sort.Strings(archives)
	return archives
}

func readAuditEvents(t *testing.T, dir string) []egresstypes.AuditEvent {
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
	var out []egresstypes.AuditEvent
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
			var event egresstypes.AuditEvent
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
