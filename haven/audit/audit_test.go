package audit_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/audit"
	"github.com/woxQAQ/haven/internal/errs"
)

type record struct {
	TenantID  string `json:"tenant_id"`
	SandboxID string `json:"sandbox_id"`
	Action    string `json:"action"`
}

func TestWriterAppendsDurablyAndRotates(t *testing.T) {
	dir := t.TempDir()
	writer, err := audit.Open(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if err = writer.Append(record{
			TenantID:  "tenant",
			SandboxID: "sandbox",
			Action:    "inject",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err = writer.Close(); err != nil {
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
		case entry.Name() == audit.ActiveName:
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
	records, err := audit.Read(dir, audit.Filter{
		TenantID: "tenant",
	})
	if err != nil || len(records) != 20 {
		t.Fatalf("reader lost records across archives: %d, %v", len(records), err)
	}
	filtered, err := audit.Read(dir, audit.Filter{
		SandboxID: "other",
	})
	if err != nil || len(filtered) != 0 {
		t.Fatalf("filter leaked records: %d, %v", len(filtered), err)
	}
}

func TestOpenRepairsUnfinishedTailAndRejectsCorruptRecords(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, audit.ActiveName)
	if err := os.WriteFile(active, []byte(`{"tenant_id":"tenant","action":"inject"}`+"\n"+`{"tenant_id":"ten`), 0o600); err != nil {
		t.Fatal(err)
	}
	writer, err := audit.Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.Append(record{
		TenantID: "tenant",
		Action:   "second",
	}); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	records, err := audit.Read(dir, audit.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 {
		t.Fatalf("tail repair lost or duplicated complete records: %d", len(records))
	}
	if records[0].Action != "inject" || records[1].Action != "second" {
		t.Fatalf("repair changed record order or content: %+v", records)
	}

	corrupt := filepath.Join(t.TempDir(), "audit")
	if err = os.MkdirAll(corrupt, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(corrupt, audit.ActiveName), []byte("not json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = audit.Open(corrupt, 1<<20); !errors.Is(err, errs.ErrManualRecovery) {
		t.Fatalf("corrupt complete record accepted: %v", err)
	}
}

func TestAppendFailsAfterCloseAndRotationSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	writer, err := audit.Open(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.Append(record{
		Action: "first",
	}); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err = writer.Append(record{
		Action: "second",
	}); !errors.Is(err, errs.ErrConflict) {
		t.Fatalf("closed writer accepted an append: %v", err)
	}
	// A restart with an existing archive must never reuse its name.
	next, err := audit.Open(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Append(record{
		Action: "after-restart",
	}); err != nil {
		t.Fatal(err)
	}
	if err = next.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, entry := range entries {
		if names[entry.Name()] {
			t.Fatalf("restart reused archive name %s", entry.Name())
		}
		names[entry.Name()] = true
	}
	records, err := audit.Read(dir, audit.Filter{})
	if err != nil || len(records) != 2 {
		t.Fatalf("restart lost records: %d, %v", len(records), err)
	}
}
