package backup_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/store/backup"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/store/sqlite"
)

func TestBackupRoundTripAndExcludesNodePrivateNamespaces(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	state, err := sqlite.Open(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	creds := state.Credentials()
	if _, err := creds.EnsureSandboxToken("sb-1", ""); err != nil {
		t.Fatal(err)
	}
	if err := creds.WriteFile("pki", "root.key", []byte("fixture-root-key")); err != nil {
		t.Fatal(err)
	}
	if err := creds.WriteFile("preview", "keys.json", []byte(`{"current":"fixture"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := creds.WriteSecretVersion("tenant", map[string]credential.SecretEntry{
		"API_KEY": {
			Value:  "fixture-secret",
			Hosts:  []string{"api.example.com"},
			Header: "Authorization",
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}

	backupDir := filepath.Join(t.TempDir(), "backup")
	point, err := backup.Export(context.Background(), dir, backupDir, backup.Options{})
	if err != nil {
		t.Fatalf("backup.Export failed: %v", err)
	}
	for _, forbidden := range []string{"pki", "preview", "secrets"} {
		for rel := range point.Files {
			if strings.Contains(rel, forbidden) {
				t.Fatalf("offline backup exported private %s file: %s", forbidden, rel)
			}
		}
		if _, err := os.Stat(filepath.Join(backupDir, "credentials", forbidden)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("offline backup created credentials/%s directory: %v", forbidden, err)
		}
	}

	restoredDir := filepath.Join(t.TempDir(), "restored")
	if _, err := backup.Restore(context.Background(), restoredDir, backupDir, backup.Options{}); err != nil {
		t.Fatalf("backup.Restore failed: %v", err)
	}
	restored, err := sqlite.Open(restoredDir, false)
	if err != nil {
		t.Fatalf("sqlite.Open restored state failed: %v", err)
	}
	defer restored.Close()
	if _, err := restored.Credentials().ReadSandboxToken("sb-1"); err != nil {
		t.Fatalf("restored sandbox token missing: %v", err)
	}
}
