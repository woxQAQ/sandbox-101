package store_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
)

func TestBackupExcludesNodePrivateCredentialNamespaces(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	state, err := store.Open(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	creds := state.Credentials()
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
	point, err := store.BackupState(context.Background(), dir, backupDir)
	if err != nil {
		t.Fatalf("BackupState failed: %v", err)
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
}
