package auth_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/credentials"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testfixture"
)

func TestSandboxTokenAuthenticatesByDigest(t *testing.T) {
	state := testfixture.OpenState(t)
	db := state.Database()
	authenticator := auth.NewAuthentication("", tenant.New(db), sandbox.NewCapabilityLookup(db))
	const tenantID = "tenant"
	const id = "sandbox"
	if _, err := db.Exec(`INSERT INTO sandboxes(id,tenant,state,image,vcpus,memory_mib,disk_mib,creation_epoch,created_at,provision_source,last_error,vm_id,instance,snapshot_id) VALUES(?,?,'running','sha256:fixture',1,128,64,'epoch','2026-01-01T00:00:00Z','cold','','vm','instance','')`, id, tenantID); err != nil {
		t.Fatal(err)
	}
	credStore := credentials.NewStore(state.Directory())
	token, err := credStore.EnsureSandboxToken(id, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE sandboxes SET token_digest=? WHERE id=?", credentials.TokenDigest(token), id); err != nil {
		t.Fatal(err)
	}
	principal, err := authenticator.Authenticate(context.Background(), token)
	if err != nil || principal != (auth.Principal{
		TenantID:  tenantID,
		SandboxID: id,
	}) {
		t.Fatalf("sandbox identity lookup returned %+v, %v", principal, err)
	}
	// A terminated sandbox only answers retired history lookups.
	if _, err = db.Exec("UPDATE sandboxes SET state='terminated' WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	if _, err = authenticator.Authenticate(context.Background(), token); !errors.Is(err, sql.ErrNoRows) && err == nil {
		t.Fatal("ordinary authentication accepted a retired capability", err)
	}
	if principal, err = authenticator.AuthenticateOperation(context.Background(), token); err != nil || principal.SandboxID != id {
		t.Fatalf("retired lookup rejected history access: %+v, %v", principal, err)
	}
	// A replaced credential file is manual recovery for delivery, never a
	// silently accepted value.
	if err = os.Remove(filepath.Join(state.Directory(), "credentials", "sandboxes", id)); err != nil {
		t.Fatal(err)
	}
	if _, err = credStore.EnsureSandboxToken(id, credentials.TokenDigest(token)); err == nil {
		t.Fatal("missing committed token invented a replacement")
	}
	if recreated, err := credStore.EnsureSandboxToken(id, ""); err != nil || recreated == "" {
		t.Fatalf("uncommitted credential file regeneration failed: %q, %v", recreated, err)
	}
}
