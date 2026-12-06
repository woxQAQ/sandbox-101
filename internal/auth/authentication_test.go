package auth_test

import (
	"context"
	"errors"
	"testing"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/tenant"
	"github.com/woxQAQ/haven/internal/testfixture"
)

func TestSandboxTokenAuthenticatesByDigest(t *testing.T) {
	state := testfixture.OpenState(t)
	db := state.Database()
	authenticator := auth.NewAuthenticator("", tenant.NewRepository(db), sandbox.NewCapabilityLookup(db))
	const tenantID = "tenant"
	const id = "sandbox"
	if _, err := db.Exec(`INSERT INTO sandboxes(id,tenant,state,image,vcpus,memory_mib,disk_mib,creation_epoch,created_at,provision_source,last_error,vm_id,instance,snapshot_id) VALUES(?,?,'running','sha256:fixture',1,128,64,'epoch','2026-01-01T00:00:00Z','cold','','vm','instance','')`, id, tenantID); err != nil {
		t.Fatal(err)
	}
	credStore := store.NewCredentialStore(state.Directory())
	token, err := credStore.EnsureSandboxToken(id, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE sandboxes SET token_digest=? WHERE id=?", auth.TokenDigest(token), id); err != nil {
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
	if _, err = authenticator.Authenticate(context.Background(), token); !errors.Is(err, errs.ErrNotFound) {
		t.Fatalf("ordinary authentication for retired capability returned %v, want ErrNotFound", err)
	}
	if principal, err = authenticator.AuthenticateOperation(context.Background(), token); err != nil || principal.SandboxID != id {
		t.Fatalf("retired lookup rejected history access: %+v, %v", principal, err)
	}
}
