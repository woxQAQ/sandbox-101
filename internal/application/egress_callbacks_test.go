package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/dataplane"
	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testutil"
)

func TestHavenEgressFactoryUsesOwnedCallbacks(t *testing.T) {
	testutil.ParallelLifecycle(t)
	var host application.EgressCallbacks
	service, _ := testapp.ColdServiceWithOptions(t, application.Options{
		EgressFactory: func(callbacks application.EgressCallbacks) (application.Egress, string, error) {
			host = callbacks
			if host.Audit == nil || host.PrepareProxySocket == nil || host.RecoverStaleSocket == nil || host.BindVerifiedDirect == nil {
				return nil, "", fmt.Errorf("egress host callback missing")
			}
			return nil, "", host.Audit(egress.AuditEvent{
				Action: "fixture-factory",
			})
		},
	}, nil)
	ctx := context.Background()
	raw, err := os.ReadFile(filepath.Join(service.State.Directory(), "audit", dataplane.AuditActiveName))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var first egress.AuditEvent
	if len(lines) != 1 || json.Unmarshal([]byte(lines[0]), &first) != nil || first.Action != "fixture-factory" {
		t.Fatalf("factory callback did not commit its audit before startup: %q", string(raw))
	}
	if err := host.Audit(egress.AuditEvent{
		Action: "fixture-bound",
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := host.Audit(egress.AuditEvent{
		Action: "fixture-closed",
	}); !errors.Is(err, errs.ErrConflict) {
		t.Fatal("retained callback bypassed the shared closing barrier", err)
	}
	if _, err := application.InspectState(service.State.Directory()); err != nil {
		t.Fatal("factory audit did not preserve the authenticated store", err)
	}
}
