package component_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/unixsock"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestManagementPeerAuthAndSynchronousActions(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := api.NewManagement(api.ManagementServices{
		Node:    cp.App.Node,
		Images:  cp.App.Images,
		GC:      cp.App.GC,
		Sandbox: cp.App.Sandbox,
	})

	// Request without local peer credentials is rejected with 403 Forbidden.
	unauthReq := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
	unauthW := httptest.NewRecorder()
	handler.ServeHTTP(unauthW, unauthReq)
	if unauthW.Code != http.StatusForbidden {
		t.Fatalf("unauthenticated management GET /v1/status returned %d, want 403", unauthW.Code)
	}

	peer := adminPeer(t)

	// Authenticated peer can inspect status and run synchronous GC.
	statusReq := httptest.NewRequestWithContext(peer, http.MethodGet, "/v1/status", nil)
	statusW := httptest.NewRecorder()
	handler.ServeHTTP(statusW, statusReq)
	if statusW.Code != http.StatusOK {
		t.Fatalf("GET /v1/status returned %d, want 200", statusW.Code)
	}
	var status types.NodeStatus
	if err := json.Unmarshal(statusW.Body.Bytes(), &status); err != nil || status.Draining {
		t.Fatalf("unexpected status: %+v, %v", status, err)
	}

	gcBody := store.MarshalDoc(types.ManagementRequest{
		Action: types.ManagementActionGC,
		GC: &types.GCOptions{
			DryRun: true,
		},
	})
	gcReq := httptest.NewRequestWithContext(peer, http.MethodPost, "/v1/manage", bytes.NewReader(gcBody))
	gcW := httptest.NewRecorder()
	handler.ServeHTTP(gcW, gcReq)
	if gcW.Code != http.StatusOK {
		t.Fatalf("POST /v1/manage gc returned %d (%s), want 200", gcW.Code, gcW.Body.String())
	}
	var gcResp types.ManagementResponse
	if err := json.Unmarshal(gcW.Body.Bytes(), &gcResp); err != nil || gcResp.GC == nil || !gcResp.GC.DryRun {
		t.Fatalf("unexpected gc response: %+v, %v", gcResp, err)
	}

	// Invalid OCI layout fails synchronously with 422 Incompatible (not 200).
	badImport := store.MarshalDoc(types.ManagementRequest{
		Action: types.ManagementActionImport,
		Import: &types.ImageImport{
			Layout: filepath.Join(t.TempDir(), "missing-oci"),
			Digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000",
		},
	})
	impReq := httptest.NewRequestWithContext(peer, http.MethodPost, "/v1/manage", bytes.NewReader(badImport))
	impW := httptest.NewRecorder()
	handler.ServeHTTP(impW, impReq)
	if impW.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad import returned %d (%s), want 422", impW.Code, impW.Body.String())
	}

	// Quarantine management actions over local UDS: list, inspect, conflict on live, force purge.
	sb := claimNoneSandbox(t, cp, cp.Tenant, "mgmt-q")
	if err := store.WithWriteTx(t.Context(), cp.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(t.Context(), `UPDATE vms SET network_policy=? WHERE id=?`, []byte("{bad"), sb.VMID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	app := cp.Reopen(t, nil)
	handler = api.NewManagement(api.ManagementServices{
		Node:    app.Node,
		Images:  app.Images,
		GC:      app.GC,
		Sandbox: app.Sandbox,
	})

	postManage := func(req types.ManagementRequest) *httptest.ResponseRecorder {
		body := store.MarshalDoc(req)
		httpReq := httptest.NewRequestWithContext(peer, http.MethodPost, "/v1/manage", bytes.NewReader(body))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httpReq)
		return w
	}

	statusW2 := httptest.NewRecorder()
	handler.ServeHTTP(statusW2, httptest.NewRequestWithContext(peer, http.MethodGet, "/v1/status", nil))
	var qStatus types.NodeStatus
	if err := json.Unmarshal(statusW2.Body.Bytes(), &qStatus); err != nil || qStatus.QuarantinedSandboxes != 1 || qStatus.QuarantinedVMs != 1 {
		t.Fatalf("GET /v1/status with quarantined objects = %+v, %v", qStatus, err)
	}

	listW := postManage(types.ManagementRequest{
		Action: types.ManagementActionQuarantine,
		Quarantine: &types.QuarantineOptions{
			Op: types.QuarantineOpList,
		},
	})
	if listW.Code != http.StatusOK {
		t.Fatalf("quarantine list returned %d (%s), want 200", listW.Code, listW.Body.String())
	}
	var listResp types.ManagementResponse
	if err := json.Unmarshal(listW.Body.Bytes(), &listResp); err != nil || listResp.Quarantine == nil || len(listResp.Quarantine.Items) != 2 {
		t.Fatalf("unexpected quarantine list response: %+v, %v", listResp, err)
	}

	conflictW := postManage(types.ManagementRequest{
		Action: types.ManagementActionQuarantine,
		Quarantine: &types.QuarantineOptions{
			Op:   types.QuarantineOpPurge,
			Kind: types.QuarantineKindVM,
			ID:   sb.VMID,
		},
	})
	if conflictW.Code != http.StatusConflict {
		t.Fatalf("non-forced live purge returned %d (%s), want 409", conflictW.Code, conflictW.Body.String())
	}

	purgeW := postManage(types.ManagementRequest{
		Action: types.ManagementActionQuarantine,
		Quarantine: &types.QuarantineOptions{
			Op:    types.QuarantineOpPurge,
			Kind:  types.QuarantineKindVM,
			ID:    sb.VMID,
			Force: true,
		},
	})
	if purgeW.Code != http.StatusOK {
		t.Fatalf("forced purge returned %d (%s), want 200", purgeW.Code, purgeW.Body.String())
	}
	var purgeResp types.ManagementResponse
	if err := json.Unmarshal(purgeW.Body.Bytes(), &purgeResp); err != nil || purgeResp.Quarantine == nil || purgeResp.Quarantine.Purged == nil || purgeResp.Quarantine.Purged.TerminatedSandboxID != sb.ID {
		t.Fatalf("unexpected purge response: %+v, %v", purgeResp, err)
	}

	// Mutually exclusive option payloads are rejected with 400.
	badMixW := postManage(types.ManagementRequest{
		Action: types.ManagementActionQuarantine,
		GC:     &types.GCOptions{},
		Quarantine: &types.QuarantineOptions{
			Op: types.QuarantineOpList,
		},
	})
	if badMixW.Code != http.StatusBadRequest {
		t.Fatalf("mixed manage options returned %d, want 400", badMixW.Code)
	}
}

func adminPeer(t *testing.T) context.Context {
	t.Helper()
	listener, err := unixsock.ListenPrivate(filepath.Join(t.TempDir(), "manage.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = listener.Close()
	}()
	client, err := net.Dial("unix", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = client.Close()
	}()
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = conn.Close()
	}()
	return api.LocalPeerContext(t.Context(), conn)
}
