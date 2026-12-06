package component_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/woxQAQ/haven/internal/api"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/unixsock"
	"github.com/woxQAQ/haven/test/harness"
	"github.com/woxQAQ/haven/types"
)

func TestManagementPeerAuthAndSynchronousActions(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := api.NewManagement(api.ManagementServices{
		Node:   cp.App.Node,
		Images: cp.App.Images,
		GC:     cp.App.GC,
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
		GC:     &types.GCOptions{DryRun: true},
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
