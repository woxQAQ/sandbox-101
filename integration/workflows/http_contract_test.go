package workflows_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/api"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/testutil"
	"github.com/woxQAQ/haven/sdk"
	"github.com/woxQAQ/haven/types"
)

func TestHavenHTTPContractAndIdempotency(t *testing.T) {
	testutil.ParallelLifecycle(t)
	service, _, _, _ := testapp.SandboxFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const rootToken = "fixture-root-token"
	const tenantToken = "contract-tenant-token"
	if _, err := service.Tenants.PutTenant(ctx, auth.Principal{
		Root:     true,
		TenantID: "root",
	}, types.Tenant{
		ID:            "tenant",
		Token:         tenantToken,
		MaxSandboxes:  4,
		MaxStorageMiB: 512,
	}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.New(api.Services{
		Authentication:   service.Authentication,
		Catalog:          service.Catalog,
		OperationMonitor: service.OperationMonitor,
		OperationViews:   service.OperationViews,
		Tenants:          service.Tenants,
		CommandAdmission: service.CommandAdmission,
		Dataplane:        service.Dataplane,
		Node:             service.Node,
		Credentials:      service.Credentials,
	}))
	defer server.Close()
	endpoint := server.URL
	tenantClient := sdk.New(endpoint, tenantToken)
	initialClaim, err := tenantClient.Claim(ctx, "initial-sandbox", types.Command{
		Image: testfixture.ColdImage,
		Shape: testfixture.ColdShape,
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if err != nil || initialClaim.Sandbox == nil {
		t.Fatalf("initial claim failed: %+v, %v", initialClaim, err)
	}
	firstID := initialClaim.Sandbox.ID
	scopedToken := initialClaim.Tokens[firstID]

	for _, path := range []string{
		"/v1/sandboxes",
		"/v1/unknown",
	} {
		payload := controlHTTP(t, endpoint, contractRequest{
			Method: "GET",
			Path:   path,
		}, http.StatusNotFound)
		requireErrorCode(t, payload, types.CodeNotFound)
	}
	methodFailure := controlHTTP(t, endpoint, contractRequest{
		Method: "PUT",
		Path:   "/v1/sandboxes",
		Token:  tenantToken,
	}, http.StatusMethodNotAllowed)
	requireErrorCode(t, methodFailure, types.CodeInvalid)
	upgradeFailure := controlHTTP(t, endpoint, contractRequest{
		Method: "GET",
		Path:   "/v1/sandboxes/" + firstID + "/connect",
		Token:  scopedToken,
	}, http.StatusUpgradeRequired)
	requireErrorCode(t, upgradeFailure, types.CodeInvalid)
	metricsFailure := controlHTTP(t, endpoint, contractRequest{
		Method: "GET",
		Path:   "/metrics",
		Token:  tenantToken,
	}, http.StatusNotFound)
	requireErrorCode(t, metricsFailure, types.CodeNotFound)
	listConflict := controlHTTP(t, endpoint, contractRequest{
		Method: "GET",
		Path:   "/v1/sandboxes",
		Token:  scopedToken,
	}, http.StatusConflict)
	requireErrorCode(t, listConflict, types.CodeConflict)
	scopedHidden := controlHTTP(t, endpoint, contractRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + firstID + "/checkpoint",
		Token:  scopedToken,
		Key:    "scoped-forbidden",
		Body:   []byte(`{}`),
	}, http.StatusNotFound)
	requireErrorCode(t, scopedHidden, types.CodeNotFound)

	command := []byte(fmt.Sprintf(`{"image":%q,"shape":{"vcpus":1,"memory_mib":128,"disk_mib":64},"policy":{"mode":"none"}}`, testfixture.ColdImage))
	missingKey := controlHTTP(t, endpoint, contractRequest{
		Method: "POST",
		Path:   "/v1/sandboxes",
		Token:  tenantToken,
		Body:   command,
	}, http.StatusBadRequest)
	requireErrorCode(t, missingKey, types.CodeInvalid)
	missingCheckpoint := controlHTTP(t, endpoint, contractRequest{
		Method: "DELETE",
		Path:   "/v1/checkpoints/missing",
		Token:  tenantToken,
		Key:    "missing-checkpoint",
	}, http.StatusNotFound)
	requireErrorCode(t, missingCheckpoint, types.CodeNotFound)
	trailing := controlHTTP(t, endpoint, contractRequest{
		Method: "POST",
		Path:   "/v1/sandboxes",
		Token:  tenantToken,
		Key:    "trailing",
		Body:   []byte(`{} {}`),
	}, http.StatusBadRequest)
	requireErrorCode(t, trailing, types.CodeInvalid)
	unknownField := controlHTTP(t, endpoint, contractRequest{
		Method: "POST",
		Path:   "/v1/sandboxes",
		Token:  tenantToken,
		Key:    "unknown-field",
		Body:   []byte(`{"observed_generation":"private"}`),
	}, http.StatusBadRequest)
	requireErrorCode(t, unknownField, types.CodeInvalid)

	payload := controlHTTP(t, endpoint, contractRequest{
		Method: "POST",
		Path:   "/v1/sandboxes",
		Token:  tenantToken,
		Key:    "http-claim",
		Body:   command,
		Prefer: "respond-async",
	}, http.StatusAccepted)
	var acceptedRecord types.Operation
	if err := json.Unmarshal(payload, &acceptedRecord); err != nil {
		t.Fatal(err)
	}
	if acceptedRecord.ID == "" || acceptedRecord.Command.Action != "claim" || acceptedRecord.CreatedAt.IsZero() {
		t.Fatal("async response lost the public operation schema", acceptedRecord)
	}
	if _, err := service.OperationMonitor.Wait(ctx, auth.Principal{
		TenantID: "tenant",
	}, acceptedRecord.ID); err != nil {
		t.Fatal(err)
	}
	acceptedRecord, err = tenantClient.Operation(ctx, acceptedRecord.ID)
	if err != nil {
		t.Fatal(err)
	}
	if acceptedRecord.Status != "succeeded" || acceptedRecord.Result.Sandbox == nil || acceptedRecord.Result.Sandbox.TTLSeconds != 300 || acceptedRecord.FinishedAt.IsZero() {
		t.Fatal(acceptedRecord)
	}
	replay, err := tenantClient.Claim(ctx, "http-claim", types.Command{
		Image: testfixture.ColdImage,
		Shape: testfixture.ColdShape,
		Policy: types.Policy{
			Mode: "none",
		},
	})
	if err != nil || replay.OperationID != acceptedRecord.ID {
		t.Fatal(replay, err)
	}
	expected, _ := json.Marshal(acceptedRecord.Result)
	actual, _ := json.Marshal(replay)
	if !bytes.Equal(expected, actual) {
		t.Fatal("retry changed the successful public result")
	}
	idemConflict := controlHTTP(t, endpoint, contractRequest{
		Method: "POST",
		Path:   "/v1/sandboxes",
		Token:  tenantToken,
		Key:    "http-claim",
		Body:   []byte(fmt.Sprintf(`{"image":%q,"shape":{"vcpus":1,"memory_mib":128,"disk_mib":64},"ttl_seconds":301,"policy":{"mode":"none"}}`, testfixture.ColdImage)),
	}, http.StatusConflict)
	requireErrorCode(t, idemConflict, types.CodeConflict)
	hiddenClaimOp := controlHTTP(t, endpoint, contractRequest{
		Method: "GET",
		Path:   "/v1/operations/" + acceptedRecord.ID,
		Token:  acceptedRecord.Result.Tokens[acceptedRecord.Result.Sandbox.ID],
	}, http.StatusNotFound)
	requireErrorCode(t, hiddenClaimOp, types.CodeNotFound)

	root := sdk.New(endpoint, rootToken)
	if value, err := root.Operation(ctx, acceptedRecord.ID); err != nil || value.ID != acceptedRecord.ID {
		t.Fatal("administrator cannot read a tenant operation", value, err)
	}
	foreign, err := root.PutTenant(ctx, types.Tenant{
		ID:            "foreign",
		MaxSandboxes:  1,
		MaxStorageMiB: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"/v1/sandboxes/" + acceptedRecord.Result.Sandbox.ID,
		"/v1/sandboxes/missing",
	} {
		hidden := controlHTTP(t, endpoint, contractRequest{
			Method: "GET",
			Path:   path,
			Token:  foreign.Token,
		}, http.StatusNotFound)
		requireErrorCode(t, hidden, types.CodeNotFound)
	}

	oldDeadline := acceptedRecord.Result.Sandbox.Deadline
	renewed, err := tenantClient.Change(ctx, acceptedRecord.Result.Sandbox.ID, "renew-before-release", types.Command{
		Action:     "renew",
		TTLSeconds: 120,
	})
	if err != nil || renewed.Sandbox == nil || renewed.Sandbox.Deadline.Equal(oldDeadline) {
		t.Fatal("lease did not change", renewed, err)
	}
	_, err = tenantClient.Change(ctx, acceptedRecord.Result.Sandbox.ID, "stale-release", types.Command{
		Action:        "release",
		LeaseDeadline: oldDeadline,
	})
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict || apiErr.Code != types.CodeConflict {
		t.Fatalf("release with the previous deadline returned %v, want 409 conflict APIError", err)
	}
	current, err := tenantClient.Get(ctx, acceptedRecord.Result.Sandbox.ID)
	if err != nil || current.State != "running" || !current.Deadline.Equal(renewed.Sandbox.Deadline) {
		t.Fatal("stale release changed renewed sandbox", current, err)
	}

	// A bodyless release and its SDK replay describe the same intent. Adding a
	// deadline to the replay must change the command identity.
	message := contractRequest{
		Method: http.MethodDelete,
		Path:   "/v1/sandboxes/" + firstID,
		Token:  tenantClient.Token,
		Key:    "bodyless-release",
	}
	controlHTTP(t, endpoint, message, http.StatusOK)
	if replay, err := tenantClient.Change(ctx, firstID, "bodyless-release", types.Command{
		Action: "release",
	}); err != nil || replay.Sandbox == nil || replay.Sandbox.State != "terminated" {
		t.Fatal("bodyless release replay", replay, err)
	}
	message.Body = []byte(`{"lease_deadline":"2020-01-01T00:00:00Z"}`)
	releaseConflict := controlHTTP(t, endpoint, message, http.StatusConflict)
	requireErrorCode(t, releaseConflict, types.CodeConflict)

	scopedClient := sdk.New(endpoint, acceptedRecord.Result.Tokens[acceptedRecord.Result.Sandbox.ID])
	released, err := scopedClient.Change(ctx, acceptedRecord.Result.Sandbox.ID, "self-release", types.Command{
		Action: "release",
	})
	if err != nil || released.Sandbox == nil || released.Sandbox.State != "terminated" || released.Tokens != nil {
		t.Fatal(released, err)
	}
	if terminal, err := scopedClient.Operation(ctx, released.OperationID); err != nil || terminal.Status != "succeeded" {
		t.Fatal("retired capability lost its own release result", terminal, err)
	}
	retiredGet := controlHTTP(t, endpoint, contractRequest{
		Method: "GET",
		Path:   "/v1/sandboxes/" + acceptedRecord.Result.Sandbox.ID,
		Token:  scopedClient.Token,
	}, http.StatusNotFound)
	requireErrorCode(t, retiredGet, types.CodeNotFound)
}

func requireErrorCode(t *testing.T, payload []byte, code string) {
	t.Helper()
	var failure types.APIError
	if err := json.Unmarshal(payload, &failure); err != nil {
		t.Fatal(err)
	}
	if failure.Code != code || failure.Message == "" {
		t.Fatalf("got %s, want error code %q", payload, code)
	}
}

type contractRequest struct {
	Method string
	Path   string
	Token  string
	Key    string
	Body   []byte
	Prefer string
}

func controlHTTP(t *testing.T, endpoint string, message contractRequest, status int) []byte {
	t.Helper()
	method, path, token, key, body := message.Method, message.Path, message.Token, message.Key, message.Body
	request, err := http.NewRequest(method, endpoint+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	if message.Prefer != "" {
		request.Header.Set("Prefer", message.Prefer)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = response.Body.Close()
	}()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != status {
		t.Fatalf("%s %s: HTTP %d, wanted %d: %s", method, path, response.StatusCode, status, payload)
	}
	if response.Header.Get("Cache-Control") != "no-store" {
		t.Fatal("control response may be cached")
	}
	return payload
}
