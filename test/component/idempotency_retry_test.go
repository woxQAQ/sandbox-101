package component_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestIdempotencyUncertainOutcomePreservesKeyAndForbidsRetry(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := cp.HTTPHandler()
	body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"policy":{"mode":"none"}}`, harness.DefaultImage)

	var bootCalls atomic.Int32
	var failBoot atomic.Bool
	failBoot.Store(true)
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "boot" {
			bootCalls.Add(1)
			if failBoot.Load() {
				return errs.Uncertain(errors.New("vmm start unconfirmed"), "test.boot_uncertain")
			}
		}
		return nil
	}

	// First attempt hits Uncertain -> 503 result_unknown with Should-Retry: false.
	first := callClaimWithHeaders(handler, "idem-uncertain", body)
	assertAPIErrorResponse(t, first, wantAPIError{
		status:      http.StatusServiceUnavailable,
		code:        types.CodeUnknown,
		shouldRetry: "false",
	})

	// Even after the underlying failure clears, replaying the same Idempotency-Key
	// must NOT bypass deduplication or boot another VM.
	failBoot.Store(false)
	replay := callClaimWithHeaders(handler, "idem-uncertain", body)
	assertAPIErrorResponse(t, replay, wantAPIError{
		status:      http.StatusServiceUnavailable,
		code:        types.CodeUnknown,
		shouldRetry: "false",
	})
	if bootCalls.Load() != 1 {
		t.Fatalf("bootCalls = %d, want 1 (outcome_unknown must block re-execution)", bootCalls.Load())
	}

	// Reusing the same key with different parameters still returns 409 conflict + Should-Retry: false.
	mismatch := callClaimWithHeaders(handler, "idem-uncertain", strings.Replace(body, "60", "61", 1))
	assertAPIErrorResponse(t, mismatch, wantAPIError{
		status:      http.StatusConflict,
		code:        types.CodeConflict,
		shouldRetry: "false",
	})
}

func TestImagePullCancellationReleasesClaimKey(t *testing.T) {
	t.Parallel()
	parent, shutdown := context.WithCancel(t.Context())
	defer shutdown()
	cp := harness.OpenControlPlane(t, func(opts *application.Options) {
		opts.Context = parent
	})
	handler := cp.HTTPHandler()
	shutdown()

	const body = `{"image":"127.0.0.1/guest:v1",` + claimShapeJSON + `}`
	// A retained outcome_unknown would forbid the second attempt.
	for range 2 {
		assertAPIErrorResponse(t, callClaimWithHeaders(handler, "cancel-pull", body), wantAPIError{
			status:      http.StatusServiceUnavailable,
			code:        types.CodeUnavailable,
			shouldRetry: "true",
			retryAfter:  "1",
		})
	}
	cp.Reopen(t, func(opts *application.Options) {
		opts.Context = t.Context()
	})
	assertAPIErrorResponse(t, callClaimWithHeaders(cp.HTTPHandler(), "cancel-pull", body), wantAPIError{
		status:      http.StatusUnprocessableEntity,
		code:        types.CodeIncompatible,
		shouldRetry: "false",
	})
}

func TestRegistryPolicyDenialReleasesClaimKey(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := cp.HTTPHandler()
	const key = "registry-policy"
	for _, host := range []string{"127.0.0.1", "10.0.0.1", "169.254.169.254", "[::1]"} {
		body := fmt.Sprintf(`{"image":"%s/guest:v1",`+claimShapeJSON+`}`, host)
		assertAPIErrorResponse(t, callClaimWithHeaders(handler, key, body), wantAPIError{
			status:      http.StatusUnprocessableEntity,
			code:        types.CodeIncompatible,
			shouldRetry: "false",
		})
	}
	body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`}`, harness.DefaultImage)
	if got := callClaimWithHeaders(handler, key, body); got.Code != http.StatusCreated {
		t.Fatalf("corrected claim with same key: %d %s", got.Code, got.Body)
	}
}

func TestIdempotencyZeroSideEffectFailureReleasesKeyForRetry(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	if _, err := cp.App.Tenants.PutTenant(t.Context(), cp.Root, types.Tenant{
		ID:            "tenant",
		Token:         harness.TenantToken,
		MaxSandboxes:  1,
		MaxStorageMiB: 1024,
	}); err != nil {
		t.Fatal(err)
	}
	handler := cp.HTTPHandler()
	body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"policy":{"mode":"none"}}`, harness.DefaultImage)

	// Fill the single quota slot.
	holder := mustClaimHTTP(t, handler, harness.TenantToken, body)

	// Second claim fails pre-effect quota check -> 429 with Should-Retry: true, key released.
	exhausted := callClaimWithHeaders(handler, "idem-quota", body)
	assertAPIErrorResponse(t, exhausted, wantAPIError{
		status:      http.StatusTooManyRequests,
		code:        types.CodeExhausted,
		shouldRetry: "true",
		retryAfter:  "1",
	})

	// Release the first sandbox and retry with the exact same Idempotency-Key.
	if _, err := cp.App.Sandbox.Release(t.Context(), cp.Tenant, "", holder.Sandbox.ID, time.Time{}); err != nil {
		t.Fatal(err)
	}

	retried := callClaimWithHeaders(handler, "idem-quota", body)
	if retried.Code != http.StatusCreated {
		t.Fatalf("retry after zero-side-effect 429 returned %d (%s), want 201", retried.Code, retried.Body.String())
	}
}

func TestIdempotencyInFlightConcurrentReturns409ShouldRetryTrue(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := cp.HTTPHandler()
	body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"policy":{"mode":"none"}}`, harness.DefaultImage)

	entered := make(chan struct{})
	release := make(chan struct{})
	cp.Backend.Before = func(op string, _ hosttypes.Resource) error {
		if op == "boot" {
			close(entered)
			<-release
		}
		return nil
	}

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- callClaimWithHeaders(handler, "idem-inflight", body)
	}()

	<-entered

	// Concurrent request with identical key & payload must immediately receive 409 + Should-Retry: true.
	inflight := callClaimWithHeaders(handler, "idem-inflight", body)
	assertAPIErrorResponse(t, inflight, wantAPIError{
		status:      http.StatusConflict,
		code:        types.CodeConflict,
		shouldRetry: "true",
		retryAfter:  "1",
	})

	close(release)
	firstResp := <-firstDone
	if firstResp.Code != http.StatusCreated {
		t.Fatalf("first claim returned %d (%s), want 201", firstResp.Code, firstResp.Body.String())
	}
	var first, replayed types.SandboxDelivery
	if err := json.Unmarshal(firstResp.Body.Bytes(), &first); err != nil {
		t.Fatal(err)
	}
	replayResp := callClaimWithHeaders(handler, "idem-inflight", body)
	if replayResp.Code != http.StatusCreated {
		t.Fatalf("completed replay returned %d (%s), want 201", replayResp.Code, replayResp.Body.String())
	}
	if err := json.Unmarshal(replayResp.Body.Bytes(), &replayed); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, replayed) {
		t.Fatalf("completed replay diverged: %+v vs %+v", replayed, first)
	}
}

func TestForkIdempotencyReplaysAfterSourcePolicyChanges(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := cp.HTTPHandler()
	claimBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"policy":{"mode":"none"}}`, harness.DefaultImage)

	source := mustClaimHTTP(t, handler, harness.TenantToken, claimBody)

	forkReq := func(key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/sandboxes/"+source.Sandbox.ID+"/fork", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+harness.TenantToken)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w
	}

	first := forkReq("idem-fork-policy", `{"count":1}`)
	if first.Code != http.StatusCreated {
		t.Fatalf("first fork returned %d (%s), want 201", first.Code, first.Body.String())
	}

	// Mutating the source sandbox's policy after Fork succeeds must not break an
	// identical client retry using the same Idempotency-Key.
	if _, err := cp.App.Sandbox.Configure(t.Context(), cp.Tenant, "", source.Sandbox.ID, types.ConfigureSandboxRequest{
		Policy: types.Policy{
			Mode: types.PolicyModeProxy,
		},
	}); err != nil {
		t.Fatal(err)
	}

	replayed := forkReq("idem-fork-policy", `{"count":1}`)
	if replayed.Code != http.StatusCreated {
		t.Fatalf("replayed fork returned %d (%s), want 201", replayed.Code, replayed.Body.String())
	}
	if replayed.Body.String() != first.Body.String() {
		t.Fatalf("replayed fork body diverged:\ngot:  %s\nwant: %s", replayed.Body.String(), first.Body.String())
	}

	// Changing the client's explicit request payload under the same key still conflicts.
	changed := forkReq("idem-fork-policy", `{"count":2}`)
	assertAPIErrorResponse(t, changed, wantAPIError{
		status:      http.StatusConflict,
		code:        types.CodeConflict,
		shouldRetry: "false",
	})
}

type wantAPIError struct {
	status      int
	code        string
	shouldRetry string
	retryAfter  string
}

func callClaimWithHeaders(handler http.Handler, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/claim", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+harness.RootToken)
	req.Header.Set("X-Tenant-ID", "tenant")
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func assertAPIErrorResponse(t *testing.T, rec *httptest.ResponseRecorder, want wantAPIError) {
	t.Helper()
	if rec.Code != want.status {
		t.Fatalf("HTTP status = %d (%s), want %d", rec.Code, rec.Body.String(), want.status)
	}
	var payload types.APIError
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode error JSON: %v (%s)", err, rec.Body.String())
	}
	if payload.Code != want.code {
		t.Fatalf("error code = %q, want %q (body=%s)", payload.Code, want.code, rec.Body.String())
	}
	if got := rec.Header().Get(types.HeaderShouldRetry); got != want.shouldRetry {
		t.Fatalf("%s = %q, want %q", types.HeaderShouldRetry, got, want.shouldRetry)
	}
	if got := rec.Header().Get("Retry-After"); got != want.retryAfter {
		t.Fatalf("Retry-After = %q, want %q", got, want.retryAfter)
	}
}
