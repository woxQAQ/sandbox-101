package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

func TestTranslateErrorDomainAndStatusMapping(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name           string
		err            error
		wantStatus     int
		wantCode       string
		wantMsg        string
		wantRetry      retryability
		wantRetryAfter string
	}{
		{
			name:       "unauthenticated-collapses-to-not-found",
			err:        errs.Fail(auth.ErrUnauthenticated, "auth.authenticate"),
			wantStatus: http.StatusNotFound,
			wantCode:   types.CodeNotFound,
			wantMsg:    "not found",
			wantRetry:  retryForbidden,
		},
		{
			name:       "not-visible-collapses-to-not-found",
			err:        errs.Fail(auth.ErrNotVisible, "sandbox.authorize"),
			wantStatus: http.StatusNotFound,
			wantCode:   types.CodeNotFound,
			wantMsg:    "not found",
			wantRetry:  retryForbidden,
		},
		{
			name:       "forbidden",
			err:        errs.Fail(auth.ErrForbidden, "node.drain"),
			wantStatus: http.StatusForbidden,
			wantCode:   types.CodeForbidden,
			wantMsg:    "root access required",
			wantRetry:  retryForbidden,
		},
		{
			name:           "tenant-quota-exhausted",
			err:            errs.Fail(tenant.ErrQuotaExceeded, "tenant.check_budget"),
			wantStatus:     http.StatusTooManyRequests,
			wantCode:       types.CodeExhausted,
			wantMsg:        "admission capacity exhausted",
			wantRetry:      retryAllowed,
			wantRetryAfter: "1",
		},
		{
			name:           "draining-exhausted",
			err:            errs.Fail(syncutil.ErrDraining, "sandbox.claim"),
			wantStatus:     http.StatusTooManyRequests,
			wantCode:       types.CodeExhausted,
			wantMsg:        "admission capacity exhausted",
			wantRetry:      retryAllowed,
			wantRetryAfter: "1",
		},
		{
			name:           "idempotency-in-flight-conflict-is-retryable",
			err:            errs.Fail(sandbox.ErrIdempotencyInFlight, "sandbox.idempotency.in_flight"),
			wantStatus:     http.StatusConflict,
			wantCode:       types.CodeConflict,
			wantMsg:        "idempotent request already in flight",
			wantRetry:      retryAllowed,
			wantRetryAfter: "1",
		},
		{
			name:       "idempotency-outcome-unknown-forbids-retry",
			err:        errs.Fail(sandbox.ErrIdempotencyOutcomeUnknown, "sandbox.idempotency.outcome_unknown"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   types.CodeUnknown,
			wantMsg:    "idempotent request outcome unknown",
			wantRetry:  retryForbidden,
		},
		{
			name:       "closing-conflict",
			err:        errs.Fail(syncutil.ErrClosing, "sandbox.begin"),
			wantStatus: http.StatusConflict,
			wantCode:   types.CodeConflict,
			wantMsg:    "operation conflicts with current state",
			wantRetry:  retryForbidden,
		},
		{
			name:       "invalid-input-preserves-compile-time-message",
			err:        errs.Wrap(errs.InvalidInput("sandbox.claim", "claim requires image"), "api.claim"),
			wantStatus: http.StatusBadRequest,
			wantCode:   types.CodeInvalid,
			wantMsg:    "claim requires image",
			wantRetry:  retryForbidden,
		},
		{
			name:       "store-invalid-sanitized",
			err:        errs.Fail(credential.ErrInvalid, "credential.read_secret"),
			wantStatus: http.StatusBadRequest,
			wantCode:   types.CodeInvalid,
			wantMsg:    "invalid request",
			wantRetry:  retryForbidden,
		},
		{
			name:       "guest-warmup-failed-is-incompatible-not-500",
			err:        errs.Fail(hosttypes.ErrWarmupFailed, "guest.exec.nonzero_exit"),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   types.CodeIncompatible,
			wantMsg:    "incompatible resource",
			wantRetry:  retryForbidden,
		},
		{
			name:       "canceled-marked-incompatible-stays-503-uncertain",
			err:        errs.Mark(context.Canceled, image.ErrIncompatible, "image.import.read_plan"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   types.CodeUnknown,
			wantMsg:    "request canceled or timed out",
			wantRetry:  retryForbidden,
		},
		{
			name:       "uncertain-host-effect",
			err:        errs.Uncertain(errors.New("/var/lib/silo/secret-path"), "ch.inspect.vm_info"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   types.CodeUnknown,
			wantMsg:    "effect outcome unknown",
			wantRetry:  retryForbidden,
		},
		{
			name:           "temporary-host-effect",
			err:            errs.Temporary(errors.New("transient socket timeout"), "ch.inspect.vm_info"),
			wantStatus:     http.StatusServiceUnavailable,
			wantCode:       types.CodeUnavailable,
			wantMsg:        "temporary service failure",
			wantRetry:      retryAllowed,
			wantRetryAfter: "1",
		},
		{
			name:       "unknown-internal-sanitized",
			err:        errs.Wrap(errors.New("sqlite disk error at /private/silo.db"), "sandbox.claim"),
			wantStatus: http.StatusInternalServerError,
			wantCode:   types.CodeInternal,
			wantMsg:    "internal service error",
			wantRetry:  retryUndefined,
		},
		{
			name: "sandbox-and-dataplane-conflict",
			err: errs.Join("test", []error{
				errs.Fail(sandbox.ErrConflict, "sb"),
				errs.Fail(dataplane.ErrConflict, "dp"),
			}),
			wantStatus: http.StatusConflict,
			wantCode:   types.CodeConflict,
			wantMsg:    "operation conflicts with current state",
			wantRetry:  retryForbidden,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := translateError(tc.err)
			if got.status != tc.wantStatus || got.payload.Code != tc.wantCode || got.payload.Message != tc.wantMsg {
				t.Fatalf("translateError(%v) = %+v, want status=%d code=%q msg=%q",
					tc.err, got, tc.wantStatus, tc.wantCode, tc.wantMsg)
			}
			if got.retry != tc.wantRetry || got.retryAfter != tc.wantRetryAfter {
				t.Fatalf("translateError(%v) retry = (%v, %q), want (%v, %q)",
					tc.err, got.retry, got.retryAfter, tc.wantRetry, tc.wantRetryAfter)
			}
		})
	}
}

func TestWriteErrorSetsThreeStateShouldRetryHeaders(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)

	cases := []struct {
		name           string
		err            error
		wantStatus     int
		wantHeader     string
		wantPresent    bool
		wantRetryAfter string
	}{
		{
			name:           "temporary-sets-true-and-retry-after",
			err:            errs.Temporary(errors.New("transient"), "test"),
			wantStatus:     http.StatusServiceUnavailable,
			wantHeader:     "true",
			wantPresent:    true,
			wantRetryAfter: "1",
		},
		{
			name:           "in-flight-sets-true-and-retry-after",
			err:            errs.Fail(sandbox.ErrIdempotencyInFlight, "test"),
			wantStatus:     http.StatusConflict,
			wantHeader:     "true",
			wantPresent:    true,
			wantRetryAfter: "1",
		},
		{
			name:        "uncertain-sets-false",
			err:         errs.Uncertain(errors.New("timeout"), "test"),
			wantStatus:  http.StatusServiceUnavailable,
			wantHeader:  "false",
			wantPresent: true,
		},
		{
			name:        "outcome-unknown-sets-false",
			err:         errs.Fail(sandbox.ErrIdempotencyOutcomeUnknown, "test"),
			wantStatus:  http.StatusServiceUnavailable,
			wantHeader:  "false",
			wantPresent: true,
		},
		{
			name:        "internal-omits-should-retry",
			err:         errors.New("unexpected db error"),
			wantStatus:  http.StatusInternalServerError,
			wantPresent: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			router := gin.New()
			router.GET("/err", func(c *gin.Context) {
				// Seed stale retry headers to verify writeError overwrites or clears them.
				c.Header(types.HeaderShouldRetry, "true")
				c.Header("Retry-After", "99")
				writeError(c, tc.err)
			})
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/err", nil))
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			vals, present := rec.Header()[http.CanonicalHeaderKey(types.HeaderShouldRetry)]
			if present != tc.wantPresent {
				t.Fatalf("Should-Retry present = %v (%v), want %v", present, vals, tc.wantPresent)
			}
			if tc.wantPresent && rec.Header().Get(types.HeaderShouldRetry) != tc.wantHeader {
				t.Fatalf("Should-Retry = %q, want %q", rec.Header().Get(types.HeaderShouldRetry), tc.wantHeader)
			}
			if got := rec.Header().Get("Retry-After"); got != tc.wantRetryAfter {
				t.Fatalf("Retry-After = %q, want %q", got, tc.wantRetryAfter)
			}
		})
	}
}

func TestRecoverPanicReturnsSanitizedAPIErrorAndClearsRetryHeaders(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(recoverPanic, noStore)
	router.GET("/boom", func(c *gin.Context) {
		c.Header(types.HeaderShouldRetry, "true")
		c.Header("Retry-After", "5")
		panic("sensitive internal host detail /var/lib/silo/secret")
	})

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if _, present := rec.Header()[http.CanonicalHeaderKey(types.HeaderShouldRetry)]; present {
		t.Fatalf("recoverPanic leaked Should-Retry header: %q", rec.Header().Get(types.HeaderShouldRetry))
	}
	if _, present := rec.Header()["Retry-After"]; present {
		t.Fatalf("recoverPanic leaked Retry-After header: %q", rec.Header().Get("Retry-After"))
	}
	var payload types.APIError
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response JSON: %v (%s)", err, rec.Body.String())
	}
	if payload.Code != types.CodeInternal || payload.Message != "internal service error" {
		t.Fatalf("unexpected panic payload: %+v", payload)
	}
}

func TestDirectAPIErrorHandlersApplyRetryHeaders(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)

	t.Run("postCredentials-forbidden-sets-should-retry-false", func(t *testing.T) {
		t.Parallel()
		svc := &Services{}
		router := gin.New()
		router.POST("/v1/credentials", func(c *gin.Context) {
			c.Set("principal", auth.Principal{
				TenantID:  "tenant-a",
				SandboxID: "sb-1",
			})
			svc.postCredentials(c)
		})
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/credentials", nil))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		if got := rec.Header().Get(types.HeaderShouldRetry); got != "false" {
			t.Fatalf("Should-Retry = %q, want false", got)
		}
		if got := rec.Header().Get("Retry-After"); got != "" {
			t.Fatalf("Retry-After = %q, want empty", got)
		}
	})

	t.Run("writeAPIError-undefined-clears-stale-retry-headers", func(t *testing.T) {
		t.Parallel()
		router := gin.New()
		router.GET("/bad-gateway", func(c *gin.Context) {
			c.Header(types.HeaderShouldRetry, "true")
			c.Header("Retry-After", "10")
			writeAPIError(c, http.StatusBadGateway, types.APIError{
				Code:    types.CodeInternal,
				Message: "preview upstream unavailable",
			}, retryUndefined)
		})
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/bad-gateway", nil))
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502", rec.Code)
		}
		if _, present := rec.Header()[http.CanonicalHeaderKey(types.HeaderShouldRetry)]; present {
			t.Fatalf("Should-Retry leaked on 502: %q", rec.Header().Get(types.HeaderShouldRetry))
		}
		if _, present := rec.Header()["Retry-After"]; present {
			t.Fatalf("Retry-After leaked on 502: %q", rec.Header().Get("Retry-After"))
		}
	})
}
