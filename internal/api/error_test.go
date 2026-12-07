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
		name       string
		err        error
		wantStatus int
		wantCode   string
		wantMsg    string
	}{
		{
			name:       "unauthenticated-collapses-to-not-found",
			err:        errs.Fail(auth.ErrUnauthenticated, "auth.authenticate"),
			wantStatus: http.StatusNotFound,
			wantCode:   types.CodeNotFound,
			wantMsg:    "not found",
		},
		{
			name:       "not-visible-collapses-to-not-found",
			err:        errs.Fail(auth.ErrNotVisible, "sandbox.authorize"),
			wantStatus: http.StatusNotFound,
			wantCode:   types.CodeNotFound,
			wantMsg:    "not found",
		},
		{
			name:       "forbidden",
			err:        errs.Fail(auth.ErrForbidden, "node.drain"),
			wantStatus: http.StatusForbidden,
			wantCode:   types.CodeForbidden,
			wantMsg:    "root access required",
		},
		{
			name:       "tenant-quota-exhausted",
			err:        errs.Fail(tenant.ErrQuotaExceeded, "tenant.check_budget"),
			wantStatus: http.StatusTooManyRequests,
			wantCode:   types.CodeExhausted,
			wantMsg:    "admission capacity exhausted",
		},
		{
			name:       "draining-exhausted",
			err:        errs.Fail(syncutil.ErrDraining, "sandbox.claim"),
			wantStatus: http.StatusTooManyRequests,
			wantCode:   types.CodeExhausted,
			wantMsg:    "admission capacity exhausted",
		},
		{
			name:       "closing-conflict",
			err:        errs.Fail(syncutil.ErrClosing, "sandbox.begin"),
			wantStatus: http.StatusConflict,
			wantCode:   types.CodeConflict,
			wantMsg:    "operation conflicts with current state",
		},
		{
			name:       "invalid-input-preserves-compile-time-message",
			err:        errs.Wrap(errs.InvalidInput("sandbox.claim", "claim requires image"), "api.claim"),
			wantStatus: http.StatusBadRequest,
			wantCode:   types.CodeInvalid,
			wantMsg:    "claim requires image",
		},
		{
			name:       "store-invalid-sanitized",
			err:        errs.Fail(credential.ErrInvalid, "credential.read_secret"),
			wantStatus: http.StatusBadRequest,
			wantCode:   types.CodeInvalid,
			wantMsg:    "invalid request",
		},
		{
			name:       "guest-warmup-failed-is-incompatible-not-500",
			err:        errs.Fail(hosttypes.ErrWarmupFailed, "guest.exec.nonzero_exit"),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   types.CodeIncompatible,
			wantMsg:    "incompatible resource",
		},
		{
			name:       "canceled-marked-incompatible-stays-503-uncertain",
			err:        errs.Mark(context.Canceled, image.ErrIncompatible, "image.import.read_plan"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   types.CodeUnknown,
			wantMsg:    "request canceled or timed out",
		},
		{
			name:       "uncertain-host-effect",
			err:        errs.Uncertain(errors.New("/var/lib/silo/secret-path"), "ch.inspect.vm_info"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   types.CodeUnknown,
			wantMsg:    "effect outcome unknown",
		},
		{
			name:       "temporary-host-effect",
			err:        errs.Temporary(errors.New("transient socket timeout"), "ch.inspect.vm_info"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   types.CodeUnknown,
			wantMsg:    "effect outcome unknown",
		},
		{
			name:       "unknown-internal-sanitized",
			err:        errs.Wrap(errors.New("sqlite disk error at /private/silo.db"), "sandbox.claim"),
			wantStatus: http.StatusInternalServerError,
			wantCode:   types.CodeInternal,
			wantMsg:    "internal service error",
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
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			status, payload := translateError(tc.err)
			if status != tc.wantStatus || payload.Code != tc.wantCode || payload.Message != tc.wantMsg {
				t.Fatalf("translateError(%v) = (%d, %+v), want (%d, code=%q msg=%q)",
					tc.err, status, payload, tc.wantStatus, tc.wantCode, tc.wantMsg)
			}
		})
	}
}

func TestRecoverPanicReturnsSanitizedAPIError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(recoverPanic, noStore)
	router.GET("/boom", func(_ *gin.Context) {
		panic("sensitive internal host detail /var/lib/silo/secret")
	})

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	var payload types.APIError
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response JSON: %v (%s)", err, rec.Body.String())
	}
	if payload.Code != types.CodeInternal || payload.Message != "internal service error" {
		t.Fatalf("unexpected panic payload: %+v", payload)
	}
}
