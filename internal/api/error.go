package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// errInvalidJSON and errExtraJSON mark request bodies that fail strict decode.
var (
	errInvalidJSON = errors.New("invalid JSON request")
	errExtraJSON   = errors.New("request must contain one JSON value")
)

// translateError is the sole boundary that maps domain errors and recovery
// status onto HTTP status codes and sanitized wire payloads.
func translateError(err error) (int, types.APIError) {
	if errs.IsUncertain(err) {
		message := "effect outcome unknown"
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			message = "request canceled or timed out"
		}
		return http.StatusServiceUnavailable, types.APIError{
			Code:    types.CodeUnknown,
			Message: message,
		}
	}
	switch {
	case errors.Is(err, auth.ErrUnauthenticated),
		errors.Is(err, auth.ErrNotVisible),
		errors.Is(err, sandbox.ErrNotFound),
		errors.Is(err, dataplane.ErrNotFound):
		return http.StatusNotFound, types.APIError{
			Code:    types.CodeNotFound,
			Message: "not found",
		}
	case errors.Is(err, auth.ErrForbidden):
		return http.StatusForbidden, types.APIError{
			Code:    types.CodeForbidden,
			Message: "root access required",
		}
	case errors.Is(err, tenant.ErrQuotaExceeded),
		errors.Is(err, sandbox.ErrCapacityExhausted),
		errors.Is(err, image.ErrCapacityExhausted),
		errors.Is(err, credential.ErrLimitExceeded),
		errors.Is(err, hosttypes.ErrExhausted),
		errors.Is(err, syncutil.ErrDraining):
		return http.StatusTooManyRequests, types.APIError{
			Code:    types.CodeExhausted,
			Message: "admission capacity exhausted",
		}
	case errors.Is(err, sandbox.ErrConflict),
		errors.Is(err, dataplane.ErrConflict),
		errors.Is(err, image.ErrConflict),
		errors.Is(err, hosttypes.ErrConflict),
		errors.Is(err, store.ErrConflict),
		errors.Is(err, syncutil.ErrClosing):
		return http.StatusConflict, types.APIError{
			Code:    types.CodeConflict,
			Message: "operation conflicts with current state",
		}
	case errors.Is(err, errInvalidJSON):
		return http.StatusBadRequest, types.APIError{
			Code:    types.CodeInvalid,
			Message: errInvalidJSON.Error(),
		}
	case errors.Is(err, errExtraJSON):
		return http.StatusBadRequest, types.APIError{
			Code:    types.CodeInvalid,
			Message: errExtraJSON.Error(),
		}
	}
	if msg, ok := errs.InputMessage(err); ok {
		return http.StatusBadRequest, types.APIError{
			Code:    types.CodeInvalid,
			Message: msg,
		}
	}
	switch {
	case errors.Is(err, tenant.ErrInvalid),
		errors.Is(err, image.ErrInvalid),
		errors.Is(err, dataplane.ErrInvalid),
		errors.Is(err, credential.ErrInvalid),
		errors.Is(err, hosttypes.ErrInvalid):
		return http.StatusBadRequest, types.APIError{
			Code:    types.CodeInvalid,
			Message: "invalid request",
		}
	case errors.Is(err, sandbox.ErrIncompatible),
		errors.Is(err, image.ErrIncompatible),
		errors.Is(err, dataplane.ErrIncompatible),
		errors.Is(err, hosttypes.ErrIncompatible),
		errors.Is(err, hosttypes.ErrWarmupFailed),
		errors.Is(err, store.ErrIncompatibleBackup):
		return http.StatusUnprocessableEntity, types.APIError{
			Code:    types.CodeIncompatible,
			Message: "incompatible resource",
		}
	case errs.IsTemporary(err):
		return http.StatusServiceUnavailable, types.APIError{
			Code:    types.CodeUnknown,
			Message: "effect outcome unknown",
		}
	default:
		return http.StatusInternalServerError, types.APIError{
			Code:    types.CodeInternal,
			Message: "internal service error",
		}
	}
}

// writeError answers the request with the translated public failure and ends
// the handler chain; nothing after a service error may still write.
func writeError(c *gin.Context, err error) {
	status, payload := translateError(err)
	if status >= http.StatusInternalServerError {
		slog.Error("silo internal error",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", status,
			"code", payload.Code,
			errs.LogAttr(err),
		)
	}
	c.AbortWithStatusJSON(status, payload)
}

// recoverPanic isolates unexpected panics in HTTP handlers, logs structured
// diagnostics, and returns a sanitized 500 JSON payload when headers have not
// yet been written.
func recoverPanic(c *gin.Context) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.Error("silo handler panic",
				"method", c.Request.Method,
				"path", c.Request.URL.Path,
				"panic", recovered,
			)
			if !c.Writer.Written() {
				internalFailure(c)
			} else {
				c.Abort()
			}
		}
	}()
	c.Next()
}

// invalidRequest rejects the request with one public client error message.
func invalidRequest(c *gin.Context, message string) {
	c.AbortWithStatusJSON(http.StatusBadRequest, types.APIError{
		Code:    types.CodeInvalid,
		Message: message,
	})
}

// notFound hides both absent and invisible objects behind one answer.
func notFound(c *gin.Context) {
	c.AbortWithStatusJSON(http.StatusNotFound, types.APIError{
		Code:    types.CodeNotFound,
		Message: "not found",
	})
}

// internalFailure reports an internal failure without diagnostics.
func internalFailure(c *gin.Context) {
	c.AbortWithStatusJSON(http.StatusInternalServerError, types.APIError{
		Code:    types.CodeInternal,
		Message: "internal service error",
	})
}

// decodeJSON reads exactly one bounded JSON value: 1 MiB at most, no unknown
// fields, no trailing values. Callers report the returned error with writeError.
func decodeJSON(c *gin.Context, value any) error {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return errInvalidJSON
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errExtraJSON
	}
	return nil
}

// noStore marks every control response uncacheable, success or failure.
func noStore(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
}
