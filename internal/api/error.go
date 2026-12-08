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

type retryability uint8

const (
	retryUndefined retryability = iota
	retryAllowed
	retryForbidden
)

type translatedError struct {
	status     int
	payload    types.APIError
	retry      retryability
	retryAfter string
}

// translateError is the sole boundary that maps domain errors and recovery
// status onto HTTP status codes, sanitized wire payloads, and Should-Retry
// guidance.
func translateError(err error) translatedError {
	if errors.Is(err, sandbox.ErrIdempotencyOutcomeUnknown) {
		return translatedError{
			status: http.StatusServiceUnavailable,
			payload: types.APIError{
				Code:    types.CodeUnknown,
				Message: "idempotent request outcome unknown",
			},
			retry: retryForbidden,
		}
	}
	if errs.IsUncertain(err) {
		message := "effect outcome unknown"
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			message = "request canceled or timed out"
		}
		return translatedError{
			status: http.StatusServiceUnavailable,
			payload: types.APIError{
				Code:    types.CodeUnknown,
				Message: message,
			},
			retry: retryForbidden,
		}
	}
	switch {
	case errors.Is(err, auth.ErrUnauthenticated),
		errors.Is(err, auth.ErrNotVisible),
		errors.Is(err, sandbox.ErrNotFound),
		errors.Is(err, dataplane.ErrNotFound):
		return translatedError{
			status: http.StatusNotFound,
			payload: types.APIError{
				Code:    types.CodeNotFound,
				Message: "not found",
			},
			retry: retryForbidden,
		}
	case errors.Is(err, auth.ErrForbidden):
		return translatedError{
			status: http.StatusForbidden,
			payload: types.APIError{
				Code:    types.CodeForbidden,
				Message: "root access required",
			},
			retry: retryForbidden,
		}
	case errors.Is(err, tenant.ErrQuotaExceeded),
		errors.Is(err, sandbox.ErrCapacityExhausted),
		errors.Is(err, image.ErrCapacityExhausted),
		errors.Is(err, credential.ErrLimitExceeded),
		errors.Is(err, hosttypes.ErrExhausted),
		errors.Is(err, syncutil.ErrDraining):
		return translatedError{
			status: http.StatusTooManyRequests,
			payload: types.APIError{
				Code:    types.CodeExhausted,
				Message: "admission capacity exhausted",
			},
			retry:      retryAllowed,
			retryAfter: "1",
		}
	case errors.Is(err, sandbox.ErrIdempotencyInFlight):
		return translatedError{
			status: http.StatusConflict,
			payload: types.APIError{
				Code:    types.CodeConflict,
				Message: "idempotent request already in flight",
			},
			retry:      retryAllowed,
			retryAfter: "1",
		}
	case errors.Is(err, sandbox.ErrConflict),
		errors.Is(err, dataplane.ErrConflict),
		errors.Is(err, image.ErrConflict),
		errors.Is(err, hosttypes.ErrConflict),
		errors.Is(err, store.ErrConflict),
		errors.Is(err, syncutil.ErrClosing):
		return translatedError{
			status: http.StatusConflict,
			payload: types.APIError{
				Code:    types.CodeConflict,
				Message: "operation conflicts with current state",
			},
			retry: retryForbidden,
		}
	case errors.Is(err, errInvalidJSON):
		return translatedError{
			status: http.StatusBadRequest,
			payload: types.APIError{
				Code:    types.CodeInvalid,
				Message: errInvalidJSON.Error(),
			},
			retry: retryForbidden,
		}
	case errors.Is(err, errExtraJSON):
		return translatedError{
			status: http.StatusBadRequest,
			payload: types.APIError{
				Code:    types.CodeInvalid,
				Message: errExtraJSON.Error(),
			},
			retry: retryForbidden,
		}
	}
	if msg, ok := errs.InputMessage(err); ok {
		return translatedError{
			status: http.StatusBadRequest,
			payload: types.APIError{
				Code:    types.CodeInvalid,
				Message: msg,
			},
			retry: retryForbidden,
		}
	}
	switch {
	case errors.Is(err, tenant.ErrInvalid),
		errors.Is(err, image.ErrInvalid),
		errors.Is(err, dataplane.ErrInvalid),
		errors.Is(err, credential.ErrInvalid),
		errors.Is(err, hosttypes.ErrInvalid):
		return translatedError{
			status: http.StatusBadRequest,
			payload: types.APIError{
				Code:    types.CodeInvalid,
				Message: "invalid request",
			},
			retry: retryForbidden,
		}
	case errors.Is(err, sandbox.ErrIncompatible),
		errors.Is(err, image.ErrIncompatible),
		errors.Is(err, dataplane.ErrIncompatible),
		errors.Is(err, hosttypes.ErrIncompatible),
		errors.Is(err, hosttypes.ErrWarmupFailed):
		return translatedError{
			status: http.StatusUnprocessableEntity,
			payload: types.APIError{
				Code:    types.CodeIncompatible,
				Message: "incompatible resource",
			},
			retry: retryForbidden,
		}
	case errs.IsTemporary(err):
		return translatedError{
			status: http.StatusServiceUnavailable,
			payload: types.APIError{
				Code:    types.CodeUnavailable,
				Message: "temporary service failure",
			},
			retry:      retryAllowed,
			retryAfter: "1",
		}
	default:
		return translatedError{
			status: http.StatusInternalServerError,
			payload: types.APIError{
				Code:    types.CodeInternal,
				Message: "internal service error",
			},
			retry: retryUndefined,
		}
	}
}

func applyRetryHeaders(c *gin.Context, retry retryability, retryAfter string) {
	switch retry {
	case retryAllowed:
		c.Header(types.HeaderShouldRetry, "true")
		if retryAfter != "" {
			c.Header("Retry-After", retryAfter)
		} else {
			c.Writer.Header().Del("Retry-After")
		}
	case retryForbidden:
		c.Header(types.HeaderShouldRetry, "false")
		c.Writer.Header().Del("Retry-After")
	default:
		c.Writer.Header().Del(types.HeaderShouldRetry)
		c.Writer.Header().Del("Retry-After")
	}
}

// writeAPIError applies retryability guidance and writes a sanitized JSON API
// error while aborting the handler chain.
func writeAPIError(c *gin.Context, status int, payload types.APIError, retry retryability) {
	applyRetryHeaders(c, retry, "")
	c.AbortWithStatusJSON(status, payload)
}

// writeError answers the request with the translated public failure and ends
// the handler chain; nothing after a service error may still write.
func writeError(c *gin.Context, err error) {
	translated := translateError(err)
	if translated.status >= http.StatusInternalServerError {
		slog.Error("silo internal error",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", translated.status,
			"code", translated.payload.Code,
			errs.LogAttr(err),
		)
	}
	applyRetryHeaders(c, translated.retry, translated.retryAfter)
	c.AbortWithStatusJSON(translated.status, translated.payload)
}

// recoverPanic isolates unexpected panics in HTTP handlers, logs structured
// diagnostics, clears any retry hints previously written to the response
// headers, and returns a sanitized 500 JSON payload when headers have not yet
// been written.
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
	writeAPIError(c, http.StatusBadRequest, types.APIError{
		Code:    types.CodeInvalid,
		Message: message,
	}, retryForbidden)
}

// notFound hides both absent and invisible objects behind one answer.
func notFound(c *gin.Context) {
	writeAPIError(c, http.StatusNotFound, types.APIError{
		Code:    types.CodeNotFound,
		Message: "not found",
	}, retryForbidden)
}

// internalFailure reports an internal failure without diagnostics or retry hints.
func internalFailure(c *gin.Context) {
	writeAPIError(c, http.StatusInternalServerError, types.APIError{
		Code:    types.CodeInternal,
		Message: "internal service error",
	}, retryUndefined)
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
