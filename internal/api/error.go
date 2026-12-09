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

type sentinelRule struct {
	sentinels []error
	result    translatedError
}

var primaryErrorRules = []sentinelRule{
	{
		sentinels: []error{
			auth.ErrUnauthenticated,
			auth.ErrNotVisible,
			sandbox.ErrNotFound,
			dataplane.ErrNotFound,
		},
		result: newTranslatedError(http.StatusNotFound, types.CodeNotFound, "not found", retryForbidden),
	},
	{
		sentinels: []error{auth.ErrForbidden},
		result:    newTranslatedError(http.StatusForbidden, types.CodeForbidden, "root access required", retryForbidden),
	},
	{
		sentinels: []error{
			tenant.ErrQuotaExceeded,
			sandbox.ErrCapacityExhausted,
			image.ErrCapacityExhausted,
			credential.ErrLimitExceeded,
			hosttypes.ErrExhausted,
			syncutil.ErrDraining,
		},
		result: translatedError{
			status: http.StatusTooManyRequests,
			payload: types.APIError{
				Code:    types.CodeExhausted,
				Message: "admission capacity exhausted",
			},
			retry:      retryAllowed,
			retryAfter: "1",
		},
	},
	{
		sentinels: []error{sandbox.ErrIdempotencyInFlight},
		result: translatedError{
			status: http.StatusConflict,
			payload: types.APIError{
				Code:    types.CodeConflict,
				Message: "idempotent request already in flight",
			},
			retry:      retryAllowed,
			retryAfter: "1",
		},
	},
	{
		sentinels: []error{
			sandbox.ErrConflict,
			dataplane.ErrConflict,
			image.ErrConflict,
			hosttypes.ErrConflict,
			store.ErrConflict,
			syncutil.ErrClosing,
		},
		result: newTranslatedError(http.StatusConflict, types.CodeConflict, "operation conflicts with current state", retryForbidden),
	},
	{
		sentinels: []error{errInvalidJSON},
		result:    newTranslatedError(http.StatusBadRequest, types.CodeInvalid, errInvalidJSON.Error(), retryForbidden),
	},
	{
		sentinels: []error{errExtraJSON},
		result:    newTranslatedError(http.StatusBadRequest, types.CodeInvalid, errExtraJSON.Error(), retryForbidden),
	},
}

var fallbackErrorRules = []sentinelRule{
	{
		sentinels: []error{
			tenant.ErrInvalid,
			image.ErrInvalid,
			dataplane.ErrInvalid,
			credential.ErrInvalid,
			hosttypes.ErrInvalid,
		},
		result: newTranslatedError(http.StatusBadRequest, types.CodeInvalid, "invalid request", retryForbidden),
	},
	{
		sentinels: []error{
			sandbox.ErrIncompatible,
			image.ErrIncompatible,
			dataplane.ErrIncompatible,
			hosttypes.ErrIncompatible,
			hosttypes.ErrWarmupFailed,
		},
		result: newTranslatedError(http.StatusUnprocessableEntity, types.CodeIncompatible, "incompatible resource", retryForbidden),
	},
}

func newTranslatedError(status int, code, message string, retry retryability) translatedError {
	return translatedError{
		status: status,
		payload: types.APIError{
			Code:    code,
			Message: message,
		},
		retry: retry,
	}
}

func matchSentinelRules(err error, rules []sentinelRule) (translatedError, bool) {
	for _, rule := range rules {
		for _, target := range rule.sentinels {
			if errors.Is(err, target) {
				return rule.result, true
			}
		}
	}
	return translatedError{}, false
}

func translateUncertainError(err error) (translatedError, bool) {
	if errors.Is(err, sandbox.ErrIdempotencyOutcomeUnknown) {
		return newTranslatedError(http.StatusServiceUnavailable, types.CodeUnknown, "idempotent request outcome unknown", retryForbidden), true
	}
	if !errs.IsUncertain(err) {
		return translatedError{}, false
	}
	message := "effect outcome unknown"
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		message = "request canceled or timed out"
	}
	return newTranslatedError(http.StatusServiceUnavailable, types.CodeUnknown, message, retryForbidden), true
}

// translateError is the sole boundary that maps domain errors and recovery
// status onto HTTP status codes, sanitized wire payloads, and Should-Retry
// guidance.
func translateError(err error) translatedError {
	if translated, ok := translateUncertainError(err); ok {
		return translated
	}
	if translated, ok := matchSentinelRules(err, primaryErrorRules); ok {
		return translated
	}
	if msg, ok := errs.InputMessage(err); ok {
		return newTranslatedError(http.StatusBadRequest, types.CodeInvalid, msg, retryForbidden)
	}
	if translated, ok := matchSentinelRules(err, fallbackErrorRules); ok {
		return translated
	}
	if errs.IsTemporary(err) {
		translated := newTranslatedError(http.StatusServiceUnavailable, types.CodeUnavailable, "temporary service failure", retryAllowed)
		translated.retryAfter = "1"
		return translated
	}
	return newTranslatedError(http.StatusInternalServerError, types.CodeInternal, "internal service error", retryUndefined)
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
	return decodeJSONBody(c, value, false)
}

func decodeJSONBody(c *gin.Context, value any, allowEmpty bool) error {
	if c.Request.Body == nil {
		if allowEmpty {
			return nil
		}
		return errInvalidJSON
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		if allowEmpty && errors.Is(err, io.EOF) {
			return nil
		}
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
