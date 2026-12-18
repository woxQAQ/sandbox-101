package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/woxQAQ/silo/types"
)

// HTTPStatusForCode maps Silo's 10 canonical ErrorCode values to HTTP status
// codes:
//   - InvalidInput    -> 400 Bad Request
//   - Unauthenticated -> 401 Unauthorized
//   - Forbidden       -> 403 Forbidden
//   - NotFound        -> 404 Not Found
//   - Conflict        -> 409 Conflict
//   - Incompatible    -> 422 Unprocessable Entity
//   - Exhausted       -> 503 Service Unavailable
//   - Unavailable     -> 503 Service Unavailable
//   - OutcomeUnknown  -> 504 Gateway Timeout
//   - Internal        -> 500 Internal Server Error
func HTTPStatusForCode(code types.ErrorCode) int {
	switch code {
	case types.ErrCodeInvalidInput:
		return http.StatusBadRequest
	case types.ErrCodeUnauthenticated:
		return http.StatusUnauthorized
	case types.ErrCodeForbidden:
		return http.StatusForbidden
	case types.ErrCodeNotFound:
		return http.StatusNotFound
	case types.ErrCodeConflict:
		return http.StatusConflict
	case types.ErrCodeIncompatible:
		return http.StatusUnprocessableEntity
	case types.ErrCodeExhausted, types.ErrCodeUnavailable:
		return http.StatusServiceUnavailable
	case types.ErrCodeOutcomeUnknown:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

// WriteError projects err through types.ToAPIError(err, requestID) so raw
// causes, credentials, headers, host paths, SQL, and stack traces never cross
// the HTTP boundary, sets Retry-After when RetryAfterMs > 0, and writes the
// JSON error response.
func WriteError(w http.ResponseWriter, requestID string, err error) {
	out := types.ToAPIError(err, requestID)
	if out.RequestID != "" {
		w.Header().Set(HeaderRequestID, out.RequestID)
	} else {
		w.Header().Del(HeaderRequestID)
	}
	if ms := out.RetryAfterMs; ms > 0 {
		w.Header().Set("Retry-After", strconv.FormatUint(1+(ms-1)/1000, 10))
	}
	WriteJSON(w, HTTPStatusForCode(out.Code), out)
}

// WriteJSON encodes payload as application/json with the given HTTP status.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		WriteError(w, w.Header().Get(HeaderRequestID), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

// ParseIdempotencyKey validates an optional Idempotency-Key header value,
// rejecting keys longer than MaxIdempotencyKeyLen bytes or containing control
// characters with types.ErrCodeInvalidInput.
func ParseIdempotencyKey(raw string) (string, error) {
	if len(raw) > MaxIdempotencyKeyLen || !utf8.ValidString(raw) || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return "", invalid
	}
	return raw, nil
}

var (
	invalid         = types.NewError(types.ErrCodeInvalidInput, "api.request", "", nil)
	forbidden       = types.NewError(types.ErrCodeForbidden, "api.authorize", "", nil)
	unauthenticated = types.NewError(types.ErrCodeUnauthenticated, "api.authenticate", "", nil)
)
