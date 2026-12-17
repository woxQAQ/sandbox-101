package api

import (
	"net/http"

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
	panic("unimplemented")
}

// WriteError projects err through types.ToAPIError(err, requestID) so raw
// causes, credentials, headers, host paths, SQL, and stack traces never cross
// the HTTP boundary, sets Retry-After when RetryAfterMs > 0, and writes the
// JSON error response.
func WriteError(w http.ResponseWriter, requestID string, err error) {
	panic("unimplemented")
}

// WriteJSON encodes payload as application/json with the given HTTP status.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	panic("unimplemented")
}

// ParseIdempotencyKey validates an optional Idempotency-Key header value,
// rejecting keys longer than MaxIdempotencyKeyLen bytes or containing control
// characters with types.ErrCodeInvalidInput.
func ParseIdempotencyKey(raw string) (string, error) {
	panic("unimplemented")
}
