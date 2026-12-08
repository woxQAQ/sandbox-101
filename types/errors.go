package types

// APIError is the sanitized HTTP failure payload returned by Silo endpoints.
// It carries wire data only; dependency causes remain at the host boundary.
type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// HeaderShouldRetry carries structured retryability guidance on HTTP error
// responses: "true" when safe to retry, "false" when retrying is forbidden or
// futile, and omitted when retryability is unclassified.
const HeaderShouldRetry = "Should-Retry"

// Error codes are stable wire values shared by HTTP clients.
const (
	CodeNotFound     = "not_found"
	CodeForbidden    = "forbidden"
	CodeConflict     = "conflict"
	CodeInvalid      = "invalid"
	CodeExhausted    = "resource_exhausted"
	CodeIncompatible = "incompatible"
	CodeUnavailable  = "temporarily_unavailable"
	CodeUnknown      = "result_unknown"
	CodeInternal     = "internal"
)
