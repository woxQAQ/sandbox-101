package types

// ErrorCode identifies one of Silo's 10 canonical engine error categories.
type ErrorCode string

const (
	ErrCodeInvalidInput    ErrorCode = "InvalidInput"
	ErrCodeUnauthenticated ErrorCode = "Unauthenticated"
	ErrCodeForbidden       ErrorCode = "Forbidden"
	ErrCodeNotFound        ErrorCode = "NotFound"
	ErrCodeConflict        ErrorCode = "Conflict"
	ErrCodeIncompatible    ErrorCode = "Incompatible"
	ErrCodeExhausted       ErrorCode = "Exhausted"
	ErrCodeUnavailable     ErrorCode = "Unavailable"
	ErrCodeOutcomeUnknown  ErrorCode = "OutcomeUnknown"
	ErrCodeInternal        ErrorCode = "Internal"
)

// Valid reports whether c is one of the 10 canonical ErrorCode values.
func (c ErrorCode) Valid() bool {
	panic("unimplemented")
}

// RecoveryClass classifies side-effect boundaries and safe retry behavior for
// every error crossing the API boundary.
type RecoveryClass string

const (
	RecoveryRetryable      RecoveryClass = "Retryable"
	RecoveryNonRetryable   RecoveryClass = "NonRetryable"
	RecoveryOutcomeUnknown RecoveryClass = "OutcomeUnknown"
)

// Valid reports whether r is one of the 3 canonical RecoveryClass values.
func (r RecoveryClass) Valid() bool {
	panic("unimplemented")
}

// Recovery returns the deterministic RecoveryClass for c:
// Exhausted and Unavailable map to Retryable; OutcomeUnknown maps to
// OutcomeUnknown; all other codes map to NonRetryable.
func (c ErrorCode) Recovery() RecoveryClass {
	panic("unimplemented")
}

// APIError is the sanitized external error representation emitted across the
// API boundary. It strips secret values, auth headers, upstream URLs/queries,
// host paths, SQL statements, and stack traces.
type APIError struct {
	Code         ErrorCode     `json:"code"`
	Recovery     RecoveryClass `json:"recovery"`
	Message      string        `json:"message"`
	TargetID     string        `json:"target_id,omitempty"`
	RequestID    string        `json:"request_id,omitempty"`
	RetryAfterMs uint64        `json:"retry_after_ms,omitempty"`
}

// Error formats the sanitized external error summary.
func (e *APIError) Error() string {
	panic("unimplemented")
}

// DomainError carries structured internal diagnostic attribution while keeping
// internal causes isolated from external APIError projection.
type DomainError struct {
	Code         ErrorCode
	Op           string
	Namespace    string
	SandboxID    string
	InstanceID   string
	Revision     uint64
	TargetID     string
	Message      string
	RetryAfterMs uint64
	Cause        error
}

// NewError constructs a DomainError with canonical code, operation name,
// sanitized summary message, and optional internal cause.
func NewError(code ErrorCode, op, message string, cause error) *DomainError {
	panic("unimplemented")
}

// Error formats the internal diagnostic string for structured logging.
func (e *DomainError) Error() string {
	panic("unimplemented")
}

// Unwrap returns the underlying internal cause for errors.Is / errors.As.
func (e *DomainError) Unwrap() error {
	panic("unimplemented")
}

// Recovery returns the deterministic RecoveryClass implied by e.Code.
func (e *DomainError) Recovery() RecoveryClass {
	panic("unimplemented")
}

// Public projects e into a sanitized external APIError suitable for wire
// responses.
func (e *DomainError) Public(requestID string) APIError {
	panic("unimplemented")
}

// AsDomainError unwraps err into a *DomainError when present.
func AsDomainError(err error) (*DomainError, bool) {
	panic("unimplemented")
}

// ToAPIError maps any error into a sanitized APIError. Non-DomainError values
// collapse to ErrCodeInternal with RecoveryNonRetryable.
func ToAPIError(err error, requestID string) APIError {
	panic("unimplemented")
}

// SanitizeText redacts credential values, Authorization/Cookie headers,
// upstream URLs and queries, private host paths, SQL statements, and stack
// traces from outbound error and audit text.
func SanitizeText(raw string) string {
	panic("unimplemented")
}
