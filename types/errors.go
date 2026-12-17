package types

import (
	"errors"
	"fmt"
	"regexp"
)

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
	_, ok := summaries[c]
	return ok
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
	return r == RecoveryRetryable || r == RecoveryNonRetryable || r == RecoveryOutcomeUnknown
}

// Recovery returns the deterministic RecoveryClass for c:
// Exhausted and Unavailable map to Retryable; OutcomeUnknown maps to
// OutcomeUnknown; all other codes map to NonRetryable.
func (c ErrorCode) Recovery() RecoveryClass {
	switch c {
	case ErrCodeUnavailable, ErrCodeExhausted:
		return RecoveryRetryable
	case ErrCodeOutcomeUnknown:
		return RecoveryOutcomeUnknown
	default:
		return RecoveryNonRetryable
	}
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
	return string(e.Code) + ": " + e.Message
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
	if !code.Valid() {
		code = ErrCodeInternal
	}
	return &DomainError{
		Code:    code,
		Op:      op,
		Message: SanitizeText(message),
		Cause:   cause,
	}
}

// Error formats the internal diagnostic string for structured logging.
func (e *DomainError) Error() string {
	return fmt.Sprintf("op=%q namespace=%q sandbox=%q instance=%q revision=%d code=%s message=%q cause=%v", e.Op, e.Namespace, e.SandboxID, e.InstanceID, e.Revision, e.Code, e.Message, e.Cause)
}

// Unwrap returns the underlying internal cause for errors.Is / errors.As.
func (e *DomainError) Unwrap() error {
	return e.Cause
}

// Recovery returns the deterministic RecoveryClass implied by e.Code.
func (e *DomainError) Recovery() RecoveryClass {
	return e.Code.Recovery()
}

// Public projects e into a sanitized external APIError suitable for wire
// responses.
func (e *DomainError) Public(requestID string) APIError {
	code := e.Code
	if !code.Valid() {
		code = ErrCodeInternal
	}
	result := APIError{
		Code:      code,
		Recovery:  code.Recovery(),
		Message:   summaries[code],
		RequestID: safeID(requestID),
	}
	if code == ErrCodeOutcomeUnknown {
		result.TargetID = safeID(e.TargetID)
	}
	if result.Recovery == RecoveryRetryable {
		result.RetryAfterMs = e.RetryAfterMs
	}
	return result
}

// AsDomainError unwraps err into a *DomainError when present.
func AsDomainError(err error) (*DomainError, bool) {
	e, ok := errors.AsType[*DomainError](err)
	return e, ok && e != nil
}

// ToAPIError maps any error into a sanitized APIError. Non-DomainError values
// collapse to ErrCodeInternal with RecoveryNonRetryable.
func ToAPIError(err error, requestID string) APIError {
	if e, ok := AsDomainError(err); ok {
		return e.Public(requestID)
	}
	return (&DomainError{
		Code: ErrCodeInternal,
	}).Public(requestID)
}

// SanitizeText redacts credential values, Authorization/Cookie headers,
// upstream URLs and queries, private host paths, SQL statements, and stack
// traces from outbound error and audit text.
func SanitizeText(raw string) string {
	// Free-form causes can contain unlabeled secrets. Only fixed summaries may cross the boundary.
	if raw == "" {
		return ""
	}
	for _, summary := range summaries {
		if raw == summary {
			return summary
		}
	}
	return "[redacted]"
}

var summaries = map[ErrorCode]string{
	ErrCodeInvalidInput:    "invalid input",
	ErrCodeUnauthenticated: "authentication required",
	ErrCodeForbidden:       "permission denied",
	ErrCodeNotFound:        "resource not found",
	ErrCodeConflict:        "request conflicts with current state",
	ErrCodeIncompatible:    "incompatible resource",
	ErrCodeExhausted:       "capacity exhausted",
	ErrCodeUnavailable:     "temporarily unavailable",
	ErrCodeOutcomeUnknown:  "operation outcome unknown",
	ErrCodeInternal:        "internal error",
}
var identifier = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")

func safeID(id string) string {
	if identifier.MatchString(id) {
		return id
	}
	return ""
}
