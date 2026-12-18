package sdk

import (
	"crypto/ed25519"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/woxQAQ/silo/types"
)

// ErrWorkloadPortRefused indicates that an OpenPort stream upgraded cleanly
// (HTTP 101 with X-Silo-Port-Status: refused) because no guest process was
// listening on the target loopback port. It is strictly distinct from engine
// *types.APIError values such as NotFound or Unavailable.
var ErrWorkloadPortRefused = errors.New("guest workload port refused")

// AsAPIError extracts a sanitized engine *types.APIError from err when present.
func AsAPIError(err error) (*types.APIError, bool) {
	e, ok := errors.AsType[*types.APIError](err)
	return e, ok && e != nil
}

// IsAPIError reports whether err carries a *types.APIError with the given code.
func IsAPIError(err error, code types.ErrorCode) bool {
	e, ok := AsAPIError(err)
	return ok && e.Code == code
}

// IsRetryable reports whether err is a Retryable *types.APIError.
func IsRetryable(err error) bool {
	e, ok := AsAPIError(err)
	return ok && e.Recovery == types.RecoveryRetryable && e.Code.Recovery() == e.Recovery
}

// IsOutcomeUnknown reports whether err is an OutcomeUnknown *types.APIError
// whose side-effect status must be reconciled via TargetID before retrying.
func IsOutcomeUnknown(err error) bool {
	e, ok := AsAPIError(err)
	return ok && (e.Recovery == types.RecoveryOutcomeUnknown || e.Code == types.ErrCodeOutcomeUnknown)
}

// SealSecretBundleForNamespace seals bundle offline for pub using the
// canonical namespace-bound AAD ([]byte(namespace)).
func SealSecretBundleForNamespace(pub types.EgressPublicKey, namespace string, bundle types.SecretBundle) ([]byte, error) {
	if namespace == "" || strings.TrimSpace(namespace) != namespace || !utf8.ValidString(namespace) || strings.ContainsAny(namespace, "\x00\r\n\t") {
		return nil, errors.New("invalid namespace")
	}
	return types.SealSecretBundle(pub, bundle, []byte(namespace))
}

// MintCapability validates and signs an offline-verifiable Ed25519 Capability
// token.
func MintCapability(privateKey ed25519.PrivateKey, cap types.Capability) (string, error) {
	return types.SignCapability(privateKey, cap)
}
