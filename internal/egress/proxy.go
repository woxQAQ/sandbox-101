package egress

import (
	"io"
	"net/http"

	"github.com/woxQAQ/silo/types"
)

// ApplySecretRules verifies domain-fronting consistency (request Host and
// absolute URI authority must normalize to exact rule.Host), applies
// SecretInjectionHeader and SecretInjectionPlaceholder rules across headers,
// path/query, and bounded request body (maxBodyBytes), and returns the sorted
// names of injected headers for sanitized audit logging.
func ApplySecretRules(req *http.Request, rules []types.SecretRule, maxBodyBytes int64) ([]string, error) {
	panic("unimplemented")
}

// NewScrubbingReader wraps r in a streaming sliding-window scrubber that
// replaces any occurrence of secrets across arbitrary chunk boundaries with
// RedactedMarker so upstream responses cannot reflect plaintext credentials
// back into the untrusted guest.
func NewScrubbingReader(r io.Reader, secrets []string) io.Reader {
	panic("unimplemented")
}

// ScrubHeader replaces any reflected secret value inside upstream HTTP response
// headers with RedactedMarker.
func ScrubHeader(h http.Header, secrets []string) {
	panic("unimplemented")
}
