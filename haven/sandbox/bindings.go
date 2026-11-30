package sandbox

import (
	"crypto/sha256"
	"encoding/hex"
)

// BindingFingerprint is the deterministic in-process key that binds an egress
// manager binding to one configuration generation and guest socket. Both the
// activation that installs the binding and the data admission that verifies it
// recompute the same value from frozen identities, so the key survives daemon
// restarts without a long-term node signing key. It never leaves the process.
func BindingFingerprint(operationID, socket string) string {
	sum := sha256.Sum256([]byte("binding-v1\x00" + operationID + "\x00" + socket))
	return hex.EncodeToString(sum[:])
}

// PreviewPoolKey is the deterministic in-process lookup key for reusable
// preview connections of one tenant, sandbox birth, instance and
// configuration. Transport code compares this structured encoding directly.
func PreviewPoolKey(tenant, sandbox, epoch, instance, generation string) string {
	sum := sha256.Sum256([]byte("preview-pool-v1\x00" + tenant + "\x00" + sandbox + "\x00" + epoch + "\x00" + instance + "\x00" + generation))
	return hex.EncodeToString(sum[:])
}
