package types

import (
	"crypto/ed25519"
	"time"
)

// CapabilityTokenVersion prefixes compact offline-verifiable capability tokens.
const CapabilityTokenVersion = "v1"

// Action identifies a fine-grained remote operation authorized by a Capability.
type Action string

const (
	ActionSandboxCreate    Action = "sandbox:create"
	ActionSandboxRead      Action = "sandbox:read"
	ActionSandboxFork      Action = "sandbox:fork"
	ActionSandboxRenew     Action = "sandbox:renew"
	ActionSandboxSetEgress Action = "sandbox:set_egress"
	ActionSandboxCapture   Action = "sandbox:capture"
	ActionSandboxPause     Action = "sandbox:pause"
	ActionSandboxResume    Action = "sandbox:resume"
	ActionSandboxDestroy   Action = "sandbox:destroy"
	ActionSnapshotRead     Action = "snapshot:read"
	ActionSnapshotDelete   Action = "snapshot:delete"
	ActionSessionOpen      Action = "session:open"
	ActionPortOpen         Action = "port:open"
)

// Valid reports whether a is a defined Action.
func (a Action) Valid() bool {
	panic("unimplemented")
}

// Capability is a self-contained, offline-verifiable authorization payload
// scoped to a single registration-free namespace. It intentionally omits
// Sandbox.Revision so credentials remain valid across Renew, SetEgress, and
// Pause/Resume cycles until ExpiresAt or Destroy.
type Capability struct {
	KeyID             string    `json:"kid"`
	Namespace         string    `json:"ns"`
	ExpiresAt         time.Time `json:"exp"`
	Actions           []Action  `json:"act"`
	SandboxID         string    `json:"sid,omitempty"`
	AllowedPorts      []uint16  `json:"ports,omitempty"`
	AllowWakeOnAccess bool      `json:"wake,omitempty"`
	AllowAutoRenew    bool      `json:"renew,omitempty"`
}

// Validate verifies required fields, action validity, non-zero port bounds, and
// token expiration against now.
func (c Capability) Validate(now time.Time) error {
	panic("unimplemented")
}

// Permits reports whether c authorizes action on the optional sandboxID and
// guest port (port is checked only for ActionPortOpen).
func (c Capability) Permits(action Action, sandboxID string, port uint16) bool {
	panic("unimplemented")
}

// CapabilityKeyResolver resolves trusted Ed25519 verification keys by KeyID
// without consulting any external account database.
type CapabilityKeyResolver interface {
	PublicKey(keyID string) (ed25519.PublicKey, bool)
}

// SignCapability validates cap and produces a compact Ed25519-signed token
// formatted as "v1.<base64url(payload)>.<base64url(signature)>".
func SignCapability(privateKey ed25519.PrivateKey, cap Capability) (string, error) {
	panic("unimplemented")
}

// VerifyCapability parses token, verifies its Ed25519 signature offline using
// keys, and validates expiration and structural invariants against now.
func VerifyCapability(token string, keys CapabilityKeyResolver, now time.Time) (Capability, error) {
	panic("unimplemented")
}
