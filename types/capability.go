package types

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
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
	switch a {
	case ActionSandboxCreate, ActionSandboxRead, ActionSandboxFork, ActionSandboxRenew, ActionSandboxSetEgress, ActionSandboxCapture, ActionSandboxPause, ActionSandboxResume, ActionSandboxDestroy, ActionSnapshotRead, ActionSnapshotDelete, ActionSessionOpen, ActionPortOpen:
		return true
	}
	return false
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
	if requireID(c.KeyID) != nil || requireID(c.Namespace) != nil || len(c.Actions) == 0 {
		return errCapability
	}
	if c.SandboxID != "" && requireID(c.SandboxID) != nil {
		return errCapability
	}
	if !now.Before(c.ExpiresAt) || slices.Contains(c.AllowedPorts, 0) {
		return errCapability
	}
	for _, a := range c.Actions {
		if !a.Valid() {
			return errCapability
		}
	}
	return nil
}

// Permits checks action scope on a verified capability. An empty AllowedPorts
// leaves port selection unrestricted for ActionPortOpen. The caller checks
// expiration via VerifyCapability and enforces the verified namespace.
func (c Capability) Permits(action Action, sandboxID string, port uint16) bool {
	if !action.Valid() || !slices.Contains(c.Actions, action) {
		return false
	}
	if c.SandboxID != "" {
		if sandboxID != c.SandboxID {
			return false
		}
		switch action {
		case ActionSandboxCreate, ActionSnapshotRead, ActionSnapshotDelete:
			return false
		}
	}
	if action != ActionPortOpen {
		return true
	}
	return port != 0 && (len(c.AllowedPorts) == 0 || slices.Contains(c.AllowedPorts, port))
}

// CapabilityKeyResolver resolves trusted Ed25519 verification keys by KeyID
// without consulting any external account database.
type CapabilityKeyResolver interface {
	PublicKey(keyID string) (ed25519.PublicKey, bool)
}

// SignCapability validates cap and produces a compact Ed25519-signed token
// formatted as "v1.<base64url(payload)>.<base64url(signature)>".
// The signature covers the version and encoded payload joined by a dot.
func SignCapability(privateKey ed25519.PrivateKey, cap Capability) (string, error) {
	if len(privateKey) != ed25519.PrivateKeySize || cap.Validate(time.Now()) != nil {
		return "", errCapability
	}
	payload, err := json.Marshal(cap)
	if err != nil {
		return "", errCapability
	}
	body := CapabilityTokenVersion + "." + tokenEncoding.EncodeToString(payload)
	sig := ed25519.Sign(privateKey, []byte(body))
	return body + "." + tokenEncoding.EncodeToString(sig), nil
}

// VerifyCapability parses token, verifies its Ed25519 signature offline using
// keys, and validates expiration and structural invariants against now.
func VerifyCapability(token string, keys CapabilityKeyResolver, now time.Time) (Capability, error) {
	version, rest, ok := strings.Cut(token, ".")
	if !ok || version != CapabilityTokenVersion || keys == nil {
		return Capability{}, errCapability
	}
	encoded, signature, ok := strings.Cut(rest, ".")
	if !ok || len(signature) != tokenEncoding.EncodedLen(ed25519.SignatureSize) || strings.ContainsAny(token, "\r\n") {
		return Capability{}, errCapability
	}
	sig, err := tokenEncoding.DecodeString(signature)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return Capability{}, errCapability
	}
	raw, err := tokenEncoding.DecodeString(encoded)
	if err != nil {
		return Capability{}, errCapability
	}
	var issuer struct {
		KeyID string `json:"kid"`
	}
	if json.Unmarshal(raw, &issuer) != nil || requireID(issuer.KeyID) != nil {
		return Capability{}, errCapability
	}
	key, ok := keys.PublicKey(issuer.KeyID)
	if !ok || len(key) != ed25519.PublicKeySize {
		return Capability{}, errCapability
	}
	if !ed25519.Verify(key, []byte(version+"."+encoded), sig) {
		return Capability{}, errCapability
	}
	var c Capability
	if json.Unmarshal(raw, &c) != nil || c.Validate(now) != nil {
		return Capability{}, errCapability
	}
	// Require the exact representation produced by the signer. Unknown or duplicate claims cannot change scope.
	canonical, err := json.Marshal(c)
	if err != nil || !bytes.Equal(raw, canonical) {
		return Capability{}, errCapability
	}
	return c, nil
}

var (
	errCapability = errors.New("invalid or expired capability")
	tokenEncoding = base64.RawURLEncoding.Strict()
)
