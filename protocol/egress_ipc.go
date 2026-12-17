package protocol

import (
	"encoding/json"
	"io"

	"github.com/woxQAQ/silo/types"
)

// Method names for local UDS control IPC between core and silo-egress.
const (
	EgressIPCPing   = "ping"
	EgressIPCBind   = "bind_egress"
	EgressIPCUpdate = "update_egress"
	EgressIPCRevoke = "revoke_egress"

	MaxEgressIPCBytes = 1 << 20
)

// EgressVsockEndpoint anchors the host-side vsock endpoints handed from core
// (via runtime) to silo-egress for one Sandbox execution instance.
type EgressVsockEndpoint struct {
	SocketPath string `json:"socket_path"`
	HTTPPort   uint32 `json:"http_port"`
	SOCKS5Port uint32 `json:"socks5_port"`
}

// Validate checks that SocketPath is non-empty and proxy ports are non-zero.
func (e EgressVsockEndpoint) Validate() error {
	panic("unimplemented")
}

// BindEgressRequest binds a Sandbox execution instance's outbound policy,
// encrypted credentials, and anchored vsock endpoint in silo-egress prior to
// opening the host Admission Gate. Fail-closed on invalid SealedBlob, wildcard
// hosts, or unwritable synchronous audit log.
type BindEgressRequest struct {
	Namespace  string              `json:"namespace"`
	SandboxID  string              `json:"sandbox_id"`
	InstanceID string              `json:"instance_id"`
	Endpoint   EgressVsockEndpoint `json:"endpoint"`
	Egress     types.EgressSpec    `json:"egress"`
}

// Validate checks namespace, sandbox/instance identity, endpoint, and Egress.
func (r BindEgressRequest) Validate() error {
	panic("unimplemented")
}

// BindEgressResponse confirms active egress binding in silo-egress.
type BindEgressResponse struct {
	Bound       bool `json:"bound"`
	ActiveRules int  `json:"active_rules"`
}

// UpdateEgressRequest atomically swaps a running Sandbox instance's outbound
// allowlist and encrypted credentials in silo-egress memory (SetEgress) and
// severs live outbound flows that violate the new policy or removed secrets.
type UpdateEgressRequest struct {
	Namespace  string           `json:"namespace"`
	SandboxID  string           `json:"sandbox_id"`
	InstanceID string           `json:"instance_id"`
	Egress     types.EgressSpec `json:"egress"`
}

// Validate checks namespace, sandbox/instance identity, and Egress.
func (r UpdateEgressRequest) Validate() error {
	panic("unimplemented")
}

// UpdateEgressResponse confirms atomic swap and reports severed outbound flows.
type UpdateEgressResponse struct {
	Updated      bool   `json:"updated"`
	ActiveRules  int    `json:"active_rules"`
	SeveredFlows uint64 `json:"severed_flows"`
}

// RevokeEgressRequest revokes an instance's egress binding and terminates all
// active outbound connections before the Sandbox leaves running state.
type RevokeEgressRequest struct {
	SandboxID  string `json:"sandbox_id"`
	InstanceID string `json:"instance_id"`
}

// Validate checks that SandboxID and InstanceID are non-empty.
func (r RevokeEgressRequest) Validate() error {
	panic("unimplemented")
}

// RevokeEgressResponse confirms revocation and reports severed outbound flows.
type RevokeEgressResponse struct {
	Revoked      bool   `json:"revoked"`
	SeveredFlows uint64 `json:"severed_flows"`
}

// EgressBindingSummary identifies one live instance binding held in silo-egress
// memory for startup reconciliation and hot-adoption verification.
type EgressBindingSummary struct {
	Namespace  string `json:"namespace"`
	SandboxID  string `json:"sandbox_id"`
	InstanceID string `json:"instance_id"`
}

// EgressPingResponse reports silo-egress readiness, public sealing key, public
// MITM CA certificate, audit health, and currently active bindings.
type EgressPingResponse struct {
	Ready        bool                   `json:"ready"`
	PublicKey    types.EgressPublicKey  `json:"public_key"`
	CAPEM        string                 `json:"ca_pem"`
	AuditHealthy bool                   `json:"audit_healthy"`
	Bindings     []EgressBindingSummary `json:"bindings,omitempty"`
}

// EgressIPCRequest is the length-prefixed JSON envelope sent by core to
// silo-egress over the local control UDS.
type EgressIPCRequest struct {
	ID      string          `json:"id"`
	Method  string          `json:"method"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// EgressIPCResponse is the length-prefixed JSON envelope returned by
// silo-egress to core over the local control UDS.
type EgressIPCResponse struct {
	ID      string          `json:"id"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Error   *types.APIError `json:"error,omitempty"`
}

// NewEgressIPCRequest marshals payload into an EgressIPCRequest envelope.
func NewEgressIPCRequest(id, method string, payload any) (*EgressIPCRequest, error) {
	panic("unimplemented")
}

// DecodeEgressIPCPayload unmarshals an IPC payload into dst.
func DecodeEgressIPCPayload(raw json.RawMessage, dst any) error {
	panic("unimplemented")
}

// ReadEgressIPCRequest decodes one 4-byte big-endian length-prefixed JSON
// request from r, enforcing 1 <= len <= MaxEgressIPCBytes before allocating the
// payload buffer.
func ReadEgressIPCRequest(r io.Reader) (*EgressIPCRequest, error) {
	panic("unimplemented")
}

// WriteEgressIPCRequest encodes req as a 4-byte big-endian length-prefixed JSON
// message to w after enforcing MaxEgressIPCBytes.
func WriteEgressIPCRequest(w io.Writer, req *EgressIPCRequest) error {
	panic("unimplemented")
}

// ReadEgressIPCResponse decodes one 4-byte big-endian length-prefixed JSON
// response from r, enforcing 1 <= len <= MaxEgressIPCBytes before allocating
// the payload buffer.
func ReadEgressIPCResponse(r io.Reader) (*EgressIPCResponse, error) {
	panic("unimplemented")
}

// WriteEgressIPCResponse encodes resp as a 4-byte big-endian length-prefixed
// JSON message to w after enforcing MaxEgressIPCBytes.
func WriteEgressIPCResponse(w io.Writer, resp *EgressIPCResponse) error {
	panic("unimplemented")
}
