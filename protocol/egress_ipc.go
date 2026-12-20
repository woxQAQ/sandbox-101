package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"strings"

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
	if strings.TrimSpace(e.SocketPath) == "" || strings.ContainsRune(e.SocketPath, 0) {
		return errIPC
	}
	if e.HTTPPort == 0 || e.SOCKS5Port == 0 || e.HTTPPort == e.SOCKS5Port {
		return errIPC
	}
	return nil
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
	if err := r.Endpoint.Validate(); err != nil {
		return err
	}
	return validatePolicy(r.Namespace, r.SandboxID, r.InstanceID, r.Egress)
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
	return validatePolicy(r.Namespace, r.SandboxID, r.InstanceID, r.Egress)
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
	return validateBinding(r.SandboxID, r.InstanceID)
}

func validateBinding(sandbox, instance string) error {
	if strings.TrimSpace(sandbox) == "" || strings.TrimSpace(instance) == "" {
		return errIPC
	}
	return nil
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
	req := &EgressIPCRequest{
		ID:     id,
		Method: method,
	}
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		req.Payload = raw
	}
	if err := req.validate(); err != nil {
		return nil, err
	}
	return req, nil
}

// DecodeEgressIPCPayload unmarshals an IPC payload into dst.
func DecodeEgressIPCPayload(raw json.RawMessage, dst any) error {
	if len(raw) > MaxEgressIPCBytes {
		return errLength
	}
	if err := decodeObject(raw, dst); err != nil {
		return err
	}
	if v, ok := dst.(interface{ Validate() error }); ok {
		return v.Validate()
	}
	return nil
}

// ReadEgressIPCRequest decodes one 4-byte big-endian length-prefixed JSON
// request from r, enforcing 1 <= len <= MaxEgressIPCBytes before allocating the
// payload buffer.
func ReadEgressIPCRequest(r io.Reader) (*EgressIPCRequest, error) {
	req := new(EgressIPCRequest)
	if err := readIPC(r, req); err != nil {
		return nil, err
	}
	return req, nil
}

// WriteEgressIPCRequest encodes req as a 4-byte big-endian length-prefixed JSON
// message to w after enforcing MaxEgressIPCBytes.
func WriteEgressIPCRequest(w io.Writer, req *EgressIPCRequest) error {
	return writeIPC(w, req)
}

// ReadEgressIPCResponse decodes one 4-byte big-endian length-prefixed JSON
// response from r, enforcing 1 <= len <= MaxEgressIPCBytes before allocating
// the payload buffer.
func ReadEgressIPCResponse(r io.Reader) (*EgressIPCResponse, error) {
	resp := new(EgressIPCResponse)
	if err := readIPC(r, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// WriteEgressIPCResponse encodes resp as a 4-byte big-endian length-prefixed
// JSON message to w after enforcing MaxEgressIPCBytes.
func WriteEgressIPCResponse(w io.Writer, resp *EgressIPCResponse) error {
	return writeIPC(w, resp)
}

var errIPC = errors.New("invalid egress IPC message")

func validatePolicy(ns, sandbox, instance string, spec types.EgressSpec) error {
	if strings.TrimSpace(ns) == "" {
		return errIPC
	}
	if err := validateBinding(sandbox, instance); err != nil {
		return err
	}
	return spec.Validate()
}

func (r *EgressIPCRequest) validate() error {
	if r == nil || strings.TrimSpace(r.ID) == "" || len(r.ID) > MaxRequestIDLen {
		return errIPC
	}
	switch r.Method {
	case EgressIPCPing:
		if len(r.Payload) == 0 {
			return nil
		}
		return DecodeEgressIPCPayload(r.Payload, &struct{}{})
	case EgressIPCBind:
		return DecodeEgressIPCPayload(r.Payload, &BindEgressRequest{})
	case EgressIPCUpdate:
		return DecodeEgressIPCPayload(r.Payload, &UpdateEgressRequest{})
	case EgressIPCRevoke:
		return DecodeEgressIPCPayload(r.Payload, &RevokeEgressRequest{})
	default:
		return errIPC
	}
}

func (r *EgressIPCResponse) validate() error {
	if r == nil || strings.TrimSpace(r.ID) == "" || len(r.ID) > MaxRequestIDLen {
		return errIPC
	}
	if r.Error != nil {
		if len(r.Payload) > 0 || !r.Error.Code.Valid() || r.Error.Recovery != r.Error.Code.Recovery() {
			return errIPC
		}
	}
	return nil
}

type ipcMessage interface{ validate() error }

func readIPC(r io.Reader, msg ipcMessage) error {
	n, err := readSize(r, 1, MaxEgressIPCBytes)
	if err != nil {
		return err
	}
	raw, err := readBytes(r, n)
	if err != nil {
		return err
	}
	if err := decodeObject(raw, msg); err != nil {
		return err
	}
	return msg.validate()
}

func writeIPC(w io.Writer, msg ipcMessage) error {
	if err := msg.validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if len(raw) > MaxEgressIPCBytes {
		return errLength
	}
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(raw)))
	return writeParts(w, prefix[:], raw)
}
