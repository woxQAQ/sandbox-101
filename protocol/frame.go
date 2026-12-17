// Package protocol defines wire framing and typed message contracts for Silo's
// port-isolated host-to-guest vsock channels (Control and Workload) and the
// local UDS control IPC between core and silo-egress.
package protocol

import "io"

// Vsock portal numbers, protocol version, and binary frame limits shared with
// the guest agent and protocol/testdata/wire_v1_golden.json.
const (
	ProtocolVersion = 1

	HostVsockCID          uint32 = 2
	ControlVsockPort      uint32 = 2046
	WorkloadVsockPort     uint32 = 2048
	EgressHTTPVsockPort   uint32 = 2049
	EgressSOCKS5VsockPort uint32 = 2050

	MaxFrameBytes      = 8 << 20
	MaxChunkBytes      = 64 << 10
	MinFrameTotalBytes = 6
	MinHeaderBytes     = 2
	MaxRequestIDLen    = 128
	MaxMethodLen       = 128
)

// Frame is the binary-framed RPC message exchanged over Control and Workload
// vsock streams: [4B BE total][4B BE header_len][JSON header][raw data].
// Field declaration order is part of the canonical JSON encoding contract.
type Frame struct {
	ID     string         `json:"id,omitempty"`
	Method string         `json:"method,omitempty"`
	Params map[string]any `json:"params,omitempty"`
	EOF    bool           `json:"eof,omitempty"`
	Error  string         `json:"error,omitempty"`
	Data   []byte         `json:"-"`
}

// GuestErrorCode identifies structured in-stream failure categories reported by
// guest/agent inside terminal workload or control frames. Workload-level errors
// remain in-stream statuses and do not map to engine NotFound or Unavailable.
type GuestErrorCode string

const (
	GuestErrInvalid           GuestErrorCode = "invalid"
	GuestErrNotFound          GuestErrorCode = "not_found"
	GuestErrConflict          GuestErrorCode = "conflict"
	GuestErrResourceExhausted GuestErrorCode = "resource_exhausted"
	GuestErrQuiesced          GuestErrorCode = "quiesced"
	GuestErrUnauthorized      GuestErrorCode = "unauthorized"
	GuestErrInternal          GuestErrorCode = "internal"
)

// Valid reports whether c is a defined GuestErrorCode.
func (c GuestErrorCode) Valid() bool {
	panic("unimplemented")
}

// GuestError represents a structured failure returned in a guest Frame.
type GuestError struct {
	Code    GuestErrorCode
	Message string
	Params  map[string]any
}

// Error formats the guest failure summary.
func (e *GuestError) Error() string {
	panic("unimplemented")
}

// GuestError extracts a structured GuestError from f when f.Error is non-empty.
func (f *Frame) GuestError() (*GuestError, bool) {
	panic("unimplemented")
}

// ReadFrame decodes a single binary-framed message from r. It validates
// MinFrameTotalBytes <= total <= MaxFrameBytes before allocating the payload
// buffer so malformed length prefixes cannot trigger OOM. Clean EOF before the
// first prefix byte returns io.EOF.
func ReadFrame(r io.Reader) (*Frame, error) {
	panic("unimplemented")
}

// WriteFrame encodes frame in canonical wire format to w after checking that
// the serialized total length does not exceed MaxFrameBytes.
func WriteFrame(w io.Writer, frame *Frame) error {
	panic("unimplemented")
}

// EncodeParams marshals a typed request or response struct into Frame.Params.
func EncodeParams(v any) (map[string]any, error) {
	panic("unimplemented")
}

// DecodeParams decodes Frame.Params into a typed struct pointer dst.
func DecodeParams(params map[string]any, dst any) error {
	panic("unimplemented")
}
