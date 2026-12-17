// Package protocol defines wire framing and typed message contracts for Silo's
// port-isolated host-to-guest vsock channels (Control and Workload) and the
// local UDS control IPC between core and silo-egress.
package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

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
	switch c {
	case GuestErrInvalid, GuestErrNotFound, GuestErrConflict, GuestErrResourceExhausted, GuestErrQuiesced, GuestErrUnauthorized, GuestErrInternal:
		return true
	}
	return false
}

// GuestError represents a structured failure returned in a guest Frame.
type GuestError struct {
	Code    GuestErrorCode
	Message string
	Params  map[string]any
}

// Error formats the guest failure summary.
func (e *GuestError) Error() string {
	return string(e.Code) + ": " + e.Message
}

// GuestError extracts a structured GuestError from f when f.Error is non-empty.
func (f *Frame) GuestError() (*GuestError, bool) {
	if f == nil || f.Error == "" {
		return nil, false
	}
	s, _ := f.Params["error_code"].(string)
	code := GuestErrorCode(s)
	if !code.Valid() {
		code = GuestErrInternal
	}
	return &GuestError{
		Code:    code,
		Message: f.Error,
		Params:  f.Params,
	}, true
}

// ReadFrame decodes a single binary-framed message from r. It validates
// MinFrameTotalBytes <= total <= MaxFrameBytes before allocating the payload
// buffer so malformed length prefixes cannot trigger OOM. Clean EOF before the
// first prefix byte returns io.EOF.
func ReadFrame(r io.Reader) (*Frame, error) {
	total, err := readSize(r, MinFrameTotalBytes, MaxFrameBytes)
	if err != nil {
		return nil, err
	}
	h, err := readSize(r, MinHeaderBytes, total-4)
	if err != nil {
		return nil, partial(err)
	}
	header, err := readBytes(r, h)
	if err != nil {
		return nil, err
	}
	var frame Frame
	if err := decodeObject(header, &frame); err != nil {
		return nil, err
	}
	size := total - 4 - h
	if err := frame.validate(size); err != nil {
		return nil, err
	}
	if size > 0 {
		frame.Data, err = readBytes(r, size)
		if err != nil {
			return nil, err
		}
	}
	return &frame, nil
}

// WriteFrame encodes frame in canonical wire format to w after checking that
// the serialized total length does not exceed MaxFrameBytes.
func WriteFrame(w io.Writer, frame *Frame) error {
	if frame == nil {
		return errors.New("nil frame")
	}
	if err := frame.validate(len(frame.Data)); err != nil {
		return err
	}
	header, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	total := 4 + len(header) + len(frame.Data)
	if total > MaxFrameBytes {
		return errLength
	}
	var prefix [8]byte
	binary.BigEndian.PutUint32(prefix[:4], uint32(total))
	binary.BigEndian.PutUint32(prefix[4:], uint32(len(header)))
	return writeParts(w, prefix[:], header, frame.Data)
}

// EncodeParams marshals a typed request or response struct into Frame.Params.
func EncodeParams(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var params map[string]any
	if err := decodeObject(raw, &params); err != nil {
		return nil, err
	}
	return params, nil
}

// DecodeParams decodes Frame.Params into a typed struct pointer dst.
func DecodeParams(params map[string]any, dst any) error {
	if params == nil {
		params = map[string]any{}
	}
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	return decodeObject(raw, dst)
}

var errLength = errors.New("invalid wire length")

func (f *Frame) validate(size int) error {
	if len(f.ID) > MaxRequestIDLen || len(f.Method) > MaxMethodLen || size > MaxFrameBytes {
		return errLength
	}
	if f.Method == "" && size > MaxChunkBytes {
		return errLength
	}
	return nil
}

func readSize(r io.Reader, min, max int) (int, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	n := int(binary.BigEndian.Uint32(b[:]))
	if n < min || n > max {
		return 0, errLength
	}
	return n, nil
}

func partial(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Grow only as bytes arrive. A truncated peer cannot reserve the announced maximum.
func readBytes(r io.Reader, n int) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, int64(n)))
	if err != nil {
		return nil, err
	}
	if len(b) != n {
		return nil, io.ErrUnexpectedEOF
	}
	return b, nil
}

func writeParts(w io.Writer, parts ...[]byte) error {
	for _, part := range parts {
		if len(part) == 0 {
			continue
		}
		n, err := w.Write(part)
		if err != nil {
			return err
		}
		if n != len(part) {
			return io.ErrShortWrite
		}
	}
	return nil
}

func decodeObject(raw []byte, dst any) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' || !utf8.Valid(raw) {
		return errors.New("expected JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if dec.InputOffset() != int64(len(raw)) {
		return errors.New("trailing JSON data")
	}
	return nil
}

func requestFrame(id, method string, params any) (*Frame, error) {
	if id == "" || len(id) > MaxRequestIDLen {
		return nil, errors.New("invalid request ID")
	}
	if v, ok := params.(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return nil, err
		}
	}
	p, err := EncodeParams(params)
	if err != nil {
		return nil, err
	}
	return &Frame{
		ID:     id,
		Method: method,
		Params: p,
		EOF:    true,
	}, nil
}
