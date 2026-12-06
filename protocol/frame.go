// Package protocol defines the length-prefixed JSON+binary guest RPC frame format.
//
// Wire layout:
//   - 4-byte big-endian total length N (4 < N <= MaxFrameSize)
//   - 4-byte big-endian JSON header length H (2 <= H <= N-4)
//   - H bytes of UTF-8 JSON header (id, method, params, eof, error)
//   - N-4-H bytes of raw binary payload data
package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
)

const (
	MaxFrameSize = 8 << 20
	ChunkSize    = 64 << 10
)

// Frame is a single RPC message exchanged between host and guest agent.
type Frame struct {
	ID     string         `json:"id,omitempty"`
	Method string         `json:"method,omitempty"`
	Params map[string]any `json:"params,omitempty"`
	EOF    bool           `json:"eof,omitempty"`
	Error  string         `json:"error,omitempty"`
	Data   []byte         `json:"-"`
}

// ReadFrame reads one length-delimited frame. Clean EOF before the length
// prefix returns io.EOF; any truncated frame returns io.ErrUnexpectedEOF.
func ReadFrame(r io.Reader) (*Frame, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}
	total := binary.BigEndian.Uint32(prefix[:])
	if total < 6 || total > MaxFrameSize {
		return nil, errors.New("invalid frame size")
	}
	payload := make([]byte, total)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	headerLen := binary.BigEndian.Uint32(payload[:4])
	if headerLen < 2 || headerLen > total-4 {
		return nil, errors.New("invalid frame header size")
	}
	frame := new(Frame)
	if err := json.Unmarshal(payload[4:4+headerLen], frame); err != nil {
		return nil, err
	}
	if dataLen := total - 4 - headerLen; dataLen > 0 {
		frame.Data = make([]byte, dataLen)
		copy(frame.Data, payload[4+headerLen:])
	}
	return frame, nil
}

// WriteFrame writes one length-delimited frame. Callers must serialize
// concurrent writes on the same underlying writer.
func WriteFrame(w io.Writer, f *Frame) error {
	if f == nil {
		return errors.New("nil frame")
	}
	header, err := json.Marshal(f)
	if err != nil {
		return err
	}
	total := 4 + len(header) + len(f.Data)
	if total > MaxFrameSize {
		return errors.New("invalid frame size")
	}
	var prefix [8]byte
	binary.BigEndian.PutUint32(prefix[0:4], uint32(total))
	binary.BigEndian.PutUint32(prefix[4:8], uint32(len(header)))
	for _, part := range [][]byte{
		prefix[:],
		header,
		f.Data,
	} {
		for len(part) > 0 {
			n, err := w.Write(part)
			if err != nil {
				return err
			}
			if n == 0 {
				return io.ErrShortWrite
			}
			part = part[n:]
		}
	}
	return nil
}
