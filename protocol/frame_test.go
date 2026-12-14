package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"reflect"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var wire bytes.Buffer
	first := &Frame{
		ID:     "req-1",
		Method: "exec",
		Params: map[string]any{
			"command": "echo hi",
			"count":   float64(42),
		},
		EOF:  true,
		Data: []byte{0, 1, 2, 0xff},
	}
	second := &Frame{
		ID:    "req-2",
		Error: "boom",
		EOF:   true,
	}
	if err := WriteFrame(&wire, first); err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(&wire, second); err != nil {
		t.Fatal(err)
	}
	gotFirst, err := ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotFirst, first) {
		t.Fatalf("first mismatch: got %#v want %#v", gotFirst, first)
	}
	gotSecond, err := ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotSecond, second) {
		t.Fatalf("second mismatch: got %#v want %#v", gotSecond, second)
	}
	if _, err := ReadFrame(&wire); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}
}

func TestGoldenWireMatchesRust(t *testing.T) {
	var wire bytes.Buffer
	frame := &Frame{
		ID:     "a",
		Method: "ping",
		EOF:    true,
		Data:   []byte{0, 1},
	}
	if err := WriteFrame(&wire, frame); err != nil {
		t.Fatal(err)
	}
	// Fixed golden wire vector shared with guest/agent/src/wire.rs:
	// total=43 (0x2b), header_len=37 (0x25), JSON header, data=[0x00, 0x01].
	want := []byte("\x00\x00\x00\x2b\x00\x00\x00\x25" + `{"id":"a","method":"ping","eof":true}` + "\x00\x01")
	if !bytes.Equal(wire.Bytes(), want) {
		t.Fatalf("golden wire mismatch:\ngot:  %x\nwant: %x", wire.Bytes(), want)
	}
}

func TestInvalidAndBoundedFrames(t *testing.T) {
	if err := WriteFrame(io.Discard, nil); err == nil {
		t.Fatal("WriteFrame accepted nil frame")
	}
	if err := WriteFrame(io.Discard, &Frame{
		ID:   "oversized",
		Data: make([]byte, MaxFrameSize+1),
	}); err == nil {
		t.Fatal("WriteFrame accepted frame exceeding MaxFrameSize")
	}

	if _, err := ReadFrame(bytes.NewReader([]byte{0, 0})); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated length prefix returned %v, want io.ErrUnexpectedEOF", err)
	}

	var huge [4]byte
	binary.BigEndian.PutUint32(huge[:], MaxFrameSize+1)
	if _, err := ReadFrame(bytes.NewReader(huge[:])); err == nil {
		t.Fatal("ReadFrame accepted oversized frame")
	}

	var tooShort [8]byte
	binary.BigEndian.PutUint32(tooShort[0:4], 3)
	if _, err := ReadFrame(bytes.NewReader(tooShort[:])); err == nil {
		t.Fatal("ReadFrame accepted frame shorter than header length prefix")
	}

	var badHeaderLen [10]byte
	binary.BigEndian.PutUint32(badHeaderLen[0:4], 6)
	binary.BigEndian.PutUint32(badHeaderLen[4:8], 10)
	if _, err := ReadFrame(bytes.NewReader(badHeaderLen[:])); err == nil {
		t.Fatal("ReadFrame accepted header length exceeding total frame size")
	}

	var truncatedPayload [8]byte
	binary.BigEndian.PutUint32(truncatedPayload[0:4], 16)
	binary.BigEndian.PutUint32(truncatedPayload[4:8], 2)
	if _, err := ReadFrame(bytes.NewReader(truncatedPayload[:])); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated payload returned %v, want io.ErrUnexpectedEOF", err)
	}
}

type goldenFixture struct {
	CanonicalEncode   []goldenCase    `json:"canonical_encode"`
	DecodeEquivalence []goldenCase    `json:"decode_equivalence"`
	InvalidWire       []invalidVector `json:"invalid_wire"`
}

type goldenCase struct {
	Name    string      `json:"name"`
	Frame   goldenFrame `json:"frame"`
	WireHex string      `json:"wire_hex"`
}

type goldenFrame struct {
	ID      string         `json:"id"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params"`
	EOF     bool           `json:"eof"`
	Error   string         `json:"error"`
	DataHex string         `json:"data_hex"`
}

type invalidVector struct {
	Name    string `json:"name"`
	WireHex string `json:"wire_hex"`
}

func (g goldenFrame) toFrame(t *testing.T) *Frame {
	t.Helper()
	var data []byte
	if g.DataHex != "" {
		var err error
		data, err = hex.DecodeString(g.DataHex)
		if err != nil {
			t.Fatalf("decode data_hex: %v", err)
		}
	}
	return &Frame{
		ID:     g.ID,
		Method: g.Method,
		Params: g.Params,
		EOF:    g.EOF,
		Error:  g.Error,
		Data:   data,
	}
}

func TestSharedGoldenWireVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/wire_v1_golden.json")
	if err != nil {
		t.Fatalf("read golden fixture: %v", err)
	}
	var fixture goldenFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("unmarshal golden fixture: %v", err)
	}
	for _, tc := range fixture.CanonicalEncode {
		t.Run("encode/"+tc.Name, func(t *testing.T) {
			want, err := hex.DecodeString(tc.WireHex)
			if err != nil {
				t.Fatalf("decode wire_hex: %v", err)
			}
			var wire bytes.Buffer
			if err := WriteFrame(&wire, tc.Frame.toFrame(t)); err != nil {
				t.Fatalf("WriteFrame: %v", err)
			}
			if !bytes.Equal(wire.Bytes(), want) {
				t.Fatalf("wire mismatch:\ngot:  %x\nwant: %x", wire.Bytes(), want)
			}
			got, err := ReadFrame(bytes.NewReader(want))
			if err != nil {
				t.Fatalf("ReadFrame: %v", err)
			}
			if !reflect.DeepEqual(got, tc.Frame.toFrame(t)) {
				t.Fatalf("decoded mismatch: got %#v want %#v", got, tc.Frame.toFrame(t))
			}
		})
	}
	for _, tc := range fixture.DecodeEquivalence {
		t.Run("decode/"+tc.Name, func(t *testing.T) {
			wire, err := hex.DecodeString(tc.WireHex)
			if err != nil {
				t.Fatalf("decode wire_hex: %v", err)
			}
			got, err := ReadFrame(bytes.NewReader(wire))
			if err != nil {
				t.Fatalf("ReadFrame: %v", err)
			}
			if !reflect.DeepEqual(got, tc.Frame.toFrame(t)) {
				t.Fatalf("decoded mismatch: got %#v want %#v", got, tc.Frame.toFrame(t))
			}
		})
	}
	for _, tc := range fixture.InvalidWire {
		t.Run("invalid/"+tc.Name, func(t *testing.T) {
			wire, err := hex.DecodeString(tc.WireHex)
			if err != nil {
				t.Fatalf("decode wire_hex: %v", err)
			}
			if _, err := ReadFrame(bytes.NewReader(wire)); err == nil {
				t.Fatalf("expected error for invalid vector %q", tc.Name)
			}
		})
	}
}
