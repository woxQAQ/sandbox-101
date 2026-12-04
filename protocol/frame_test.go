package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"
)

func TestFrameRoundTripAndBounds(t *testing.T) {
	var wire bytes.Buffer
	first := &Frame{
		ID:     "req-1",
		Method: "exec",
		Params: map[string]any{
			"command": "echo hi",
			"count":   float64(42),
		},
		EOF: true,
		Data: []byte{
			0,
			1,
			2,
			0xff,
		},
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
		Data: []byte{
			0,
			1,
		},
	}
	if err := WriteFrame(&wire, frame); err != nil {
		t.Fatal(err)
	}
	header := `{"id":"a","method":"ping","eof":true}`
	var want bytes.Buffer
	var prefix [8]byte
	binary.BigEndian.PutUint32(prefix[0:4], uint32(4+len(header)+2))
	binary.BigEndian.PutUint32(prefix[4:8], uint32(len(header)))
	want.Write(prefix[:])
	want.WriteString(header)
	want.Write([]byte{
		0,
		1,
	})
	if !bytes.Equal(wire.Bytes(), want.Bytes()) {
		t.Fatalf("golden wire mismatch:\ngot:  %x\nwant: %x", wire.Bytes(), want.Bytes())
	}
}

func TestInvalidAndTruncatedFrames(t *testing.T) {
	if _, err := ReadFrame(bytes.NewReader([]byte{
		0,
		0,
	})); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected unexpected EOF, got %v", err)
	}
	var huge [4]byte
	binary.BigEndian.PutUint32(huge[:], MaxFrameSize+1)
	if _, err := ReadFrame(bytes.NewReader(huge[:])); err == nil {
		t.Fatal("expected oversized frame rejection")
	}
}
