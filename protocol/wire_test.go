package protocol_test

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
	"testing/iotest"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type vector struct {
	Name  string `json:"name"`
	Wire  string `json:"wire_hex"`
	Frame struct {
		protocol.Frame

		DataHex string `json:"data_hex"`
	} `json:"frame"`
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestGuestWireVectors(t *testing.T) {
	f, err := os.Open("testdata/wire_v1_golden.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var vectors struct {
		Canonical  []vector `json:"canonical_encode"`
		Equivalent []vector `json:"decode_equivalence"`
		Invalid    []vector `json:"invalid_wire"`
	}
	dec := json.NewDecoder(f)
	dec.UseNumber()
	dec.DisallowUnknownFields()
	if err := dec.Decode(&vectors); err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors.Invalid {
		if _, err := protocol.ReadFrame(bytes.NewReader(unhex(t, v.Wire))); err == nil || errors.Is(err, io.EOF) {
			t.Errorf("%s: missing framing error", v.Name)
		}
	}
	for i, v := range append(vectors.Canonical, vectors.Equivalent...) {
		t.Run(v.Name, func(t *testing.T) {
			wire := unhex(t, v.Wire)
			want := v.Frame.Frame
			if v.Frame.DataHex != "" {
				want.Data = unhex(t, v.Frame.DataHex)
			}
			got, err := protocol.ReadFrame(iotest.OneByteReader(bytes.NewReader(wire)))
			if err != nil || !reflect.DeepEqual(got, &want) {
				t.Fatalf("decoded %+v, want %+v: %v", got, want, err)
			}
			if i < len(vectors.Canonical) {
				var buf bytes.Buffer
				if err := protocol.WriteFrame(&buf, &want); err != nil || !bytes.Equal(buf.Bytes(), wire) {
					t.Fatalf("encoded %x: %v", buf.Bytes(), err)
				}
			}
		})
	}
}

func TestRejectedPrefixesDoNotConsumePayload(t *testing.T) {
	for _, prefix := range [][]byte{unhex(t, "ffffffff"), unhex(t, "0080000000800000"), unhex(t, "00000005")} {
		raw := bytes.NewReader(append(prefix, []byte("unread")...))
		if _, err := protocol.ReadFrame(raw); err == nil || raw.Len() != 6 {
			t.Fatalf("guest prefix %x consumed body", prefix)
		}
	}
	for _, n := range []uint32{0, protocol.MaxEgressIPCBytes + 1} {
		raw := bytes.NewReader(binary.BigEndian.AppendUint32(nil, n))
		if _, err := protocol.ReadEgressIPCRequest(raw); err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("IPC length %d reached body", n)
		}
	}
}

func TestWorkloadFramesPreserveGuestSemantics(t *testing.T) {
	var stream bytes.Buffer
	for _, call := range []struct {
		method  string
		request any
	}{
		{protocol.MethodWorkloadFSRm, protocol.FSRmRequest{
			Path:      "/dir",
			Recursive: false,
		}},
		{protocol.MethodWorkloadExec, protocol.ExecRequest{
			Command: "printf",
			Args:    []string{"%s", "one word"},
		}},
	} {
		params, err := protocol.EncodeParams(call.request)
		if err != nil {
			t.Fatal(err)
		}
		if err := protocol.WriteFrame(&stream, &protocol.Frame{
			ID:     call.method,
			Method: call.method,
			Params: params,
			EOF:    true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	rm, err := protocol.ReadFrame(&stream)
	if err != nil {
		t.Fatal(err)
	}
	// The guest treats a missing recursive field as permission to remove a whole tree.
	if rm.Params["recursive"] != false {
		t.Fatal("nonrecursive request would delete descendants")
	}
	exec, err := protocol.ReadFrame(&stream)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(exec.Params["argv"], []any{"%s", "one word"}) {
		t.Fatal("guest lost argument boundaries")
	}
	if _, err := protocol.ReadFrame(&stream); err != io.EOF {
		t.Fatalf("expected clean EOF: %v", err)
	}
}

func TestPortReadyLeavesRawBytesUnread(t *testing.T) {
	var stream bytes.Buffer
	ready := &protocol.Frame{
		ID:     "p",
		Method: protocol.MethodWorkloadPortForward,
		Params: map[string]any{
			"ready": true,
		},
	}
	if err := protocol.WriteFrame(&stream, ready); err != nil {
		t.Fatal(err)
	}
	raw := []byte{0, 1, 0xff, 0, 2}
	stream.Write(raw)
	frame, err := protocol.ReadFrame(&stream)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.DecodePortForwardReady(frame); err != nil || !bytes.Equal(stream.Bytes(), raw) {
		t.Fatal("lost data at frame to TCP handoff", err)
	}
	frame.Error = "refused"
	frame.EOF = true
	frame.Params = map[string]any{
		"error_code": "not_found",
	}
	_, err = protocol.DecodePortForwardReady(frame)
	if _, ok := errors.AsType[*protocol.GuestError](err); !ok {
		t.Fatal("lost workload failure")
	}
}

func TestEgressIPCValidatesIncomingPolicyBeforeBinding(t *testing.T) {
	bind := protocol.BindEgressRequest{
		Namespace:  "team",
		SandboxID:  "box",
		InstanceID: "vm1",
		Endpoint: protocol.EgressVsockEndpoint{
			SocketPath: "/run/vsock",
			HTTPPort:   2049,
			SOCKS5Port: 2050,
		},
		Egress: types.EgressSpec{
			AllowedHosts: []string{"a.example.org"},
		},
	}
	req, err := protocol.NewEgressIPCRequest("bind", protocol.EgressIPCBind, bind)
	if err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	if err := protocol.WriteEgressIPCRequest(&stream, req); err != nil {
		t.Fatal(err)
	}
	bad := bytes.Replace(stream.Bytes(), []byte("a.example.org"), []byte("*.example.org"), 1)
	if _, err := protocol.ReadEgressIPCRequest(bytes.NewReader(bad)); err == nil {
		t.Fatal("wildcard accepted from IPC peer")
	}
	got, err := protocol.ReadEgressIPCRequest(&stream)
	if err != nil {
		t.Fatal(err)
	}
	var decoded protocol.BindEgressRequest
	if err := protocol.DecodeEgressIPCPayload(got.Payload, &decoded); err != nil || !reflect.DeepEqual(decoded, bind) {
		t.Fatal("binding lost identity or policy", err)
	}
}
