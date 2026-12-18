package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

type sessionPeer struct {
	t    *testing.T
	conn net.Conn
}

func sessionPipe(t *testing.T) (*Session, sessionPeer) {
	t.Helper()
	conn, other := net.Pipe()
	s := newSession(conn)
	t.Cleanup(func() {
		s.Close()
		other.Close()
	})
	if err := other.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return s, sessionPeer{
		t:    t,
		conn: other,
	}
}

func (p sessionPeer) read() *protocol.Frame {
	p.t.Helper()
	f, err := protocol.ReadFrame(p.conn)
	if err != nil {
		p.t.Fatal(err)
	}
	return f
}

func (p sessionPeer) send(f protocol.Frame) {
	p.t.Helper()
	if err := protocol.WriteFrame(p.conn, &f); err != nil {
		p.t.Fatal(err)
	}
}

func TestSessionCancellationBeforeSpawn(t *testing.T) {
	s, peer := sessionPipe(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		_, err := s.Exec(ctx, protocol.ExecRequest{
			Command: "sleep 60",
		})
		stopped <- err
	}()
	first := peer.read()
	cancel()
	if err := <-stopped; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	result := make(chan ExecResult, 1)
	go func() {
		r, err := s.Exec(t.Context(), protocol.ExecRequest{
			Command: "exit 7",
		})
		if err != nil {
			t.Error(err)
		}
		result <- r
	}()
	second := peer.read()
	first.EOF = false
	first.Params = map[string]any{
		"started":    true,
		"process_id": "late",
	}
	peer.send(*first)
	kill := peer.read()
	if kill.Method != protocol.MethodWorkloadCancel || kill.Params["process_id"] != "late" || kill.ID == second.ID || kill.ID == first.ID {
		t.Fatalf("misdirected cancellation: %+v", kill)
	}
	peer.send(protocol.Frame{
		ID:     second.ID,
		Method: second.Method,
		Params: map[string]any{
			"stream": "stderr",
		},
		Data: []byte("err"),
	})
	peer.send(protocol.Frame{
		ID:     first.ID,
		Method: first.Method,
		EOF:    true,
		Error:  "killed",
	})
	peer.send(protocol.Frame{
		ID:     kill.ID,
		Method: kill.Method,
		EOF:    true,
	})
	peer.send(protocol.Frame{
		ID:     second.ID,
		Method: second.Method,
		Params: map[string]any{
			"stream": "stdout",
		},
		Data: []byte("out"),
	})
	second.Params = map[string]any{
		"process_id": "live",
		"exit_code":  7,
	}
	peer.send(*second)
	got := <-result
	if got.ProcessID != "live" || got.ExitCode != 7 || string(got.Stdout) != "out" || string(got.Stderr) != "err" {
		t.Fatalf("interleaved response: %+v", got)
	}
}

func (p sessionPeer) terminal(s *Session) (*PTYStream, *protocol.Frame) {
	p.t.Helper()
	opened := make(chan *PTYStream, 1)
	go func() {
		stream, err := s.OpenPTY(p.t.Context(), protocol.PTYOpenRequest{
			Command: "sh",
		})
		if err != nil {
			p.t.Error(err)
		}
		opened <- stream
	}()
	f := p.read()
	if f.EOF {
		p.t.Fatal("terminal input closed at launch")
	}
	f.Params = map[string]any{
		"started":    true,
		"process_id": "terminal",
	}
	p.send(*f)
	stream := <-opened
	if stream == nil {
		p.t.FailNow()
	}
	return stream, f
}

func TestSessionUnreadPTYDoesNotBlockOtherCallsOrWait(t *testing.T) {
	s, peer := sessionPipe(t)
	p, f := peer.terminal(s)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	input := bytes.Repeat([]byte("xy"), protocol.MaxChunkBytes+1)
	written := make(chan error, 1)
	go func() {
		_, err := p.Write(input)
		written <- err
	}()
	var received []byte
	for len(received) < len(input) {
		chunk := peer.read()
		if chunk.ID != f.ID || chunk.Method != "" || chunk.EOF || len(chunk.Params) != 0 {
			t.Fatal("invalid terminal continuation")
		}
		received = append(received, chunk.Data...)
	}
	if err := <-written; err != nil || !bytes.Equal(received, input) {
		t.Fatalf("terminal input corrupted: %v", err)
	}
	f.Params = map[string]any{
		"stream": "stdout",
	}
	f.Data = []byte("abc")
	for range 64 {
		peer.send(*f)
	}
	stat := make(chan error, 1)
	go func() {
		_, err := s.FSStat(t.Context(), protocol.FSPathRequest{
			Path: "/missing",
		})
		stat <- err
	}()
	missing := peer.read()
	missing.Error = "missing"
	missing.Params = map[string]any{
		"error_code": "not_found",
	}
	peer.send(*missing)
	var guest *protocol.GuestError
	if !errors.As(<-stat, &guest) || guest.Code != protocol.GuestErrNotFound {
		t.Fatal("lost guest error")
	}
	peer.send(protocol.Frame{
		ID:     f.ID,
		Method: f.Method,
		EOF:    true,
		Params: map[string]any{
			"exit_code": 3,
		},
	})
	if code, err := p.Wait(t.Context()); err != nil || code != 3 {
		t.Fatalf("wait: %d %v", code, err)
	}
	if data, err := io.ReadAll(p); err != nil || !bytes.Equal(data, bytes.Repeat(f.Data, 64)) {
		t.Fatalf("lost terminal output: %v", err)
	}
}

func TestSessionCloseInterruptsPartialFrameAndTerminal(t *testing.T) {
	s, peer := sessionPipe(t)
	p, _ := peer.terminal(s)
	pending := make(chan error, 3)
	go func() {
		_, err := p.Read(make([]byte, 1))
		pending <- err
	}()
	go func() {
		_, err := p.Write([]byte("blocked"))
		pending <- err
	}()
	go func() {
		_, err := p.Wait(t.Context())
		pending <- err
	}()
	if _, err := io.ReadFull(peer.conn, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := <-pending; !errors.Is(err, net.ErrClosed) {
			t.Fatalf("unexpected close result: %v", err)
		}
	}
}

func TestSessionFailedUploadNeverCommitsPrefix(t *testing.T) {
	s, peer := sessionPipe(t)
	r, w := io.Pipe()
	defer r.Close()
	failed := make(chan error, 1)
	go func() {
		failed <- s.FSWrite(t.Context(), protocol.FSWriteRequest{
			Path: "/target",
		}, r)
	}()
	start := peer.read()
	if _, err := w.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	part := peer.read()
	if start.EOF || part.EOF || part.ID != start.ID || string(part.Data) != "partial" {
		t.Fatal("premature upload commit")
	}
	w.CloseWithError(io.ErrUnexpectedEOF)
	if err := <-failed; !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	go func() {
		failed <- s.FSWrite(t.Context(), protocol.FSWriteRequest{
			Path: "/target",
		}, bytes.NewReader(nil))
	}()
	retry := peer.read()
	if retry.ID == start.ID || retry.Method != start.Method {
		t.Fatal("failed upload sent a commit frame")
	}
	end := peer.read()
	if !end.EOF || end.ID != retry.ID {
		t.Fatal("empty file was not committed")
	}
	retry.EOF = true
	peer.send(*retry)
	if err := <-failed; err != nil {
		t.Fatal(err)
	}
}
