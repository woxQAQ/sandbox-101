package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

// Session multiplexes workload RPCs on one upgraded OpenSession connection.
// A single writer owns each frame until complete, even if its caller leaves.
type Session struct {
	conn   net.Conn
	writes chan sessionWrite
	closed chan struct{}
	next   atomic.Uint64

	mu      sync.Mutex
	pending map[string]*sessionCall
	err     error
}

type sessionWrite struct {
	wire bytes.Buffer
	ack  chan struct{}
}

// Events run under Session.mu and must never wait for the application. Closing
// done publishes the terminal response and all accumulated output to waiters.
type sessionCall struct {
	id        string
	method    string
	done      chan struct{}
	event     func(*protocol.Frame) error
	readable  *sync.Cond
	processID string
	params    map[string]any
	err       error
}

func newSession(conn net.Conn) *Session {
	s := &Session{
		conn:    conn,
		writes:  make(chan sessionWrite),
		closed:  make(chan struct{}),
		pending: make(map[string]*sessionCall),
	}
	go s.readLoop()
	go s.writeLoop()
	return s
}

func (s *Session) readLoop() {
	for {
		f, err := protocol.ReadFrame(s.conn)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			_ = s.shutdown(err)
			return
		}
		s.dispatch(f)
	}
}

func (s *Session) dispatch(f *protocol.Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.pending[f.ID]
	if !ok {
		return // Late response to an abandoned RPC. IDs are never reused.
	}
	pid, _ := f.Params["process_id"].(string)
	if c == nil {
		delete(s.pending, f.ID)
		if started, _ := f.Params["started"].(bool); started && !f.EOF && pid != "" {
			go s.cancelProcess(pid)
		}
		return
	}
	if err, failed := f.GuestError(); failed {
		s.finish(c, err)
		return
	}
	if f.Method != c.method {
		s.finish(c, errors.New("unexpected workload response method"))
		return
	}
	if pid != "" {
		if c.processID != "" && c.processID != pid {
			s.finish(c, errors.New("guest process ID changed during call"))
			return
		}
		c.processID = pid
	}
	if c.event != nil {
		if err := c.event(f); err != nil {
			if !f.EOF && c.processID != "" {
				go s.cancelProcess(c.processID)
			}
			s.finish(c, err)
			return
		}
	}
	if f.EOF {
		c.params = f.Params
		s.finish(c, nil)
	}
}

// Caller holds s.mu and owns a live entry in pending.
func (s *Session) finish(c *sessionCall, err error) {
	delete(s.pending, c.id)
	c.err = err
	close(c.done)
	if c.readable != nil {
		c.readable.Broadcast()
	}
}

func (s *Session) writeLoop() {
	for {
		select {
		case <-s.closed:
			return
		case w := <-s.writes:
			_, err := w.wire.WriteTo(s.conn)
			if err != nil {
				_ = s.shutdown(err)
				return
			}
			if w.ack != nil {
				close(w.ack)
			}
		}
	}
}

func (s *Session) send(ctx context.Context, c *sessionCall, f *protocol.Frame) error {
	var w sessionWrite
	if err := protocol.WriteFrame(&w.wire, f); err != nil {
		return err
	}
	if f.Method == "" {
		w.ack = make(chan struct{})
		select {
		case <-c.done:
			return c.closedError()
		default:
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-c.done:
		return c.closedError()
	case <-ctx.Done():
		return ctx.Err()
	case s.writes <- w:
	}
	if w.ack == nil {
		return nil
	}
	select {
	case <-c.done:
		return c.closedError()
	case <-ctx.Done():
		return ctx.Err()
	case <-w.ack:
		return nil
	}
}

func (c *sessionCall) closedError() error {
	if c.err != nil {
		return c.err
	}
	return io.ErrClosedPipe
}

func (s *Session) start(ctx context.Context, c *sessionCall, req any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	params, err := protocol.EncodeParams(req)
	if err != nil {
		return err
	}
	c.id = strconv.FormatUint(s.next.Add(1), 10)
	c.done = make(chan struct{})
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return s.err
	}
	s.pending[c.id] = c
	s.mu.Unlock()
	f := &protocol.Frame{
		ID:     c.id,
		Method: c.method,
		Params: params,
		EOF:    c.method != protocol.MethodWorkloadPTYOpen && c.method != protocol.MethodWorkloadFSWrite,
	}
	if err := s.send(ctx, c, f); err != nil {
		return s.abandon(c, err, false)
	}
	return nil
}

func (s *Session) await(ctx context.Context, c *sessionCall, process bool) error {
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return s.abandon(c, ctx.Err(), process)
	}
}

func (s *Session) abandon(c *sessionCall, err error, process bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending[c.id] != c {
		return c.err
	}
	s.finish(c, err)
	if process {
		if c.processID == "" {
			// The first event assigns the process ID. Retain only the request
			// ID until then, so cancellation can race a slow spawn.
			s.pending[c.id] = nil
		} else {
			go s.cancelProcess(c.processID)
		}
	}
	return err
}

func (s *Session) cancelProcess(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.Cancel(ctx, protocol.CancelRequest{
		ProcessID: id,
	})
}

func (s *Session) rpc(ctx context.Context, method string, req, dst any) error {
	c := &sessionCall{
		method: method,
	}
	if err := s.start(ctx, c, req); err != nil {
		return err
	}
	if err := s.await(ctx, c, false); err != nil || dst == nil {
		return err
	}
	return protocol.DecodeParams(c.params, dst)
}

// Close interrupts all pending calls, including blocked terminal I/O.
func (s *Session) Close() error {
	return s.shutdown(net.ErrClosed)
}

func (s *Session) shutdown(err error) error {
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return nil
	}
	s.err = err
	close(s.closed)
	for _, c := range s.pending {
		if c != nil {
			s.finish(c, err)
		}
	}
	s.pending = nil
	s.mu.Unlock()
	return s.conn.Close()
}
