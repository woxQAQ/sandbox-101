package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

	"github.com/woxQAQ/silo/protocol"
)

// PTYStream is a full-duplex terminal. Wait and Read are independent so an
// exit notification cannot consume unread output.
type PTYStream struct {
	s       *Session
	call    sessionCall
	pid     string
	started chan struct{}
	output  bytes.Buffer
	writeMu sync.Mutex
}

// OpenPTY waits for the guest to assign a process ID. The context bounds
// startup only. Close releases the terminal independently of the session.
func (s *Session) OpenPTY(ctx context.Context, req protocol.PTYOpenRequest) (*PTYStream, error) {
	p := &PTYStream{
		s:       s,
		started: make(chan struct{}),
	}
	p.call = sessionCall{
		method:   protocol.MethodWorkloadPTYOpen,
		event:    p.receive,
		readable: sync.NewCond(&s.mu),
	}
	if err := s.start(ctx, &p.call, req); err != nil {
		return nil, err
	}
	select {
	case <-p.started:
		return p, nil
	case <-ctx.Done():
		if err := s.abandon(&p.call, ctx.Err(), true); err != nil {
			return nil, err
		}
	case <-p.call.done:
	}
	if p.pid != "" {
		return p, nil
	}
	if p.call.err != nil {
		return nil, p.call.err
	}
	return nil, errors.New("guest PTY exited without starting")
}

func (p *PTYStream) receive(f *protocol.Frame) error {
	if p.pid == "" {
		if p.call.processID == "" || f.EOF {
			return errors.New("missing guest PTY start event")
		}
		p.pid = p.call.processID
		close(p.started)
	}
	if len(f.Data) > 0 {
		// A stalled terminal must not stall the connection or grow without bound.
		if p.output.Len()+len(f.Data) > protocol.MaxFrameBytes {
			return errors.New("guest PTY output buffer full")
		}
		p.output.Write(f.Data)
		p.call.readable.Broadcast()
	}
	return nil
}

// ProcessID returns the guest process identifier assigned to this PTY.
func (p *PTYStream) ProcessID() string {
	return p.pid
}

// Read drains buffered terminal output before reporting exit or failure.
func (p *PTYStream) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	for p.output.Len() == 0 {
		select {
		case <-p.call.done:
			if p.call.err != nil {
				return 0, p.call.err
			}
			return 0, io.EOF
		default:
			p.call.readable.Wait()
		}
	}
	return p.output.Read(buf)
}

// Write sends terminal input without interleaving concurrent writes to this PTY.
func (p *PTYStream) Write(buf []byte) (int, error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	written := 0
	for len(buf) > 0 {
		n := min(len(buf), protocol.MaxChunkBytes)
		f := &protocol.Frame{
			ID:   p.call.id,
			Data: buf[:n],
		}
		if err := p.s.send(context.Background(), &p.call, f); err != nil {
			return written, err
		}
		buf = buf[n:]
		written += n
	}
	return written, nil
}

// Resize updates the guest PTY window dimensions.
func (p *PTYStream) Resize(ctx context.Context, cols, rows uint16) error {
	select {
	case <-p.call.done:
		return p.call.closedError()
	default:
		return p.s.ResizePTY(ctx, protocol.PTYResizeRequest{
			ProcessID: p.pid,
			Cols:      cols,
			Rows:      rows,
		})
	}
}

// Wait waits for exit. Canceling a wait leaves the terminal running.
func (p *PTYStream) Wait(ctx context.Context) (int, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-p.call.done:
		if p.call.err != nil {
			return 0, p.call.err
		}
		code, _, err := p.call.status()
		return code, err
	}
}

// Close releases this handle and requests cancellation of a live process.
func (p *PTYStream) Close() error {
	_ = p.s.abandon(&p.call, io.ErrClosedPipe, true)
	return nil
}
