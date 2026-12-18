package sdk

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

// ExecResult holds the buffered output and exit status of a guest process.
type ExecResult struct {
	ProcessID string
	ExitCode  int
	Stdout    []byte
	Stderr    []byte
	TimedOut  bool
}

// Info queries guest workload portal runtime metadata.
func (s *Session) Info(ctx context.Context) (protocol.WorkloadInfoResponse, error) {
	var info protocol.WorkloadInfoResponse
	err := s.rpc(ctx, protocol.MethodWorkloadInfo, struct{}{}, &info)
	return info, err
}

// Exec captures output until completion. Cancellation returns partial output
// and attempts to stop an attached process. Persistent shell commands have no
// independently cancellable process ID.
func (s *Session) Exec(ctx context.Context, req protocol.ExecRequest) (ExecResult, error) {
	var result ExecResult
	if req.TimeoutMs > 0 && req.TimeoutMs <= math.MaxInt64/uint64(time.Millisecond) {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMs)*time.Millisecond)
		defer cancel()
	}
	c := &sessionCall{
		method: protocol.MethodWorkloadExec,
		event:  result.collect,
	}
	err := s.start(ctx, c, req)
	if err == nil {
		err = s.await(ctx, c, req.SessionID == "" && !req.Detach)
	}
	result.ProcessID = c.processID
	if err != nil {
		result.TimedOut = errors.Is(err, context.DeadlineExceeded)
		return result, err
	}
	if result.ProcessID == "" {
		return result, errors.New("missing guest process ID")
	}
	if req.Detach {
		return result, nil
	}
	result.ExitCode, result.TimedOut, err = c.status()
	return result, err
}

func (r *ExecResult) collect(f *protocol.Frame) error {
	if len(f.Data) == 0 {
		return nil
	}
	switch f.Params["stream"] {
	case "stdout":
		r.Stdout = append(r.Stdout, f.Data...)
	case "stderr":
		r.Stderr = append(r.Stderr, f.Data...)
	default:
		return errors.New("missing or invalid exec output stream")
	}
	return nil
}

func (c *sessionCall) status() (int, bool, error) {
	var status struct {
		ExitCode *int `json:"exit_code"`
		TimedOut bool `json:"timed_out"`
	}
	if err := protocol.DecodeParams(c.params, &status); err != nil {
		return 0, false, err
	}
	if status.ExitCode == nil {
		return 0, false, errors.New("missing guest exit code")
	}
	return *status.ExitCode, status.TimedOut, nil
}

// ResizePTY updates terminal dimensions for an active PTY process.
func (s *Session) ResizePTY(ctx context.Context, req protocol.PTYResizeRequest) error {
	return s.rpc(ctx, protocol.MethodWorkloadPTYResize, req, nil)
}

// CreateShellSession opens a persistent shell session and returns its ID.
func (s *Session) CreateShellSession(ctx context.Context, req protocol.SessionCreateRequest) (string, error) {
	var reply struct {
		ID string `json:"session_id"`
	}
	if err := s.rpc(ctx, protocol.MethodWorkloadSessionCreate, req, &reply); err != nil {
		return "", err
	}
	if reply.ID == "" {
		return "", errors.New("missing guest shell session ID")
	}
	return reply.ID, nil
}

// RemoveShellSession closes and removes a persistent shell session.
func (s *Session) RemoveShellSession(ctx context.Context, req protocol.SessionRemoveRequest) error {
	return s.rpc(ctx, protocol.MethodWorkloadSessionRemove, req, nil)
}

// Cancel requests cancellation of an in-flight guest process.
func (s *Session) Cancel(ctx context.Context, req protocol.CancelRequest) error {
	return s.rpc(ctx, protocol.MethodWorkloadCancel, req, nil)
}
