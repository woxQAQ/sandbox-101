package sdk

import (
	"context"
	"io"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

// ExecResult holds the buffered output and exit status of a completed guest
// process executed over an OpenSession stream.
type ExecResult struct {
	ProcessID string
	ExitCode  int
	Stdout    []byte
	Stderr    []byte
	TimedOut  bool
}

// FileEntry describes a guest filesystem entry returned by FSStat or FSList.
type FileEntry struct {
	Name    string
	Path    string
	IsDir   bool
	Size    int64
	Mode    uint32
	ModTime time.Time
}

// PTYStream represents an interactive terminal stream multiplexed inside an
// OpenSession connection.
type PTYStream struct{}

// ProcessID returns the guest process identifier assigned to this PTY stream.
func (p *PTYStream) ProcessID() string {
	panic("unimplemented")
}

// Read reads terminal output bytes from the guest PTY.
func (p *PTYStream) Read(buf []byte) (int, error) {
	panic("unimplemented")
}

// Write writes terminal input bytes to the guest PTY.
func (p *PTYStream) Write(buf []byte) (int, error) {
	panic("unimplemented")
}

// Resize updates the guest PTY window dimensions.
func (p *PTYStream) Resize(ctx context.Context, cols, rows uint16) error {
	panic("unimplemented")
}

// Wait blocks until the PTY process exits or ctx expires and returns the exit
// status.
func (p *PTYStream) Wait(ctx context.Context) (int, error) {
	panic("unimplemented")
}

// Close closes the PTY stream handle.
func (p *PTYStream) Close() error {
	panic("unimplemented")
}

// Session manages multiplexed protocol.Frame RPCs (process execution,
// interactive PTYs, persistent shell sessions, and filesystem operations) over
// an upgraded OpenSession connection.
type Session struct{}

// Info queries guest workload portal runtime metadata.
func (s *Session) Info(ctx context.Context) (protocol.WorkloadInfoResponse, error) {
	panic("unimplemented")
}

// Exec runs a guest command with per-call env, cwd, and user overrides and
// returns its exit status and captured output streams.
func (s *Session) Exec(ctx context.Context, req protocol.ExecRequest) (ExecResult, error) {
	panic("unimplemented")
}

// OpenPTY launches an interactive terminal process inside the session.
func (s *Session) OpenPTY(ctx context.Context, req protocol.PTYOpenRequest) (*PTYStream, error) {
	panic("unimplemented")
}

// ResizePTY updates terminal dimensions for an active PTY process.
func (s *Session) ResizePTY(ctx context.Context, req protocol.PTYResizeRequest) error {
	panic("unimplemented")
}

// CreateShellSession opens a persistent shell session and returns its ID.
func (s *Session) CreateShellSession(ctx context.Context, req protocol.SessionCreateRequest) (string, error) {
	panic("unimplemented")
}

// RemoveShellSession closes and removes a persistent shell session.
func (s *Session) RemoveShellSession(ctx context.Context, req protocol.SessionRemoveRequest) error {
	panic("unimplemented")
}

// FSRead reads bytes from a guest file.
func (s *Session) FSRead(ctx context.Context, req protocol.FSReadRequest) ([]byte, error) {
	panic("unimplemented")
}

// FSWrite streams bytes from data into a guest file.
func (s *Session) FSWrite(ctx context.Context, req protocol.FSWriteRequest, data io.Reader) error {
	panic("unimplemented")
}

// FSStat returns metadata for a guest filesystem path.
func (s *Session) FSStat(ctx context.Context, req protocol.FSPathRequest) (FileEntry, error) {
	panic("unimplemented")
}

// FSList lists directory entries under a guest filesystem path.
func (s *Session) FSList(ctx context.Context, req protocol.FSPathRequest) ([]FileEntry, error) {
	panic("unimplemented")
}

// FSMkdir creates a directory inside the guest.
func (s *Session) FSMkdir(ctx context.Context, req protocol.FSPathRequest) error {
	panic("unimplemented")
}

// FSRm removes a file or directory inside the guest.
func (s *Session) FSRm(ctx context.Context, req protocol.FSRmRequest) error {
	panic("unimplemented")
}

// FSRename renames or moves a guest filesystem entry.
func (s *Session) FSRename(ctx context.Context, req protocol.FSRenameRequest) error {
	panic("unimplemented")
}

// Cancel requests cancellation of an in-flight guest process.
func (s *Session) Cancel(ctx context.Context, req protocol.CancelRequest) error {
	panic("unimplemented")
}

// Close closes the underlying upgraded OpenSession stream and fails any
// pending in-flight RPC calls cleanly.
func (s *Session) Close() error {
	panic("unimplemented")
}
