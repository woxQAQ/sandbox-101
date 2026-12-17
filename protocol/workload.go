package protocol

import (
	"errors"
)

// Method names authorized on WorkloadVsockPort (2048).
const (
	MethodWorkloadInfo          = "info"
	MethodWorkloadExec          = "exec"
	MethodWorkloadPTYOpen       = "pty_open"
	MethodWorkloadPTYResize     = "pty_resize"
	MethodWorkloadProcPS        = "proc_ps"
	MethodWorkloadProcKill      = "proc_kill"
	MethodWorkloadProcLogs      = "proc_logs"
	MethodWorkloadProcAttach    = "proc_attach"
	MethodWorkloadSessionCreate = "session_create"
	MethodWorkloadSessionList   = "session_list"
	MethodWorkloadSessionRemove = "session_rm"
	MethodWorkloadFSRead        = "fs_read"
	MethodWorkloadFSWrite       = "fs_write"
	MethodWorkloadFSStat        = "fs_stat"
	MethodWorkloadFSList        = "fs_list"
	MethodWorkloadFSMkdir       = "fs_mkdir"
	MethodWorkloadFSRm          = "fs_rm"
	MethodWorkloadFSRename      = "fs_rename"
	MethodWorkloadCancel        = "cancel"
	MethodWorkloadPortForward   = "port_forward"
)

// WorkloadInfoResponse reports workload-portal runtime status.
type WorkloadInfoResponse struct {
	Protocol  int    `json:"protocol"`
	Portal    string `json:"portal"`
	SandboxID string `json:"sandbox_id"`
	Active    bool   `json:"active"`
	Processes uint64 `json:"processes"`
	InFlight  uint64 `json:"in_flight"`
	Quiesced  bool   `json:"quiesced"`
}

// ExecRequest starts a process inside an OpenSession stream with per-call
// environment, working directory, and user overrides.
type ExecRequest struct {
	Command   string            `json:"command"`
	Args      []string          `json:"argv,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Cwd       string            `json:"cwd,omitempty"`
	User      string            `json:"user,omitempty"`
	SessionID string            `json:"session_id,omitempty"`
	Detach    bool              `json:"detach,omitempty"`
	TimeoutMs uint64            `json:"timeout_ms,omitempty"`
}

// PTYOpenRequest starts an interactive terminal session over OpenSession.
type PTYOpenRequest struct {
	Command string            `json:"command"`
	Args    []string          `json:"argv,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Cwd     string            `json:"cwd,omitempty"`
	User    string            `json:"user,omitempty"`
	Cols    uint16            `json:"cols,omitempty"`
	Rows    uint16            `json:"rows,omitempty"`
}

// PTYResizeRequest updates terminal dimensions for an active PTY process.
type PTYResizeRequest struct {
	ProcessID string `json:"process_id"`
	Cols      uint16 `json:"cols"`
	Rows      uint16 `json:"rows"`
}

// ProcKillRequest delivers a POSIX signal to a tracked guest process.
type ProcKillRequest struct {
	ProcessID string `json:"process_id"`
	Signal    int    `json:"signal,omitempty"`
}

// ProcLogsRequest reads buffered output from a detached guest process.
type ProcLogsRequest struct {
	ProcessID string `json:"process_id"`
	Follow    bool   `json:"follow,omitempty"`
	TailBytes uint64 `json:"tail_bytes,omitempty"`
}

// ProcAttachRequest attaches stdin/stdout streams to a running guest process.
type ProcAttachRequest struct {
	ProcessID string `json:"process_id"`
}

// SessionCreateRequest opens a persistent shell session inside OpenSession.
type SessionCreateRequest struct {
	Env  map[string]string `json:"env,omitempty"`
	Cwd  string            `json:"cwd,omitempty"`
	User string            `json:"user,omitempty"`
}

// SessionRemoveRequest closes and deletes a persistent shell session.
type SessionRemoveRequest struct {
	SessionID string `json:"session_id"`
}

// FSReadRequest reads a guest file slice inside OpenSession.
type FSReadRequest struct {
	Path   string `json:"path"`
	Offset uint64 `json:"offset,omitempty"`
	Length uint64 `json:"length,omitempty"`
}

// FSWriteRequest writes streamed file chunks to a guest path inside OpenSession.
type FSWriteRequest struct {
	Path     string `json:"path"`
	Mode     uint32 `json:"mode,omitempty"`
	Truncate bool   `json:"truncate,omitempty"`
}

// FSPathRequest addresses a single guest filesystem path (stat, list, mkdir).
type FSPathRequest struct {
	Path string `json:"path"`
}

// FSRmRequest removes a guest file or directory.
type FSRmRequest struct {
	Path string `json:"path"`
	// The guest defaults to recursive deletion when this field is absent.
	Recursive bool `json:"recursive"`
}

// FSRenameRequest renames or moves a guest filesystem entry.
type FSRenameRequest struct {
	Path        string `json:"path"`
	Destination string `json:"destination"`
}

// CancelRequest cancels an in-flight guest process by ProcessID.
type CancelRequest struct {
	ProcessID string `json:"process_id"`
}

// PortForwardRequest opens an exclusive raw TCP stream (OpenPort) to a
// loopback port inside the guest. After the guest replies with PortForwardReady,
// the connection switches to raw bidirectional bytes with TCP half-close.
type PortForwardRequest struct {
	Port uint16 `json:"port"`
}

// Validate checks that Port is non-zero.
func (r PortForwardRequest) Validate() error {
	if r.Port == 0 {
		return errors.New("invalid guest port")
	}
	return nil
}

// PortForwardReady is the initial reply frame payload confirming guest loopback
// connection establishment prior to raw byte streaming.
type PortForwardReady struct {
	Ready bool `json:"ready"`
}

// NewPortForwardFrame validates port and builds the initial OpenPort handshake
// frame with empty Data.
func NewPortForwardFrame(id string, port uint16) (*Frame, error) {
	return requestFrame(id, MethodWorkloadPortForward, PortForwardRequest{
		Port: port,
	})
}

// DecodePortForwardReady validates and decodes the guest ready frame for
// OpenPort, surfacing any guest in-stream failure as *GuestError.
func DecodePortForwardReady(frame *Frame) (PortForwardReady, error) {
	if err, ok := frame.GuestError(); ok {
		return PortForwardReady{}, err
	}
	if frame == nil || frame.Method != MethodWorkloadPortForward || frame.EOF || len(frame.Data) != 0 {
		return PortForwardReady{}, errors.New("invalid port handshake")
	}
	var response PortForwardReady
	if err := DecodeParams(frame.Params, &response); err != nil {
		return PortForwardReady{}, err
	}
	if !response.Ready {
		return PortForwardReady{}, errors.New("guest port not ready")
	}
	return response, nil
}
