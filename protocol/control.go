package protocol

import (
	"bytes"
	"encoding/pem"
	"errors"
	"math"
	"strings"

	"github.com/woxQAQ/silo/types"
)

// Method names authorized exclusively on ControlVsockPort (2046).
const (
	MethodControlPing      = "ping"
	MethodControlReseed    = "reseed"
	MethodControlClockSync = "clock_sync"
	MethodControlActivate  = "activate"
	MethodControlQuiesce   = "quiesce"
	MethodControlUnquiesce = "unquiesce"
)

// Input bounds for host-to-guest control hygiene messages.
const (
	MinReseedBytes = 32
	MaxReseedBytes = 4096
	MaxCAPEMBytes  = 128 << 10
)

// ControlPingResponse acknowledges guest/agent control portal readiness.
type ControlPingResponse struct {
	Protocol int    `json:"protocol"`
	Service  string `json:"service"`
	Portal   string `json:"portal"`
}

// ControlReseedResponse reports host entropy mixed into the guest CRNG.
type ControlReseedResponse struct {
	EntropyBytes int  `json:"entropy_bytes"`
	ReseedIoctl  bool `json:"reseed_ioctl"`
}

// ControlClockSyncRequest sets guest CLOCK_REALTIME after boot, resume, or
// standby unfreeze.
type ControlClockSyncRequest struct {
	UnixSeconds uint64 `json:"unix_seconds"`
	Nanoseconds uint32 `json:"nanoseconds"`
}

// Validate checks timestamp bounds (nanoseconds < 1e9 and non-overflowing seconds).
func (r ControlClockSyncRequest) Validate() error {
	if r.UnixSeconds > math.MaxInt64 || r.Nanoseconds >= 1e9 {
		return errors.New("invalid guest clock")
	}
	return nil
}

// ControlActivateRequest performs guest identity, hygiene, and initial process
// environment activation prior to opening the host Admission Gate.
// Outbound policy lives exclusively in host silo-egress over vsock; no legacy
// network mode field exists on the wire.
type ControlActivateRequest struct {
	SandboxID      string            `json:"sandbox_id"`
	Env            map[string]string `json:"env,omitempty"`
	Workdir        string            `json:"workdir,omitempty"`
	User           string            `json:"user,omitempty"`
	CAPEM          string            `json:"ca_pem,omitempty"`
	ResetIdentity  bool              `json:"reset_identity,omitempty"`
	Hostname       string            `json:"hostname,omitempty"`
	ResetWorkloads bool              `json:"reset_workloads,omitempty"`
}

// Validate checks sandbox ID, hostname (when ResetIdentity is set), CA PEM size
// and envelope markers, and environment variable keys.
func (r ControlActivateRequest) Validate() error {
	if strings.TrimSpace(r.SandboxID) == "" || len(r.SandboxID) > MaxRequestIDLen {
		return errors.New("invalid sandbox ID")
	}
	if r.ResetIdentity {
		if len(r.Hostname) > 63 || types.ValidateExactHost(strings.ToLower(r.Hostname)) != nil {
			return errors.New("invalid guest hostname")
		}
	}
	if len(r.CAPEM) > MaxCAPEMBytes {
		return errors.New("guest CA too large")
	}
	if r.CAPEM != "" {
		block, rest := pem.Decode([]byte(r.CAPEM))
		if block == nil || block.Type != "CERTIFICATE" || len(block.Bytes) == 0 || len(rest) > 0 {
			return errors.New("invalid guest CA")
		}
	}
	return (types.GuestConfig{
		Env:     r.Env,
		Workdir: r.Workdir,
		User:    r.User,
	}).Validate()
}

// ControlActivateResponse confirms guest activation and identity state.
type ControlActivateResponse struct {
	SandboxID  string `json:"sandbox_id"`
	Hostname   string `json:"hostname,omitempty"`
	Generation uint64 `json:"generation"`
}

// ControlQuiesceRequest flushes guest buffers and optionally invokes FIFREEZE
// before VMM state capture or fork.
type ControlQuiesceRequest struct {
	FreezeFilesystem bool `json:"freeze_filesystem,omitempty"`
}

// ControlQuiesceResponse reports guest quiesce status and active workload counts.
type ControlQuiesceResponse struct {
	Quiescent        bool   `json:"quiescent"`
	InFlight         uint64 `json:"in_flight"`
	RunningProcesses uint64 `json:"running_processes"`
	Sessions         uint64 `json:"sessions"`
	Frozen           bool   `json:"frozen"`
}

// ControlUnquiesceResponse confirms FITHAW and resumption of workload admission
// after online Capture or Fork.
type ControlUnquiesceResponse struct {
	Quiescent bool `json:"quiescent"`
	Frozen    bool `json:"frozen"`
}

// NewControlPingFrame builds a control-portal readiness ping frame.
func NewControlPingFrame(id string) *Frame {
	return &Frame{
		ID:     id,
		Method: MethodControlPing,
		EOF:    true,
	}
}

// NewControlReseedFrame validates entropy length (MinReseedBytes..MaxReseedBytes)
// and builds a CRNG reseed frame carrying raw entropy bytes in Frame.Data.
func NewControlReseedFrame(id string, entropy []byte) (*Frame, error) {
	if len(entropy) < MinReseedBytes || len(entropy) > MaxReseedBytes {
		return nil, errors.New("invalid reseed entropy length")
	}
	if id == "" || len(id) > MaxRequestIDLen {
		return nil, errors.New("invalid request ID")
	}
	return &Frame{
		ID:     id,
		Method: MethodControlReseed,
		Data:   bytes.Clone(entropy),
		EOF:    true,
	}, nil
}

// NewControlClockSyncFrame validates req and builds a wall-clock sync frame.
func NewControlClockSyncFrame(id string, req ControlClockSyncRequest) (*Frame, error) {
	return requestFrame(id, MethodControlClockSync, req)
}

// NewControlActivateFrame validates req and builds a guest activation frame.
func NewControlActivateFrame(id string, req ControlActivateRequest) (*Frame, error) {
	return requestFrame(id, MethodControlActivate, req)
}

// NewControlQuiesceFrame builds a quiesce/FIFREEZE frame for Capture or Fork.
func NewControlQuiesceFrame(id string, req ControlQuiesceRequest) (*Frame, error) {
	return requestFrame(id, MethodControlQuiesce, req)
}

// NewControlUnquiesceFrame builds an unquiesce/FITHAW frame after Capture or Fork.
func NewControlUnquiesceFrame(id string) *Frame {
	return &Frame{
		ID:     id,
		Method: MethodControlUnquiesce,
		EOF:    true,
	}
}
