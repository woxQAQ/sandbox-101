package host

import (
	"context"
	"net"
	"path/filepath"
)

// GuestActivation contains only guest-visible values. Host credentials remain
// in node-private host storage and egress manager memory.
type GuestActivation struct {
	SandboxID     string
	Hostname      string
	ResetIdentity bool
	KeepFrozen    bool
	Env           map[string]string
	Network       string
	CAPEM         string
}

// GuestFreeze reports the guest workload freezer state observed by a Control RPC.
type GuestFreeze struct {
	State     string
	Frozen    bool
	OpID      string
	FreezeGen uint64
}

// NeedsReclaim reports whether the guest workload latch is Frozen or Failed
// and requires an explicit reclaim thaw to return to Running.
func (f GuestFreeze) NeedsReclaim() bool {
	return f.Frozen || f.State == "failed"
}

// GuestThawMode selects how the guest releases a workload freeze.
type GuestThawMode uint8

const (
	// GuestThawOwned releases a freeze matching both OpID and FreezeGen.
	GuestThawOwned GuestThawMode = iota
	// GuestThawAbort aborts and retires OpID even if already running.
	GuestThawAbort
	// GuestThawReclaim releases an inherited or restart-recovered freeze matching FreezeGen.
	GuestThawReclaim
)

// GuestThawRequest selects how the guest should release a workload freeze.
type GuestThawRequest struct {
	Mode      GuestThawMode
	OpID      string
	FreezeGen uint64
}

// GuestSocket returns the vsock endpoint path for an already verified resource;
// it proves no ownership on its own.
func GuestSocket(resource Resource) string {
	return filepath.Join(resource.RunDir, "io", "vsock")
}

// GuestAgent exposes cooperation with the guest agent on the admitted
// resource's management socket. Guest replies prove only that a specific agent
// answered a specific request on the candidate resource; they do not establish
// resource ownership, do not authorize responsibility retirement, and cannot
// replace the durable step receipts the host workflows verify.
type GuestAgent interface {
	// Info verifies the Workload portal answers protocol version 1 and reports
	// active, unquiesced, unfrozen readiness on the candidate resource.
	Info(ctx context.Context, resource Resource) error
	// Activate delivers sandbox identity, hostname, environment, network mode
	// and egress CA to the Control portal. ResetIdentity asks the guest to
	// regenerate machine identity for a forked branch. KeepFrozen keeps an
	// existing freeze intact or gates admission until releaseWorkload.
	Activate(ctx context.Context, resource Resource, activation GuestActivation) (GuestFreeze, error)
	// Freeze acquires idempotent workload freeze ownership for opID and waits
	// until the guest workload cgroup confirms frozen 1.
	Freeze(ctx context.Context, resource Resource, opID string) (GuestFreeze, error)
	// Thaw releases workload freeze ownership (normal, abort, or reclaim) and
	// waits until the guest workload cgroup confirms frozen 0.
	Thaw(ctx context.Context, resource Resource, req GuestThawRequest) (GuestFreeze, error)
	// SyncClock synchronizes guest CLOCK_REALTIME on the Control portal with a
	// fresh timestamp sampled after connection setup.
	SyncClock(ctx context.Context, resource Resource) error
	// PrepareTemplate asks the Control portal to freeze, drain, scrub, and sync
	// for template capture. The guest must explicitly confirm prepared,
	// quiescent, and frozen state; without that confirmation capture must not proceed.
	PrepareTemplate(ctx context.Context, resource Resource) error
	// Exec runs one warmup command on the Workload portal. Exit status zero
	// confirms success; a nonzero exit fails the warmup, and a missing exit
	// status yields ErrUnknown.
	Exec(ctx context.Context, resource Resource, command string) error
	// Connect opens a raw stream to the Workload portal of the candidate
	// resource. On success the caller owns the connection and must close it.
	Connect(ctx context.Context, resource Resource) (net.Conn, error)
	// Forward opens a Workload stream and negotiates port forwarding to the
	// guest TCP port before returning. On success the stream is fully raw
	// duplex, the caller owns the connection and must close it.
	Forward(ctx context.Context, resource Resource, port int) (net.Conn, error)
}
