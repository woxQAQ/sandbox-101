package dataplane

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/syncx"
	"github.com/woxQAQ/silo/types"
)

// Domain errors describing dataplane admission, preview, proxy socket, and audit states.
var (
	ErrNotFound     = errors.New("dataplane target not found")
	ErrConflict     = errors.New("dataplane admission conflict")
	ErrIncompatible = errors.New("dataplane capability unavailable")
	ErrInvalid      = errors.New("invalid dataplane request")
)

func (p *Plane) beginCall() error {
	if !p.lifetime.Begin() {
		return errs.Fail(syncx.ErrClosing, "dataplane.begin_call")
	}
	return nil
}

// AdmitData verifies live runtime readiness outside the short configuration
// guard, then repeats lease/fence/revision checks before local admission. It
// may resume a paused sandbox, rebind after restart, and renew the lease.
func (p *Plane) AdmitData(ctx context.Context, principal auth.Principal, id string) (types.Sandbox, error) {
	return p.admit(ctx, principal, id, nil)
}

// streamAdmission pins the resource and configuration checked before dialing.
type streamAdmission struct {
	principal auth.Principal
	identity  connectionIdentity
	resource  host.Resource
}

func (p *Plane) admit(ctx context.Context, principal auth.Principal, id string, stream *streamAdmission) (types.Sandbox, error) {
	if err := p.beginCall(); err != nil {
		return types.Sandbox{}, err
	}
	defer p.lifetime.End()
	if err := p.ensureResume(ctx, principal, id); err != nil {
		return types.Sandbox{}, err
	}
	// Rebind outside sandboxLifecycleLocks because Rebind acquires that lock.
	if err := p.ensureEpochBound(ctx, principal, id); err != nil {
		return types.Sandbox{}, err
	}

	releaseLifecycle := p.sandboxLifecycleLocks.Lock(id)
	defer releaseLifecycle()
	view, err := p.catalog.Get(ctx, principal, id)
	if err != nil {
		return view, err
	}
	if err = p.catalog.RequireUnfenced(ctx, id); err != nil {
		return view, err
	}
	if view.State != types.StateRunning || !time.Now().Before(view.Deadline) {
		return view, errs.Fail(ErrConflict, "dataplane.admit.lease_inactive",
			slog.String("sandbox", id),
			slog.String("state", view.State),
		)
	}

	settings, configRev, err := sandbox.LoadSettings(ctx, p.store.Database, id)
	if err != nil {
		return view, err
	}
	resource, err := p.verifyAdmittedRuntime(ctx, view, settings, configRev)
	if err != nil {
		return view, err
	}
	if view.Policy.Mode == types.PolicyModeNone {
		if err = p.revokeEgress(id); err != nil {
			return view, err
		}
	}
	unlock := p.sandboxConfigLocks.Lock(id)
	defer unlock()
	identity := connectionIdentity{
		SandboxID:      id,
		Instance:       view.Instance,
		ActiveRevision: settings.ActiveRevision,
	}
	view, settings, configRev, err = p.finalAdmission(ctx, principal, identity)
	if err != nil {
		return view, err
	}
	view.Env = settings.GuestEnv()
	view, err = p.renewLease(ctx, view, configRev, settings)
	if err == nil && stream != nil {
		*stream = streamAdmission{
			principal: principal,
			identity:  identity,
			resource:  resource,
		}
	}
	return view, err
}

func (p *Plane) verifyAdmittedRuntime(ctx context.Context, view types.Sandbox, settings sandbox.Settings, configRev int64) (host.Resource, error) {
	vm, resource, err := p.catalog.ReadyVMForData(ctx, view)
	if err != nil {
		return host.Resource{}, err
	}
	observation, err := p.backend.Inspect(ctx, resource)
	if err != nil {
		return host.Resource{}, err
	}
	if !observation.Alive || observation.Paused || !observation.Booted {
		return host.Resource{}, errs.NewUncertain("dataplane.admit.runtime_unconfirmed",
			slog.String("sandbox", view.ID),
			slog.String("vm", vm.ID),
			slog.Bool("alive", observation.Alive),
			slog.Bool("paused", observation.Paused),
			slog.Bool("booted", observation.Booted),
		)
	}
	switch {
	case settings.Policy.Mode != types.PolicyModeDirect && observation.Network:
		return host.Resource{}, errs.NewUncertain("dataplane.admit.unexpected_nic",
			slog.String("sandbox", view.ID),
			slog.String("vm", vm.ID),
			slog.String("mode", settings.Policy.Mode),
		)
	case settings.Policy.Mode == types.PolicyModeDirect:
		if !observation.Network {
			return host.Resource{}, errs.NewUncertain("dataplane.admit.direct_nic_down",
				slog.String("sandbox", view.ID),
				slog.String("vm", vm.ID),
			)
		}
		if err = p.verifyDirectNetwork(ctx, vm, resource, settings); err != nil {
			return host.Resource{}, p.rejectNetwork(view, configRev, err)
		}
	}
	return resource, nil
}

func (p *Plane) ensureEpochBound(ctx context.Context, principal auth.Principal, id string) error {
	view, err := p.catalog.Get(ctx, principal, id)
	if err != nil {
		return err
	}
	if view.State != types.StateRunning {
		return nil
	}
	settings, configRev, err := sandbox.LoadSettings(ctx, p.store.Database, id)
	if err != nil {
		return err
	}
	if view.Fenced && settings.FenceReason != sandbox.FenceReasonRebindInProgress {
		return nil
	}
	if settings.ActiveEpoch == p.epoch && settings.FenceReason != sandbox.FenceReasonRebindInProgress {
		return nil
	}
	_, err = p.sandbox.Rebind(ctx, auth.Principal{
		TenantID: view.TenantID,
	}, id, configRev)
	return err
}

// finalAdmission verifies the original connection identity under the
// configuration guard. Verification never renews a lease during socket handoff
// or periodic connection enforcement.
func (p *Plane) finalAdmission(ctx context.Context, principal auth.Principal, identity connectionIdentity) (types.Sandbox, sandbox.Settings, int64, error) {
	id := identity.SandboxID
	if p.lifetime.Closing() {
		return types.Sandbox{}, sandbox.Settings{}, 0, errs.Fail(syncx.ErrClosing, "dataplane.final_admission")
	}
	if err := p.catalog.RequireUnfenced(ctx, id); err != nil {
		return types.Sandbox{}, sandbox.Settings{}, 0, err
	}
	view, err := p.catalog.Get(ctx, principal, id)
	if err != nil {
		return view, sandbox.Settings{}, 0, err
	}
	settings, configRev, err := sandbox.LoadSettings(ctx, p.store.Database, id)
	if err != nil {
		return view, sandbox.Settings{}, 0, err
	}
	if !p.sandboxReadyForStream(view, settings, identity) {
		return view, sandbox.Settings{}, 0, errs.Fail(ErrConflict, "dataplane.final_admission.changed", slog.String("sandbox", id))
	}
	_, resource, err := p.catalog.ReadyVMForData(ctx, view)
	if err != nil {
		return view, sandbox.Settings{}, 0, err
	}
	if settings.Policy.Mode != types.PolicyModeNone && !p.bindingMatches(id, settings, host.GuestSocket(resource)) {
		return view, sandbox.Settings{}, 0, errs.Fail(ErrConflict, "dataplane.final_admission.binding_unready", slog.String("sandbox", id))
	}
	return view, settings, configRev, nil
}

func (p *Plane) sandboxReadyForStream(view types.Sandbox, settings sandbox.Settings, identity connectionIdentity) bool {
	if p.connections.Closing() || view.State != types.StateRunning || view.Instance != identity.Instance {
		return false
	}
	return settings.ActiveRevision == identity.ActiveRevision &&
		settings.ActiveEpoch == p.epoch &&
		time.Now().Before(settings.Deadline)
}

func (p *Plane) revokeEgress(sandboxID string) error {
	if p.egress == nil {
		return nil
	}
	return p.egress.Revoke(sandboxID)
}

func (p *Plane) bindingMatches(sandboxID string, settings sandbox.Settings, vsockPath string) bool {
	if p.egress == nil {
		return false
	}
	bound, ok := p.egress.Binding(sandboxID)
	if !ok {
		return false
	}
	return bound.Mode == settings.Policy.Mode && bound.Revision == settings.ActiveRevision && bound.VSockPath == vsockPath
}

// renewLease runs only for a fresh readiness admission while the same
// configuration guard still protects the verified revision and lease.
func (p *Plane) renewLease(ctx context.Context, view types.Sandbox, configRev int64, settings sandbox.Settings) (types.Sandbox, error) {
	if settings.AutoRenew {
		deadline, err := p.sandbox.RenewActivityLease(ctx, view.ID, configRev, settings)
		if err != nil {
			return view, err
		}
		view.Deadline = deadline
		view.ConfigRevision = configRev + 1
	}
	return view, nil
}

// AdmissionError identifies a failure to hand off a newly dialed socket.
// The preview proxy preserves its HTTP status even after dialing has started.
type AdmissionError struct {
	error
}

func (e AdmissionError) Unwrap() error {
	return e.error
}

func (p *Plane) open(ctx context.Context, admission streamAdmission, port int) (net.Conn, error) {
	if err := p.beginCall(); err != nil {
		return nil, AdmissionError{err}
	}
	defer p.lifetime.End()
	if p.guest == nil {
		return nil, AdmissionError{errs.Fail(ErrIncompatible, "dataplane.open.guest_unavailable")}
	}
	identity, principal := admission.identity, admission.principal
	var conn net.Conn
	var err error
	if port == 0 {
		conn, err = p.guest.Connect(ctx, admission.resource)
	} else {
		conn, err = p.guest.Forward(ctx, admission.resource, port)
	}
	if err != nil {
		return nil, err
	}
	unlock := p.sandboxConfigLocks.Lock(identity.SandboxID)
	view, _, _, err := p.finalAdmission(ctx, principal, identity)
	if err != nil {
		unlock()
		_ = conn.Close()
		return nil, AdmissionError{err}
	}
	tracked, err := p.connections.track(conn, identity)
	unlock()
	if err != nil {
		return nil, AdmissionError{err}
	}
	go func() {
		defer p.lifetime.End()
		p.enforceLease(tracked, principal, view.Deadline)
	}()
	return tracked, nil
}

// HandoffRequest binds the route's sandbox identity to its admitted upstream
// and downstream accept operation. Accept runs only under the final guard.
type HandoffRequest struct {
	SandboxID string
	Upstream  net.Conn
	Accept    func() (net.Conn, error)
}

// Attach holds the final configuration guard while the HTTP adapter takes
// ownership of its downstream socket. A fence admitted during dial rejects the
// handoff; both endpoints enter the same revocation and lease registry.
func (p *Plane) Attach(ctx context.Context, principal auth.Principal, request HandoffRequest) (net.Conn, error) {
	id, upstream, accept := request.SandboxID, request.Upstream, request.Accept
	if err := p.beginCall(); err != nil {
		return nil, err
	}
	defer p.lifetime.End()
	up, ok := upstream.(*trackedConnection)
	if !ok || !up.BelongsTo(p.connections) || up.Identity().SandboxID != id {
		return nil, errs.Fail(ErrInvalid, "dataplane.attach.foreign_connection", slog.String("sandbox", id))
	}
	unlock := p.sandboxConfigLocks.Lock(id)
	defer unlock()
	select {
	case <-up.Done():
		return nil, errs.Fail(ErrConflict, "dataplane.attach.upstream_closed", slog.String("sandbox", id))
	default:
	}
	identity := up.Identity()
	view, _, _, err := p.finalAdmission(ctx, principal, identity)
	if err != nil {
		return nil, err
	}
	conn, err := accept()
	if err != nil {
		return nil, err
	}
	tracked, err := p.connections.track(conn, identity)
	if err != nil {
		return nil, err
	}
	go func() {
		defer p.lifetime.End()
		p.enforceLease(tracked, principal, view.Deadline)
	}()
	return tracked, nil
}

func (p *Plane) Connect(ctx context.Context, principal auth.Principal, id string) (net.Conn, error) {
	var admission streamAdmission
	if _, err := p.admit(ctx, principal, id, &admission); err != nil {
		return nil, err
	}
	return p.open(ctx, admission, 0)
}

// enforceLease sleeps until the sandbox's lease deadline (capped at 5s for
// periodic revalidation) instead of polling SQLite every 100ms per connection.
// Immediate revocation on configure/pause/release/shutdown is pushed via Connections.
func (p *Plane) enforceLease(conn *trackedConnection, principal auth.Principal, deadline time.Time) {
	identity := conn.Identity()
	const maxCheckInterval = 5 * time.Second
	for {
		wait := time.Until(deadline)
		if wait <= 0 {
			wait = time.Millisecond
		} else if wait > maxCheckInterval {
			wait = maxCheckInterval
		}
		timer := time.NewTimer(wait)
		select {
		case <-p.ctx.Done():
			timer.Stop()
			_ = conn.Close()
			return
		case <-conn.Done():
			timer.Stop()
			return
		case <-timer.C:
			unlock := p.sandboxConfigLocks.Lock(identity.SandboxID)
			view, _, _, err := p.finalAdmission(p.ctx, principal, identity)
			unlock()
			if err != nil {
				_ = conn.Close()
				return
			}
			deadline = view.Deadline
		}
	}
}
