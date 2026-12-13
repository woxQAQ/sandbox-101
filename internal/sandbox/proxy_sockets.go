package sandbox

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	egresstypes "github.com/woxQAQ/silo/internal/egress/types"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/unixsock"
)

// ProxySockets verifies the live sandbox authority behind egress socket handoffs.
// It borrows metadata and inspection; inode mutation stays on the anchored socket.
type ProxySockets struct {
	ctx     context.Context
	catalog *Catalog
	backend hosttypes.Backend
}

func NewProxySockets(ctx context.Context, state *store.State, backend hosttypes.Backend) *ProxySockets {
	return &ProxySockets{
		ctx:     ctx,
		catalog: NewCatalog(state.Handle()),
		backend: backend,
	}
}

func (ps *ProxySockets) proxyResource(ctx context.Context, binding egresstypes.Binding) (hosttypes.Resource, error) {
	resource, err := ps.catalog.VMForProxyBinding(ctx, binding.SandboxID, binding.TenantID, binding.VSockPath)
	if err != nil {
		return hosttypes.Resource{}, err
	}
	observation, err := ps.backend.Inspect(ctx, resource)
	if err != nil {
		return resource, err
	}
	if !observation.Alive || observation.Paused || !observation.Booted {
		return resource, errs.Fail(ErrConflict, "sandbox.proxy.instance_not_running",
			slog.String("sandbox", binding.SandboxID),
			slog.String("vm", resource.VMID),
		)
	}
	return resource, nil
}

// PrepareProxySocket transfers access to the exact verified VMM socket owner.
// Both identities are anchored before changing the new portal inode.
func (ps *ProxySockets) PrepareProxySocket(ctx context.Context, binding egresstypes.Binding, path string, info os.FileInfo) error {
	resource, err := ps.proxyResource(ctx, binding)
	if err != nil {
		return err
	}
	if path != binding.VSockPath+"_2049" && path != binding.VSockPath+"_2050" {
		return errs.Fail(hosttypes.ErrInvalid, "sandbox.proxy.path_outside_binding", slog.String("sandbox", binding.SandboxID))
	}
	owner, err := unixsock.SocketOwner(binding.VSockPath)
	if errors.Is(err, unixsock.ErrNotSocket) || (err == nil && (owner.UID == 0 || owner.GID == 0)) {
		return errs.Fail(ErrConflict, "sandbox.proxy.unprivileged_owner_required", slog.String("sandbox", binding.SandboxID))
	}
	if err != nil {
		return err
	}
	if err = unixsock.ChownOwned(path, info, 0o600, owner); err != nil {
		if errors.Is(err, unixsock.ErrIdentityChanged) {
			return errs.Fail(ErrConflict, "sandbox.proxy.socket_changed", slog.String("sandbox", binding.SandboxID))
		}
		return err
	}
	current, err := ps.proxyResource(ctx, binding)
	if err != nil {
		return err
	}
	if current.Instance != resource.Instance || current.VMID != resource.VMID || current.RunDir != resource.RunDir {
		return errs.Fail(ErrConflict, "sandbox.proxy.vm_changed", slog.String("sandbox", binding.SandboxID))
	}
	return nil
}

// RecoverStaleSocket supplies ownership permission only. Manager independently
// proves the old listener dead and preserves replaced or reachable sockets.
func (ps *ProxySockets) RecoverStaleSocket(binding egresstypes.Binding, path string, _ os.FileInfo) bool {
	ctx, cancel := context.WithTimeout(ps.ctx, 3*time.Second)
	defer cancel()
	if _, err := ps.proxyResource(ctx, binding); err != nil {
		return false
	}
	return path == binding.VSockPath+"_2049" || path == binding.VSockPath+"_2050"
}
