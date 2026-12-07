package dataplane

import (
	"context"
	"log/slog"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

func (ps *ProxySockets) proxyResource(ctx context.Context, binding egress.Binding) (hosttypes.Resource, error) {
	resource, err := ps.catalog.VMForProxyBinding(ctx, binding.SandboxID, binding.TenantID, binding.VSockPath)
	if err != nil {
		return hosttypes.Resource{}, err
	}
	observation, err := ps.backend.Inspect(ctx, resource)
	if err != nil {
		return resource, err
	}
	if !observation.Alive || observation.Paused || !observation.Booted {
		return resource, errs.Fail(ErrConflict, "dataplane.proxy.instance_not_running",
			slog.String("sandbox", binding.SandboxID),
			slog.String("vm", resource.VMID),
		)
	}
	return resource, nil
}

// PrepareProxySocket transfers access to the exact verified VMM socket owner.
// Both identities are anchored before changing the new portal inode.
func (ps *ProxySockets) PrepareProxySocket(ctx context.Context, binding egress.Binding, path string, info os.FileInfo) error {
	resource, err := ps.proxyResource(ctx, binding)
	if err != nil {
		return err
	}
	if path != binding.VSockPath+"_2049" && path != binding.VSockPath+"_2050" {
		return errs.Fail(ErrInvalid, "dataplane.proxy.path_outside_binding", slog.String("sandbox", binding.SandboxID))
	}
	peer, err := unix.Open(binding.VSockPath, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = unix.Close(peer)
	}()
	var identity unix.Stat_t
	if err = unix.Fstat(peer, &identity); err != nil {
		return err
	}
	if identity.Mode&unix.S_IFMT != unix.S_IFSOCK || identity.Uid == 0 || identity.Gid == 0 {
		return errs.Fail(ErrConflict, "dataplane.proxy.unprivileged_owner_required", slog.String("sandbox", binding.SandboxID))
	}
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	anchor := os.NewFile(uintptr(fd), "proxy-socket")
	defer func() {
		_ = anchor.Close()
	}()
	actual, err := anchor.Stat()
	if err != nil {
		return err
	}
	if actual.Mode()&os.ModeSocket == 0 || !os.SameFile(info, actual) || actual.Mode().Perm() != 0o600 {
		return errs.Fail(ErrConflict, "dataplane.proxy.socket_changed", slog.String("sandbox", binding.SandboxID))
	}
	if err = unix.Fchownat(fd, "", int(identity.Uid), int(identity.Gid), unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	current, err := ps.proxyResource(ctx, binding)
	if err != nil {
		return err
	}
	if current.Instance != resource.Instance || current.VMID != resource.VMID || current.RunDir != resource.RunDir {
		return errs.Fail(ErrConflict, "dataplane.proxy.vm_changed", slog.String("sandbox", binding.SandboxID))
	}
	return nil
}

// RecoverStaleSocket supplies ownership permission only. Manager independently
// proves the old listener dead and preserves replaced or reachable sockets.
func (ps *ProxySockets) RecoverStaleSocket(binding egress.Binding, path string, _ os.FileInfo) bool {
	ctx, cancel := context.WithTimeout(ps.ctx, 3*time.Second)
	defer cancel()
	if _, err := ps.proxyResource(ctx, binding); err != nil {
		return false
	}
	return path == binding.VSockPath+"_2049" || path == binding.VSockPath+"_2050"
}
