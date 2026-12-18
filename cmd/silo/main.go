// Command silo runs the primary single-node Silo microVM sandbox daemon.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/core"
	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
)

func main() {
	if handled, code := storage.MaybeRunUnpackWorker(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	if handled, code := runtime.MaybeRunVMMLauncher(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := Run(ctx, os.Args[1:], os.Stderr)
	stop()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Run owns the service until both HTTP servers and maintenance have stopped.
func Run(ctx context.Context, args []string, stderr io.Writer) (err error) {
	c, err := LoadConfig(args)
	if err != nil {
		return err
	}
	keys, err := c.publicKeys()
	if err != nil {
		return err
	}
	resolver, err := api.NewStaticKeyResolver(keys)
	if err != nil {
		return err
	}
	svc, err := c.openService(ctx)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, svc.Close())
	}()
	if err := svc.ReconcileStartup(ctx); err != nil {
		return fmt.Errorf("startup reconciliation: %w", err)
	}
	if ctx.Err() != nil {
		return nil
	}
	d := daemon{
		cfg:     c,
		service: svc,
		stderr:  stderr,
	}
	return d.serve(ctx, resolver)
}

func (c DaemonConfig) openService(ctx context.Context) (*core.Service, error) {
	rt, err := runtime.NewCloudHypervisorManager(c.runtimeConfig())
	if err != nil {
		return nil, err
	}
	if err := rt.ValidateHost(ctx); err != nil {
		return nil, fmt.Errorf("validate host: %w", err)
	}
	fingerprint, err := rt.CompatFingerprint()
	if err != nil {
		return nil, err
	}
	if c.CompatFingerprint != "" && c.CompatFingerprint != fingerprint {
		return nil, errors.New("configured compat_fingerprint differs from host")
	}
	regCfg, err := c.storageRegistryConfig()
	if err != nil {
		return nil, err
	}
	host, err := storage.NewHostManager(storage.Config{
		DataDir:           c.DataDir,
		HostArch:          c.HostArch,
		CompatFingerprint: fingerprint,
		Unpack: storage.UnpackConfig{
			UID: &c.UnpackUID,
			GID: &c.UnpackGID,
		},
		Registry:       regCfg,
		MkfsExt4Binary: c.MkfsExt4Binary,
	})
	if err != nil {
		return nil, err
	}
	if err := c.preparePaths(); err != nil {
		return nil, err
	}
	client, err := core.NewUDSEgressClient(c.EgressSocketPath, c.EgressDialTimeout)
	if err != nil {
		return nil, err
	}
	return core.NewService(core.Config{
		HostArch:                       c.HostArch,
		TotalCapacity:                  c.TotalCapacity,
		StorePath:                      c.StorePath,
		Storage:                        host,
		Runtime:                        rt,
		Egress:                         client,
		AllowCreatePull:                c.Registry.AllowCreatePull,
		PullTimeout:                    c.Registry.PullTimeout,
		MaxConcurrentPulls:             c.Registry.MaxConcurrentPulls,
		MaxConcurrentPullsPerNamespace: c.Registry.MaxConcurrentPullsPerNamespace,
		MonitorInterval:                c.MonitorInterval,
		AutoRenewThrottle:              c.AutoRenewThrottle,
		StandbyPreemptTimeout:          c.StandbyPreemptTimeout,
	})
}

func (c DaemonConfig) preparePaths() error {
	if err := os.MkdirAll(filepath.Dir(c.StorePath), 0o700); err != nil {
		return err
	}
	// The proxy can search DataDir when RunDir lives below it. Keep the database
	// private even when it is placed directly in DataDir.
	db, err := os.OpenFile(c.StorePath, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(db.Chmod(0o600), db.Close()); err != nil {
		return err
	}
	if err := c.verifyRegistryAuthFile(); err != nil {
		return err
	}
	for dir := filepath.Dir(c.RunDir); ; dir = filepath.Dir(dir) {
		if dir == c.DataDir {
			if err := c.grantTraversal(); err != nil {
				return err
			}
		}
		var st unix.Stat_t
		if err := unix.Lstat(dir, &st); err != nil {
			return err
		}
		bit := uint32(0o001)
		if st.Gid == c.EgressGID {
			bit = 0o010
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&bit == 0 {
			return fmt.Errorf("egress group cannot traverse %s", dir)
		}
		if dir == "/" {
			return nil
		}
	}
}

// Only the dedicated data directory may be changed. Runtime owns RunDir itself.
func (c DaemonConfig) grantTraversal() error {
	dir, err := os.OpenFile(c.DataDir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = dir.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &st); err != nil {
		return err
	}
	if st.Uid != 0 || st.Mode&0o022 != 0 {
		return errors.New("unsafe data directory")
	}
	if err := dir.Chown(-1, int(c.EgressGID)); err != nil {
		return err
	}
	return dir.Chmod(0o710)
}

// Registry credentials stay private to the daemon identity and must never be
// redirected via symlinks or exposed to worker/proxy groups or other users.
func (c DaemonConfig) verifyRegistryAuthFile() error {
	if c.Registry.AuthFile == "" {
		return nil
	}
	f, err := os.OpenFile(c.Registry.AuthFile, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return fmt.Errorf("open registry auth_file: %w", err)
	}
	defer func() {
		_ = f.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return fmt.Errorf("stat registry auth_file: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || int(st.Uid) != os.Geteuid() || st.Mode&0o077 != 0 {
		return errors.New("registry auth_file must be a private regular file owned by the daemon")
	}
	if n, err := unix.Fgetxattr(int(f.Fd()), "system.posix_acl_access", nil); err == nil && n > 0 {
		return errors.New("registry auth_file must not carry POSIX access ACLs")
	}
	return nil
}
