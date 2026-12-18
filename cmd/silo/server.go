package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/core"
)

type daemon struct {
	cfg     DaemonConfig
	service *core.Service
	stderr  io.Writer
}

func (d daemon) serve(ctx context.Context, keys *api.StaticKeyResolver) error {
	admin, err := api.NewAdminHandler(api.AdminConfig{
		Engine:          d.service,
		AllowedUIDs:     d.cfg.AdminAllowedUIDs,
		OnInternalError: d.logInternalError,
	})
	if err != nil {
		return err
	}
	business, err := api.NewBusinessHandler(api.BusinessConfig{
		Engine:          d.service,
		Keys:            keys,
		OnInternalError: d.logInternalError,
	})
	if err != nil {
		return err
	}
	uds, err := d.cfg.listenAdmin()
	if err != nil {
		return err
	}
	tcp, err := net.Listen("tcp", d.cfg.ListenAddr)
	if err != nil {
		return errors.Join(err, uds.Close())
	}
	local := api.NewAdminServer(admin)
	remote := &http.Server{
		Handler:           business,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return d.run(ctx, endpoint{local, uds}, endpoint{remote, tcp})
}

func (c DaemonConfig) listenAdmin() (*net.UnixListener, error) {
	path := c.AdminSocketPath
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	addr := &net.UnixAddr{
		Name: path,
		Net:  "unix",
	}
	ln, err := net.ListenUnix("unix", addr)
	if errors.Is(err, syscall.EADDRINUSE) {
		if err := removeStaleSocket(path); err != nil {
			return nil, err
		}
		ln, err = net.ListenUnix("unix", addr)
	}
	if err != nil {
		return nil, err
	}
	// Non-root administrators may have unrelated groups. SO_PEERCRED checks
	// the UID allowlist on every request.
	mode := os.FileMode(0o600)
	for _, uid := range c.AdminAllowedUIDs {
		if uid != 0 {
			mode = 0o666
			break
		}
	}
	if err := os.Chmod(path, mode); err != nil {
		return nil, errors.Join(err, ln.Close())
	}
	return ln, nil
}

func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	st := info.Sys().(*syscall.Stat_t)
	if info.Mode()&os.ModeSocket == 0 || int(st.Uid) != os.Geteuid() || st.Nlink != 1 {
		return syscall.EADDRINUSE
	}
	// Serialize reclaims of the same inode so competing restarts cannot
	// unlink a successor after both observe the stale socket.
	lock, err := net.ListenUnixgram("unixgram", &net.UnixAddr{
		Net:  "unixgram",
		Name: fmt.Sprintf("@silo-admin-reclaim-%d-%d", st.Dev, st.Ino),
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = lock.Close()
	}()
	// A datagram probe refuses stale sockets, but reports EPROTOTYPE even
	// for a live stream socket between bind and listen.
	probe, err := net.DialTimeout("unixgram", path, time.Second)
	if err == nil {
		_ = probe.Close()
		return syscall.EADDRINUSE
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return syscall.EADDRINUSE
	}
	current, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(info, current) {
		return syscall.EADDRINUSE
	}
	return os.Remove(path)
}

type endpoint struct {
	server   *http.Server
	listener net.Listener
}

func (d daemon) run(ctx context.Context, admin, business endpoint) error {
	workers, stop := context.WithCancel(ctx)
	defer stop()
	connections, disconnect := context.WithCancel(context.Background())
	defer disconnect()
	business.listener = &streamListener{
		Listener: business.listener,
		ctx:      connections,
	}
	var handlers sync.RWMutex
	var tasks sync.WaitGroup
	var serveErr [2]error
	for i, ep := range []endpoint{admin, business} {
		ep.server.BaseContext = func(net.Listener) context.Context {
			return connections
		}
		handler := ep.server.Handler
		ep.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.RLock()
			defer handlers.RUnlock()
			if connections.Err() == nil {
				handler.ServeHTTP(w, r)
			}
		})
		tasks.Go(func() {
			if err := ep.server.Serve(ep.listener); !errors.Is(err, http.ErrServerClosed) {
				serveErr[i] = err
			}
			stop()
		})
	}
	tasks.Go(func() {
		d.maintain(workers)
	})
	<-workers.Done()
	deadline, cancel := context.WithTimeout(context.Background(), d.cfg.ShutdownTimeout)
	defer cancel()
	var shutdown sync.WaitGroup
	var adminErr, businessErr error
	shutdown.Go(func() {
		adminErr = admin.shutdown(deadline)
	})
	shutdown.Go(func() {
		businessErr = business.shutdown(deadline)
	})
	shutdown.Wait()
	disconnect()
	tasks.Wait()
	// Shutdown excludes upgraded streams and Close does not join handlers.
	// Fence late requests and let active handlers release their service tickets.
	handlers.Lock()
	defer handlers.Unlock()
	return errors.Join(adminErr, businessErr, serveErr[0], serveErr[1])
}

func (ep endpoint) shutdown(ctx context.Context) error {
	if err := ep.server.Shutdown(ctx); err != nil {
		return errors.Join(err, ep.server.Close())
	}
	return nil
}

func (d daemon) logInternalError(requestID, pattern string, err error) {
	if d.stderr != nil {
		_, _ = fmt.Fprintf(d.stderr, "internal error request_id=%s route=%s: %v\n", requestID, pattern, err)
	}
}

func (d daemon) maintain(ctx context.Context) {
	ticker := time.NewTicker(d.cfg.MaintenanceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := d.service.RunPeriodicMaintenance(ctx); err != nil && ctx.Err() == nil {
				_, _ = fmt.Fprintf(d.stderr, "periodic maintenance: %v\n", err)
			}
		}
	}
}

// HTTP loses ownership at Hijack. Keep the TCP close hook through upgrades,
// preserving CloseWrite for the bidirectional workload bridge.
type streamListener struct {
	net.Listener

	ctx context.Context
}

func (l *streamListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &streamConn{
		TCPConn: conn.(*net.TCPConn),
		stop: context.AfterFunc(l.ctx, func() {
			_ = conn.Close()
		}),
	}, nil
}

type streamConn struct {
	*net.TCPConn

	stop func() bool
}

func (c *streamConn) Close() error {
	c.stop()
	return c.TCPConn.Close()
}
