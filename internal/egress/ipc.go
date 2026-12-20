package egress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// Set the maximum permissions before bind publishes the socket, then restore
// any requested bits masked by umask without changing process-wide state.
func listenUnix(path string, mode fs.FileMode) (*net.UnixListener, error) {
	if err := validateSocket(path, mode); err != nil {
		return nil, err
	}
	config := net.ListenConfig{
		Control: func(_, _ string, raw syscall.RawConn) error {
			var modeErr error
			err := raw.Control(func(fd uintptr) {
				modeErr = syscall.Fchmod(int(fd), uint32(mode))
			})
			return errors.Join(err, modeErr)
		},
	}
	bind := func() (net.Listener, error) {
		return config.Listen(context.Background(), "unix", path)
	}
	ln, err := bind()
	if errors.Is(err, syscall.EADDRINUSE) {
		ln, err = reclaimSocket(path, bind)
	}
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, mode); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln.(*net.UnixListener), nil
}

// The instance directory grants only write and search to the proxy. Serialize
// competing reclaims using a temporary abstract socket keyed by the stale inode,
// without requiring directory listing permission or leaving lock files behind.
func reclaimSocket(path string, bind func() (net.Listener, error)) (net.Listener, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	stat := info.Sys().(*syscall.Stat_t)
	if info.Mode()&fs.ModeSocket == 0 || int(stat.Uid) != os.Geteuid() || stat.Nlink != 1 {
		return nil, syscall.EADDRINUSE
	}
	name := fmt.Sprintf("@silo-egress-reclaim-%d-%d", stat.Dev, stat.Ino)
	lock, err := net.ListenUnixgram("unixgram", &net.UnixAddr{
		Net:  "unixgram",
		Name: name,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = lock.Close()
	}()
	// On Linux a datagram probe gets EPROTOTYPE for a bound stream socket,
	// even before listen(2), without putting a connection in its accept queue.
	probe, err := net.DialTimeout("unixgram", path, DefaultDialTimeout)
	if err == nil {
		_ = probe.Close()
		return nil, syscall.EADDRINUSE
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return nil, syscall.EADDRINUSE
	}
	if err := removeSocket(path, info); err != nil {
		return nil, err
	}
	return bind()
}

func removeSocket(path string, owned fs.FileInfo) error {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&fs.ModeSocket == 0 || !os.SameFile(owned, info) {
		return syscall.EADDRINUSE
	}
	return os.Remove(path)
}

// Server owns the control listener and its connections. The caller owns svc.
type Server struct {
	svc      *Service
	listener *net.UnixListener
	ctx      context.Context
	shutdown func() error
	started  atomic.Bool
	done     chan struct{}
}

// NewServer binds the local control socket before reporting readiness.
func NewServer(cfg Config, svc *Service) (*Server, error) {
	if svc == nil {
		return nil, errors.New("missing egress service")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	path := cfg.ControlSocketPath
	ln, err := listenUnix(path, cfg.defaults().SocketMode)
	if err != nil {
		return nil, err
	}
	ln.SetUnlinkOnClose(false)
	info, err := os.Lstat(path)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	shutdown := sync.OnceValue(func() error {
		cancel()
		return errors.Join(removeSocket(path, info), ln.Close())
	})
	return &Server{
		svc:      svc,
		listener: ln,
		ctx:      ctx,
		shutdown: shutdown,
		done:     make(chan struct{}),
	}, nil
}

// Serve drains all handlers before returning, including idle and partial frames.
func (s *Server) Serve(ctx context.Context) error {
	if !s.started.CompareAndSwap(false, true) {
		return errors.New("egress IPC server already started")
	}
	defer close(s.done)
	stop := context.AfterFunc(ctx, func() {
		_ = s.shutdown()
	})
	defer stop()
	var handlers sync.WaitGroup
	var acceptErr error
	for ctx.Err() == nil && s.ctx.Err() == nil {
		conn, err := s.listener.AcceptUnix()
		if err != nil {
			if s.ctx.Err() == nil {
				acceptErr = err
			}
			break
		}
		handlers.Go(func() {
			s.serveConn(conn)
		})
	}
	err := s.shutdown()
	handlers.Wait()
	return errors.Join(acceptErr, err)
}

// Close interrupts pending I/O and waits for in-flight requests to finish.
func (s *Server) Close() error {
	err := s.shutdown()
	if s.started.Load() {
		<-s.done
	}
	return err
}

func authorizedPeer(conn *net.UnixConn) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	var allowed bool
	err = raw.Control(func(fd uintptr) {
		cred, err := syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
		allowed = err == nil && (cred.Uid == 0 || int(cred.Uid) == os.Geteuid())
	})
	return err == nil && allowed
}

func (s *Server) serveConn(conn *net.UnixConn) {
	defer func() {
		_ = conn.Close()
	}()
	if !authorizedPeer(conn) {
		return
	}
	stop := context.AfterFunc(s.ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	for s.ctx.Err() == nil {
		req, err := protocol.ReadEgressIPCRequest(conn)
		if err != nil {
			return
		}
		result, err := s.dispatch(req)
		resp := &protocol.EgressIPCResponse{
			ID: req.ID,
		}
		if err == nil {
			resp.Payload, err = json.Marshal(result)
		}
		if err != nil {
			public := types.ToAPIError(err, req.ID)
			resp.Error = &public
		}
		if err := protocol.WriteEgressIPCResponse(conn, resp); err != nil {
			return
		}
	}
}

func (s *Server) dispatch(req *protocol.EgressIPCRequest) (any, error) {
	switch req.Method {
	case protocol.EgressIPCPing:
		return s.svc.Ping(s.ctx)
	case protocol.EgressIPCBind:
		return invoke(s.ctx, req.Payload, s.svc.BindEgress)
	case protocol.EgressIPCUpdate:
		return invoke(s.ctx, req.Payload, s.svc.UpdateEgress)
	case protocol.EgressIPCRevoke:
		return invoke(s.ctx, req.Payload, s.svc.RevokeEgress)
	default:
		return nil, types.NewError(types.ErrCodeInvalidInput, "ipc", "", nil)
	}
}

func invoke[T, R any](ctx context.Context, payload json.RawMessage, call func(context.Context, T) (R, error)) (R, error) {
	var req T
	if err := protocol.DecodeEgressIPCPayload(payload, &req); err != nil {
		var zero R
		return zero, types.NewError(types.ErrCodeInvalidInput, "ipc", "", err)
	}
	return call(ctx, req)
}

// Run owns both lifetimes so IPC stops before service keys and bindings are released.
func Run(ctx context.Context, cfg Config) (err error) {
	svc, err := NewService(cfg)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, svc.Close())
	}()
	server, err := NewServer(cfg, svc)
	if err != nil {
		return err
	}
	return server.Serve(ctx)
}
