package application

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/e2b"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/unixsock"
	"github.com/woxQAQ/silo/types"
)

// MaintenanceOptions configures the periodic reconciliation and background GC loops.
type MaintenanceOptions struct {
	Interval   time.Duration
	GCInterval time.Duration
	GCBatch    int
}

// ServeOptions configures the business HTTP listener, local management UDS
// listener, optional TLS, and periodic maintenance cadences.
type ServeOptions struct {
	Listen      string
	Socket      string
	TLSCert     string
	TLSKey      string
	E2B         e2b.Config
	Maintenance MaintenanceOptions
}

// BusinessHandler wires the public HTTP control-plane and data-plane API handler.
func (a *App) BusinessHandler() http.Handler {
	return api.New(api.Services{
		Authentication: a.Authentication,
		Catalog:        a.Catalog,
		Sandbox:        a.Sandbox,
		Tenants:        a.Tenants,
		Dataplane:      a.Dataplane,
		Node:           a.Node,
		Credentials:    a.Credentials,
	})
}

// ManagementHandler wires the local Unix-socket node administration API handler.
func (a *App) ManagementHandler() http.Handler {
	return api.NewManagement(api.ManagementServices{
		Node:    a.Node,
		Images:  a.Images,
		GC:      a.GC,
		Sandbox: a.Sandbox,
	})
}

// E2BHandler wires the optional E2B compatibility HTTP handler.
func (a *App) E2BHandler(cfg e2b.Config) *e2b.Handler {
	return e2b.New(e2b.Services{
		Authentication: a.Authentication,
		Catalog:        a.Catalog,
		Sandbox:        a.Sandbox,
		Dataplane:      a.Dataplane,
	}, cfg)
}

// Serve binds the business HTTP and local management UDS listeners (plus the
// optional E2B adapter listener), starts periodic maintenance, and drains
// gracefully when ctx is canceled.
func (a *App) Serve(ctx context.Context, opts ServeOptions) error {
	if err := opts.E2B.Validate(); err != nil {
		return err
	}
	local, err := unixsock.ListenPrivate(opts.Socket)
	if err != nil {
		return err
	}
	defer func() {
		_ = local.Close()
	}()
	business, err := net.Listen("tcp", opts.Listen)
	if err != nil {
		return err
	}
	defer func() {
		_ = business.Close()
	}()
	var e2bListener net.Listener
	if opts.E2B.Listen != "" {
		e2bListener, err = net.Listen("tcp", opts.E2B.Listen)
		if err != nil {
			return err
		}
		defer func() {
			_ = e2bListener.Close()
		}()
	}
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	httpServer := newBusinessServer(serverCtx, a.BusinessHandler())
	localServer := newManagementServer(serverCtx, a.ManagementHandler())
	servers := []*http.Server{httpServer, localServer}
	var e2bHandler *e2b.Handler
	var e2bServer *http.Server
	if e2bListener != nil {
		e2bHandler = a.E2BHandler(opts.E2B)
		defer e2bHandler.Close()
		e2bServer = newE2BServer(serverCtx, e2bHandler, opts.TLSCert != "")
		servers = append(servers, e2bServer)
	}
	done := make(chan error, len(servers))
	go func() {
		if opts.TLSCert != "" {
			done <- httpServer.ServeTLS(business, opts.TLSCert, opts.TLSKey)
		} else {
			done <- httpServer.Serve(business)
		}
	}()
	go func() {
		done <- localServer.Serve(local)
	}()
	if e2bServer != nil {
		go func() {
			if opts.TLSCert != "" {
				done <- e2bServer.ServeTLS(e2bListener, opts.TLSCert, opts.TLSKey)
			} else {
				done <- e2bServer.Serve(e2bListener)
			}
		}()
	}
	workCtx, stopWork := context.WithCancel(ctx)
	workDone := make(chan struct{})
	go func() {
		defer close(workDone)
		a.Maintain(workCtx, opts.Maintenance)
	}()
	e2bAddr := ""
	if e2bListener != nil {
		e2bAddr = e2bListener.Addr().String()
	}
	slog.Info("Silo listening", "http", business.Addr().String(), "e2b", e2bAddr, "management", opts.Socket, "state", a.Options.StateDir, "data", a.Options.DataDir)
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-done:
	}
	a.AdmissionGate.Drain()
	stopWork()
	shutdownErr := shutdownAllServers(servers, stopServer, workDone)
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, shutdownErr)
}

// Maintain runs periodic reconciliation and optional background GC until ctx is canceled.
func (a *App) Maintain(ctx context.Context, opts MaintenanceOptions) {
	interval := opts.Interval
	if interval <= 0 {
		interval = a.Options.Interval
	}
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var collect <-chan time.Time
	if opts.GCInterval > 0 {
		gcTicker := time.NewTicker(opts.GCInterval)
		defer gcTicker.Stop()
		collect = gcTicker.C
	}
	a.runMaintenancePass(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.runMaintenancePass(ctx)
		case <-collect:
			_, err := a.GC.Collect(ctx, auth.Principal{
				Root:     true,
				TenantID: "node-admin",
			}, types.GCOptions{
				Batch:  opts.GCBatch,
				Budget: 15 * time.Second,
			})
			if err != nil && ctx.Err() == nil {
				slog.Warn("Silo collection deferred", errs.LogAttr(err))
			}
		}
	}
}

func (a *App) runMaintenancePass(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if err := a.Reconcile.RunOnce(ctx); err != nil && ctx.Err() == nil {
		slog.Warn("Silo reconciliation deferred", errs.LogAttr(err))
	}
}

func newBusinessServer(ctx context.Context, handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
}

func newManagementServer(ctx context.Context, handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
		ConnContext:       api.LocalPeerContext,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
}

func newE2BServer(ctx context.Context, handler http.Handler, hasTLS bool) *http.Server {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	if hasTLS {
		protocols.SetHTTP2(true)
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	return &http.Server{
		Handler:           handler,
		Protocols:         protocols,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
}

func shutdownAllServers(servers []*http.Server, stopServer context.CancelFunc, workDone <-chan struct{}) error {
	shutdownCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	var errs []error
	for _, srv := range servers {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			errs = append(errs, err)
			stopServer()
			_ = srv.Close()
		}
	}
	select {
	case <-workDone:
	case <-shutdownCtx.Done():
	}
	return errors.Join(errs...)
}
