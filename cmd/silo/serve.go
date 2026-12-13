package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/cli"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/ch"
	"github.com/woxQAQ/silo/internal/host/guest"
	"github.com/woxQAQ/silo/internal/unixsock"
	"github.com/woxQAQ/silo/types"
)

func newServeCommand() *cli.Command {
	return &cli.Command{
		Use:       "serve",
		Summary:   "Run the Silo control plane daemon",
		Flags:     registerServeFlags,
		Normalize: normalizeServeFlag,
		OnFlag:    handleServeFlag,
		Args:      cli.NoArgs,
		Run: func(ctx context.Context, cmd *cli.Command, _ []string) error {
			var cfg ServeConfig
			if err := loadDaemonConfig(cmd, &cfg, decodeWarmTargets); err != nil {
				return err
			}
			if err := validateServe(cfg); err != nil {
				return err
			}
			if err := configureLogging(cmd.Stderr(), cfg.LogLevel, cfg.LogFormat); err != nil {
				return err
			}
			gin.SetMode(gin.ReleaseMode)
			return runServe(ctx, cfg)
		},
	}
}

func runServe(ctx context.Context, cfg ServeConfig) (result error) {
	token, err := loadAdminToken(cfg.AdminTokenFile)
	if err != nil {
		return err
	}
	if err := resolveHostLimits(&cfg); err != nil {
		return err
	}
	backend := ch.NewCloudHypervisor(ch.CloudHypervisorOptions{
		Binary:       cfg.CloudHypervisor,
		BuildReceipt: cfg.BuildReceipt,
		CgroupRoot:   cfg.CgroupRoot,
		UID:          uint32(cfg.VMMUID),
		GID:          uint32(cfg.VMMGID),
		IOMax:        cfg.IOMax,
	})
	defer func() {
		_ = backend.Close()
	}()
	appCtx, stopApp := context.WithCancel(context.Background())
	defer stopApp()
	service, err := application.Open(buildAppOptions(appCtx, cfg, backend, token))
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		result = errors.Join(result, service.Close(closeCtx))
	}()
	return serve(ctx, cfg, service)
}

func loadAdminToken(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("--root-token-file required")
	}
	rawToken, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read administrator token: %w", err)
	}
	token := strings.TrimSpace(string(rawToken))
	if len(token) < 32 {
		return "", fmt.Errorf("administrator token must contain at least 32 characters")
	}
	return token, nil
}

func resolveHostLimits(cfg *ServeConfig) error {
	if cfg.MaxMemoryMiB == 0 {
		var memory unix.Sysinfo_t
		if err := unix.Sysinfo(&memory); err != nil {
			return err
		}
		unit := uint64(memory.Unit)
		if unit == 0 {
			unit = 1
		}
		cfg.MaxMemoryMiB = int64((memory.Totalram * unit / 5 * 4) >> 20)
	}
	if cfg.MaxVCPUs == 0 {
		cfg.MaxVCPUs = runtime.NumCPU()
	}
	return nil
}

func buildAppOptions(ctx context.Context, cfg ServeConfig, backend *ch.CloudHypervisor, token string) application.Options {
	return application.Options{
		Context:          ctx,
		StateDir:         cfg.StateDir,
		DataDir:          cfg.DataDir,
		Initialize:       cfg.Init,
		Backend:          backend,
		Guest:            guest.Client{},
		AdminToken:       token,
		MaxMemoryMiB:     cfg.MaxMemoryMiB,
		MaxVCPUs:         cfg.MaxVCPUs,
		SafetyBytes:      cfg.StorageMarginBytes,
		MaxTTL:           cfg.MaxTTL,
		PausedTTL:        cfg.PausedTTL,
		MaxWarm:          cfg.MaxWarm,
		WarmTargets:      cfg.WarmTargets,
		AuditMaxBytes:    cfg.AuditMaxBytes,
		AuditMaxArchives: cfg.AuditMaxArchives,
		AuditMaxAge:      cfg.AuditMaxAge,
		Interval:         cfg.MaintenanceInterval,
		EgressPKI: application.EgressPKIOptions{
			RootCertPath:         cfg.EgressRootCA,
			IntermediateCertPath: cfg.EgressIntermediateCert,
			IntermediateKeyPath:  cfg.EgressIntermediateKey,
		},
		EnableEgress: true,
	}
}

func serve(ctx context.Context, cfg ServeConfig, service *application.App) error {
	local, err := unixsock.ListenPrivate(cfg.Socket)
	if err != nil {
		return err
	}
	defer func() {
		_ = local.Close()
	}()
	business, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer func() {
		_ = business.Close()
	}()
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	httpServer := newBusinessServer(serverCtx, service)
	localServer := newManagementServer(serverCtx, service)
	done := make(chan error, 2)
	go func() {
		if cfg.TLSCert != "" {
			done <- httpServer.ServeTLS(business, cfg.TLSCert, cfg.TLSKey)
		} else {
			done <- httpServer.Serve(business)
		}
	}()
	go func() {
		done <- localServer.Serve(local)
	}()
	workCtx, stopWork := context.WithCancel(ctx)
	workDone := make(chan struct{})
	go func() {
		defer close(workDone)
		maintain(workCtx, cfg, service)
	}()
	slog.Info("Silo listening", "http", business.Addr().String(), "management", cfg.Socket, "state", cfg.StateDir, "data", cfg.DataDir)
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-done:
	}
	service.AdmissionGate.Drain()
	stopWork()
	httpErr, localErr := shutdownServers(httpServer, localServer, stopServer, workDone)
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, httpErr, localErr)
}

func newBusinessServer(ctx context.Context, service *application.App) *http.Server {
	return &http.Server{
		Handler: api.New(api.Services{
			Authentication: service.Authentication,
			Catalog:        service.Catalog,
			Sandbox:        service.Sandbox,
			Tenants:        service.Tenants,
			Dataplane:      service.Dataplane,
			Node:           service.Node,
			Credentials:    service.Credentials,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
}

func newManagementServer(ctx context.Context, service *application.App) *http.Server {
	return &http.Server{
		Handler: api.NewManagement(api.ManagementServices{
			Node:    service.Node,
			Images:  service.Images,
			GC:      service.GC,
			Sandbox: service.Sandbox,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
		ConnContext:       api.LocalPeerContext,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
}

func shutdownServers(httpServer, localServer *http.Server, stopServer context.CancelFunc, workDone <-chan struct{}) (error, error) {
	shutdownCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	httpErr := httpServer.Shutdown(shutdownCtx)
	localErr := localServer.Shutdown(shutdownCtx)
	if httpErr != nil || localErr != nil {
		stopServer()
	}
	if httpErr != nil {
		_ = httpServer.Close()
	}
	if localErr != nil {
		_ = localServer.Close()
	}
	select {
	case <-workDone:
	case <-shutdownCtx.Done():
	}
	return httpErr, localErr
}

func maintain(ctx context.Context, cfg ServeConfig, service *application.App) {
	ticker := time.NewTicker(cfg.MaintenanceInterval)
	defer ticker.Stop()
	var collect <-chan time.Time
	if cfg.GCInterval > 0 {
		gcTicker := time.NewTicker(cfg.GCInterval)
		defer gcTicker.Stop()
		collect = gcTicker.C
	}
	runMaintenancePass(ctx, service)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runMaintenancePass(ctx, service)
		case <-collect:
			_, err := service.GC.Collect(ctx, auth.Principal{
				Root:     true,
				TenantID: "node-admin",
			}, types.GCOptions{
				Batch:  cfg.GCBatch,
				Budget: 15 * time.Second,
			})
			if err != nil && ctx.Err() == nil {
				slog.Warn("Silo collection deferred", errs.LogAttr(err))
			}
		}
	}
}

func runMaintenancePass(ctx context.Context, service *application.App) {
	if ctx.Err() != nil {
		return
	}
	if err := service.Reconcile.RunOnce(ctx); err != nil && ctx.Err() == nil {
		slog.Warn("Silo reconciliation deferred", errs.LogAttr(err))
	}
}
