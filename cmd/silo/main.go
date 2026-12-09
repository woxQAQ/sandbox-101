package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/spf13/pflag"
	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host/ch"
	"github.com/woxQAQ/silo/internal/host/guest"
	"github.com/woxQAQ/silo/internal/unixsock"
	"github.com/woxQAQ/silo/types"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func output(value any) error {
	return json.NewEncoder(os.Stdout).Encode(value)
}

func run(args []string) error {
	if len(args) == 2 && args[0] == "--internal-launch" {
		return ch.InternalLaunch(args[1])
	}
	if len(args) == 1 && args[0] == "--internal-device-check" {
		return ch.InternalDeviceCheck()
	}
	cfg, err := parseConfig(args)
	if errors.Is(err, pflag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	logger, err := newLogger(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)
	gin.SetMode(gin.ReleaseMode)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if cfg.Mode != "serve" {
		return runOfflineMode(ctx, cfg)
	}
	return runServe(ctx, cfg)
}

func runOfflineMode(ctx context.Context, cfg Daemon) error {
	switch cfg.Mode {
	case "backup":
		if cfg.Backup == "" {
			return fmt.Errorf("--backup destination required")
		}
		point, err := application.BackupState(ctx, cfg.StateDir, cfg.Backup)
		if err != nil {
			return err
		}
		return output(point)
	case "restore-backup":
		if cfg.Backup == "" {
			return fmt.Errorf("--backup source required")
		}
		point, err := application.RestoreBackup(ctx, cfg.StateDir, cfg.Backup)
		if err != nil {
			return err
		}
		return output(point)
	case "doctor":
		report := runDoctor(ctx, cfg)
		if err := output(report); err != nil {
			return err
		}
		if !report.OK {
			return errors.New("doctor checks failed")
		}
		return nil
	case "export-egress-ca":
		pemBytes, err := application.ExportEgressRootCA(cfg.StateDir, application.EgressPKIOptions{
			RootCertPath:         cfg.EgressRootCA,
			IntermediateCertPath: cfg.EgressIntermediateCert,
			IntermediateKeyPath:  cfg.EgressIntermediateKey,
		})
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(pemBytes)
		return err
	case "rotate-egress-ca":
		if cfg.EgressRootCA != "" {
			return fmt.Errorf("rotate-egress-ca applies only to managed credentials/pki; replace external intermediate files directly")
		}
		notAfter, err := application.RotateEgressIntermediateCA(cfg.StateDir)
		if err != nil {
			return err
		}
		return output(map[string]any{
			"rotated":                true,
			"intermediate_not_after": notAfter.UTC().Format(time.RFC3339),
		})
	case "rotate-preview-key":
		rotated, err := application.RotatePreviewKeys(cfg.StateDir)
		if err != nil {
			return err
		}
		return output(map[string]any{
			"rotated":               true,
			"rotated_at":            rotated.RotatedAt.UTC().Format(time.RFC3339),
			"previous_key_retained": rotated.PreviousKeyRetained,
		})
	default:
		return fmt.Errorf("unsupported --mode %s", cfg.Mode)
	}
}

func runServe(ctx context.Context, cfg Daemon) (result error) {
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

func resolveHostLimits(cfg *Daemon) error {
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

func buildAppOptions(ctx context.Context, cfg Daemon, backend *ch.CloudHypervisor, token string) application.Options {
	return application.Options{
		Context:          ctx,
		StateDir:         cfg.StateDir,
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
		EgressFactory: func(callbacks application.EgressCallbacks) (application.Egress, string, error) {
			manager, err := egress.New(egress.Options{
				Authority: callbacks.Authority,
				PrepareSocket: func(binding egress.Binding, path string, info os.FileInfo) error {
					prepareCtx, stop := context.WithTimeout(ctx, 3*time.Second)
					defer stop()
					return callbacks.PrepareProxySocket(prepareCtx, binding, path, info)
				},
				BindVerifiedDirect: callbacks.BindVerifiedDirect,
				RecoverStaleSocket: callbacks.RecoverStaleSocket,
				AuditRecord:        callbacks.Audit,
			})
			if err != nil {
				return nil, "", err
			}
			return manager, string(manager.CACertPEM()), nil
		},
	}
}

func serve(ctx context.Context, cfg Daemon, service *application.App) error {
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
	slog.Info("Silo listening", "http", business.Addr().String(), "management", cfg.Socket, "state", cfg.StateDir)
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

func maintain(ctx context.Context, cfg Daemon, service *application.App) {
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
