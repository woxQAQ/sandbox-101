package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/cli"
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
	appCtx, stopApp := context.WithCancel(context.Background())
	defer stopApp()
	service, err := application.OpenHost(buildHostOptions(appCtx, cfg, token))
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		result = errors.Join(result, service.Close(closeCtx))
	}()
	return service.Serve(ctx, application.ServeOptions{
		Listen:  cfg.Listen,
		Socket:  cfg.Socket,
		TLSCert: cfg.TLSCert,
		TLSKey:  cfg.TLSKey,
		E2B:     buildE2BConfig(cfg),
		Maintenance: application.MaintenanceOptions{
			Interval:   cfg.MaintenanceInterval,
			GCInterval: cfg.GCInterval,
			GCBatch:    cfg.GCBatch,
		},
	})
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

func buildHostOptions(ctx context.Context, cfg ServeConfig, token string) application.HostOptions {
	return application.HostOptions{
		CloudHypervisor: cfg.CloudHypervisor,
		BuildReceipt:    cfg.BuildReceipt,
		CgroupRoot:      cfg.CgroupRoot,
		VMMUID:          uint32(cfg.VMMUID),
		VMMGID:          uint32(cfg.VMMGID),
		IOMax:           cfg.IOMax,
		App: application.Options{
			Context:          ctx,
			StateDir:         cfg.StateDir,
			DataDir:          cfg.DataDir,
			Initialize:       cfg.Init,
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
		},
	}
}
