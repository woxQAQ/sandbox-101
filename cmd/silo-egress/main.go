// Command silo-egress runs the unprivileged vsock egress proxy and credential
// injection process.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/woxQAQ/silo/internal/egress"
)

// Test-only privilege and network overrides have no command-line equivalents.
func parseConfig(args []string) (egress.Config, error) {
	var cfg egress.Config
	flags := flag.NewFlagSet("silo-egress", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&cfg.ControlSocketPath, "control-socket", "", "absolute control socket path")
	flags.StringVar(&cfg.KeyDir, "key-dir", "", "absolute private key directory")
	flags.StringVar(&cfg.AuditLogPath, "audit-log", "", "absolute audit log path")
	mode := flags.String("socket-mode", fmt.Sprintf("%04o", egress.DefaultSocketMode), "octal socket permissions")
	flags.StringVar(&cfg.LogLevel, "log-level", "info", "debug, info, warn or error")
	flags.StringVar(&cfg.LogFormat, "log-format", "json", "json or text")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		flags.SetOutput(os.Stdout)
		flags.Usage()
		return cfg, err
	} else if err != nil || flags.NArg() != 0 {
		return cfg, errors.New("invalid arguments, see --help")
	}
	bits, err := strconv.ParseUint(*mode, 8, 9)
	if err != nil || bits == 0 {
		return cfg, errors.New("invalid octal socket mode")
	}
	cfg.SocketMode = fs.FileMode(bits)
	if cfg.LogLevel == "" || cfg.LogFormat == "" {
		return cfg, errors.New("empty logging option")
	}
	return cfg, cfg.Validate()
}

func main() {
	cfg, err := parseConfig(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		os.Exit(2)
	}
	opts := &slog.HandlerOptions{
		Level: level,
	}
	var handler slog.Handler = slog.NewJSONHandler(os.Stderr, opts)
	if cfg.LogFormat == "text" {
		handler = slog.NewTextHandler(os.Stderr, opts)
	}
	slog.SetDefault(slog.New(handler))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err = egress.Run(ctx, cfg)
	stop()
	if err != nil {
		slog.Error("silo-egress failed")
		os.Exit(1)
	}
}
