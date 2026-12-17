// Command silo-egress runs the unprivileged vsock egress proxy and credential
// injection process.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/woxQAQ/silo/internal/egress"
)

// parseConfig parses CLI flags (--control-socket, --key-dir, --audit-log,
// --socket-mode, --log-level, --log-format) with AllowRoot forced false.
func parseConfig(args []string) (egress.Config, error) {
	panic("unimplemented")
}

func main() {
	cfg, err := parseConfig(os.Args[1:])
	if err != nil {
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := egress.Run(ctx, cfg); err != nil {
		os.Exit(1)
	}
}
