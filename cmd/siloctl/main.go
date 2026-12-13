// siloctl is Silo's local administration CLI over the SO_PEERCRED-authenticated
// management Unix socket.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/woxQAQ/silo/internal/cli"
	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	return runWithOutput(arguments, os.Stdout)
}

func runWithOutput(arguments []string, stdout io.Writer) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return runWithIO(ctx, arguments, stdout, os.Stderr)
}

func runWithIO(ctx context.Context, arguments []string, stdout, stderr io.Writer) error {
	return newRootCommand().Execute(ctx, arguments, stdout, stderr)
}

func newRootCommand() *cli.Command {
	return &cli.Command{
		Use:             "siloctl",
		Summary:         "Silo local administration CLI over the management socket",
		PersistentFlags: registerBaseFlags,
		Commands: []*cli.Command{
			newStatusCommand(),
			newImageCommand(),
			newGCCommand(),
			newQuarantineCommand(),
		},
	}
}

func executeManagementRequest(ctx context.Context, cmd *cli.Command, socket string, req types.ManagementRequest) error {
	value, err := sdk.NewManagement(socket).Manage(ctx, req)
	if err != nil {
		return err
	}
	return writeJSON(cmd.Stdout(), value)
}

func writeJSON(writer io.Writer, value any) error {
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}
