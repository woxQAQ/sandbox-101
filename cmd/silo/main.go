// Command silo runs the primary single-node Silo microVM sandbox daemon.
package main

import (
	"context"
	"io"
	"os"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
)

// Run parses daemon configuration, wires storage.NewHostManager,
// runtime.NewCloudHypervisorManager, core.NewUDSEgressClient, and
// core.NewService (opening SQLite via Config.StorePath), runs
// ReconcileStartup to completion before binding the local Admin UDS and remote
// Business TCP listeners, executes periodic maintenance, and shuts down
// gracefully when ctx is canceled.
func Run(ctx context.Context, args []string, stderr io.Writer) error {
	panic("unimplemented")
}

func main() {
	if handled, code := storage.MaybeRunUnpackWorker(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	if handled, code := runtime.MaybeRunVMMLauncher(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	if err := Run(context.Background(), os.Args[1:], os.Stderr); err != nil {
		os.Exit(1)
	}
}
