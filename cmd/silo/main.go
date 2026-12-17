// Command silo runs the primary single-node Silo microVM sandbox daemon.
package main

import (
	"os"

	"github.com/woxQAQ/silo/internal/runtime"
	"github.com/woxQAQ/silo/internal/storage"
)

func main() {
	if handled, code := storage.MaybeRunUnpackWorker(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	if handled, code := runtime.MaybeRunVMMLauncher(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	panic("unimplemented")
}
