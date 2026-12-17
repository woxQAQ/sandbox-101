// Command siloctl provides the CLI for Silo remote control operations, local
// node administration, workload exec/port-forward streams, and offline
// capability/secret helpers.
package main

import (
	"context"
	"io"
	"os"
)

// CLI holds standard streams and environment lookup for siloctl subcommands.
type CLI struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Env    func(string) string
}

// Run dispatches top-level siloctl subcommands (status, drain, image, sandbox,
// snapshot, exec, port-forward, token, secret) and returns the process exit
// code.
func (c *CLI) Run(ctx context.Context, args []string) int {
	panic("unimplemented")
}

// RunStatus handles `siloctl status` over the local admin UDS.
func (c *CLI) RunStatus(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunDrain handles `siloctl drain` over the local admin UDS.
func (c *CLI) RunDrain(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunImage handles `siloctl image <import|get|list|delete>` over the local
// admin UDS.
func (c *CLI) RunImage(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunSandbox handles `siloctl sandbox <create|fork|get|list|renew|egress|pause|resume|destroy>`.
func (c *CLI) RunSandbox(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunSnapshot handles `siloctl snapshot <capture|get|list|delete>`.
func (c *CLI) RunSnapshot(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunExec handles `siloctl exec` over an upgraded OpenSession stream.
func (c *CLI) RunExec(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunPortForward handles `siloctl port-forward` over an upgraded OpenPort
// stream.
func (c *CLI) RunPortForward(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunToken handles offline Ed25519 capability generation and inspection via
// `siloctl token`.
func (c *CLI) RunToken(ctx context.Context, args []string) error {
	panic("unimplemented")
}

// RunSecret handles offline namespace-bound egress secret sealing via
// `siloctl secret`.
func (c *CLI) RunSecret(ctx context.Context, args []string) error {
	panic("unimplemented")
}

func main() {
	cli := &CLI{
		Stdin:  os.Stdin,
		Stdout: os.Stdout,
		Stderr: os.Stderr,
		Env:    os.Getenv,
	}
	os.Exit(cli.Run(context.Background(), os.Args[1:]))
}
