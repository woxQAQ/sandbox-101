package cli_test

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/woxQAQ/silo/internal/cli"
)

func TestCommandTreeRoutingAndFlagInheritance(t *testing.T) {
	t.Parallel()

	var gotSocket string
	var gotForce bool
	var gotArgs []string
	var gotPath string

	root := &cli.Command{
		Use:     "app",
		Summary: "Example app",
		Commands: []*cli.Command{
			{
				Use:     "admin",
				Summary: "Admin commands",
				PersistentFlags: func(fs *pflag.FlagSet) {
					fs.String("socket", "/default.sock", "admin socket")
				},
				Commands: []*cli.Command{
					{
						Use:     "purge <kind> <id>",
						Summary: "Purge one target",
						Flags: func(fs *pflag.FlagSet) {
							fs.Bool("force", false, "force purge")
						},
						Args: cli.ExactArgs(2),
						Run: func(_ context.Context, cmd *cli.Command, args []string) error {
							gotPath = cmd.CommandPath()
							gotSocket, _ = cmd.FlagSet().GetString("socket")
							gotForce, _ = cmd.FlagSet().GetBool("force")
							gotArgs = slices.Clone(args)
							return nil
						},
					},
					{
						Use:     "status",
						Summary: "Show status",
						Args:    cli.NoArgs,
						Run: func(_ context.Context, cmd *cli.Command, _ []string) error {
							gotPath = cmd.CommandPath()
							gotSocket, _ = cmd.FlagSet().GetString("socket")
							return nil
						},
					},
				},
			},
		},
	}

	for _, args := range [][]string{
		{"admin", "--socket", "/parent.sock", "purge", "vm", "vm-1", "--force"},
		{"admin", "purge", "--socket", "/child.sock", "--force", "vm", "vm-1"},
		{"admin", "--socket", "/parent.sock", "purge", "--socket", "/override.sock", "vm", "vm-1", "--force"},
	} {
		gotSocket, gotForce, gotArgs, gotPath = "", false, nil, ""
		if err := root.Execute(t.Context(), args, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
			t.Fatalf("Execute(%v): %v", args, err)
		}
		if gotPath != "app admin purge" || !gotForce || !slices.Equal(gotArgs, []string{"vm", "vm-1"}) {
			t.Fatalf("Execute(%v) = (%q, %t, %v)", args, gotPath, gotForce, gotArgs)
		}
	}
	if gotSocket != "/override.sock" {
		t.Fatalf("override socket = %q, want /override.sock", gotSocket)
	}

	// Local flags on sibling subcommands are rejected.
	if err := root.Execute(t.Context(), []string{"admin", "status", "--force"}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "unknown flag: --force") {
		t.Fatalf("expected unknown flag on sibling command, got %v", err)
	}
	if err := root.Execute(t.Context(), []string{"admin", "unknown"}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), `unknown command "unknown" for "app admin"`) {
		t.Fatalf("expected unknown command error, got %v", err)
	}
	if err := root.Execute(t.Context(), []string{"admin"}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "usage: app admin <command>") {
		t.Fatalf("expected missing subcommand usage error, got %v", err)
	}
}

func TestCommandDisableInterspersedPassesTrailingFlags(t *testing.T) {
	t.Parallel()

	var gotTarget string
	var gotArgs []string
	root := &cli.Command{
		Use: "ctl",
		Commands: []*cli.Command{
			{
				Use:                 "exec <id> <command...>",
				DisableInterspersed: true,
				Flags: func(fs *pflag.FlagSet) {
					fs.String("endpoint", "http://127.0.0.1:7777", "endpoint")
				},
				Args: cli.MinArgs(2),
				Run: func(_ context.Context, cmd *cli.Command, args []string) error {
					gotTarget, _ = cmd.FlagSet().GetString("endpoint")
					gotArgs = slices.Clone(args)
					return nil
				},
			},
		},
	}

	err := root.Execute(t.Context(), []string{"exec", "--endpoint", "http://api", "sb-1", "ls", "-la", "--color=never"}, &bytes.Buffer{}, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if gotTarget != "http://api" || !slices.Equal(gotArgs, []string{"sb-1", "ls", "-la", "--color=never"}) {
		t.Fatalf("got (%q, %v)", gotTarget, gotArgs)
	}
}

func TestCommandHelpOutputAndFlagIsolation(t *testing.T) {
	t.Parallel()

	root := &cli.Command{
		Use:     "ctl",
		Summary: "Root summary",
		Commands: []*cli.Command{
			{
				Use:     "image",
				Summary: "Image commands",
				PersistentFlags: func(fs *pflag.FlagSet) {
					fs.String("socket", "/run/silo.sock", "socket path")
				},
				Commands: []*cli.Command{
					{
						Use:     "import <name> <file>",
						Summary: "Import archive",
						Args:    cli.ExactArgs(2),
						Run: func(context.Context, *cli.Command, []string) error {
							return nil
						},
					},
				},
			},
		},
	}

	var out bytes.Buffer
	if err := root.Execute(t.Context(), []string{"image", "--help"}, &out, &bytes.Buffer{}); err != nil {
		t.Fatalf("image --help: %v", err)
	}
	if !strings.Contains(out.String(), "ctl image <command> [flags]") || !strings.Contains(out.String(), "import") || !strings.Contains(out.String(), "--socket") {
		t.Fatalf("unexpected group help:\n%s", out.String())
	}

	out.Reset()
	if err := root.Execute(t.Context(), []string{"image", "import", "--help"}, &out, &bytes.Buffer{}); err != nil {
		t.Fatalf("image import --help: %v", err)
	}
	if !strings.Contains(out.String(), "ctl image import <name> <file> [flags]") || !strings.Contains(out.String(), "--socket") {
		t.Fatalf("unexpected leaf help:\n%s", out.String())
	}
}
