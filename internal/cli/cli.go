// Package cli implements a lightweight, dependency-free command tree on top of
// pflag for Silo binaries. Each command owns its local flags, optional
// inherited persistent flags, positional argument validation, help output, and
// execution handler.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"
)

// ArgValidator validates positional arguments passed to a leaf command.
type ArgValidator func(cmd *Command, args []string) error

// Command models one node in a CLI command tree.
type Command struct {
	Use                 string
	Summary             string
	PersistentFlags     func(fs *pflag.FlagSet)
	Flags               func(fs *pflag.FlagSet)
	Normalize           func(fs *pflag.FlagSet, name string) pflag.NormalizedName
	OnFlag              func(fs *pflag.FlagSet, flag *pflag.Flag, value string) error
	DisableInterspersed bool
	Args                ArgValidator
	Commands            []*Command
	Run                 func(ctx context.Context, cmd *Command, args []string) error

	parent *Command
	flags  *pflag.FlagSet
	stdout io.Writer
	stderr io.Writer
}

// Name returns the command token (the first word of Use).
func (c *Command) Name() string {
	name, _, _ := strings.Cut(strings.TrimSpace(c.Use), " ")
	return name
}

// CommandPath returns the space-separated path from the root command to c.
func (c *Command) CommandPath() string {
	var parts []string
	for cur := c; cur != nil; cur = cur.parent {
		if name := cur.Name(); name != "" {
			parts = append(parts, name)
		}
	}
	slices.Reverse(parts)
	return strings.Join(parts, " ")
}

// UsageLine returns the single-line usage synopsis for c.
func (c *Command) UsageLine() string {
	path := c.CommandPath()
	_, rest, hasRest := strings.Cut(strings.TrimSpace(c.Use), " ")
	if hasRest && strings.TrimSpace(rest) != "" {
		path += " " + strings.TrimSpace(rest)
	} else if len(c.Commands) > 0 {
		path += " <command>"
	}
	if c.flags != nil && c.flags.HasAvailableFlags() {
		path += " [flags]"
	}
	return path
}

// FlagSet returns the parsed FlagSet bound to c during execution.
func (c *Command) FlagSet() *pflag.FlagSet {
	return c.flags
}

// Stdout returns the output writer bound to c during execution.
func (c *Command) Stdout() io.Writer {
	if c.stdout != nil {
		return c.stdout
	}
	return os.Stdout
}

// Stderr returns the error writer bound to c during execution.
func (c *Command) Stderr() io.Writer {
	if c.stderr != nil {
		return c.stderr
	}
	return os.Stderr
}

// Execute resolves the target subcommand, parses persistent and local flags,
// validates positional arguments, and invokes the matched command's Run handler.
func (c *Command) Execute(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	c.linkParents(nil)

	fs := pflag.NewFlagSet(c.Name(), pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}

	cur := c
	remaining := args
	for {
		cur.flags = fs
		cur.stdout = stdout
		cur.stderr = stderr
		if cur.Normalize != nil {
			fs.SetNormalizeFunc(cur.Normalize)
		}
		if cur.PersistentFlags != nil {
			cur.PersistentFlags(fs)
		}
		if len(cur.Commands) == 0 {
			return cur.executeLeaf(ctx, fs, remaining)
		}

		fs.SetInterspersed(false)
		if err := parseFlags(fs, remaining, cur.OnFlag); err != nil {
			if errors.Is(err, pflag.ErrHelp) {
				return cur.WriteHelp(stdout)
			}
			return err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			if cur.Run != nil {
				return cur.invoke(ctx, nil)
			}
			return fmt.Errorf("usage: %s", cur.UsageLine())
		}
		sub := cur.findSubcommand(rest[0])
		if sub == nil {
			return fmt.Errorf("unknown command %q for %q", rest[0], cur.CommandPath())
		}
		cur = sub
		remaining = rest[1:]
	}
}

func (c *Command) executeLeaf(ctx context.Context, fs *pflag.FlagSet, args []string) error {
	if c.Flags != nil {
		c.Flags(fs)
	}
	fs.SetInterspersed(!c.DisableInterspersed)
	if err := parseFlags(fs, args, c.OnFlag); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return c.WriteHelp(c.stdout)
		}
		return err
	}
	return c.invoke(ctx, fs.Args())
}

func (c *Command) invoke(ctx context.Context, args []string) error {
	if c.Args != nil {
		if err := c.Args(c, args); err != nil {
			return err
		}
	}
	if c.Run == nil {
		return fmt.Errorf("usage: %s", c.UsageLine())
	}
	return c.Run(ctx, c, args)
}

func parseFlags(fs *pflag.FlagSet, args []string, onFlag func(*pflag.FlagSet, *pflag.Flag, string) error) error {
	if onFlag == nil {
		return fs.Parse(args)
	}
	return fs.ParseAll(args, func(flag *pflag.Flag, value string) error {
		return onFlag(fs, flag, value)
	})
}

func (c *Command) linkParents(parent *Command) {
	c.parent = parent
	for _, sub := range c.Commands {
		sub.linkParents(c)
	}
}

func (c *Command) findSubcommand(name string) *Command {
	for _, sub := range c.Commands {
		if sub.Name() == name {
			return sub
		}
	}
	return nil
}

// WriteHelp renders c's summary, usage line, subcommands, and available flags.
func (c *Command) WriteHelp(w io.Writer) error {
	if c.Summary != "" {
		if _, err := fmt.Fprintf(w, "%s\n\n", c.Summary); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "Usage:\n  %s\n", c.UsageLine()); err != nil {
		return err
	}
	if len(c.Commands) > 0 {
		if _, err := fmt.Fprintln(w, "\nCommands:"); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		for _, sub := range c.Commands {
			if _, err := fmt.Fprintf(tw, "  %s\t%s\n", sub.Name(), sub.Summary); err != nil {
				return err
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	if c.flags != nil && c.flags.HasAvailableFlags() {
		if _, err := fmt.Fprintf(w, "\nFlags:\n%s", c.flags.FlagUsages()); err != nil {
			return err
		}
	}
	return nil
}

// NoArgs rejects any positional arguments.
func NoArgs(cmd *Command, args []string) error {
	if len(args) != 0 {
		return fmt.Errorf("%s takes no positional arguments", cmd.CommandPath())
	}
	return nil
}

// ExactArgs requires exactly n positional arguments.
func ExactArgs(n int) ArgValidator {
	return func(cmd *Command, args []string) error {
		if len(args) != n {
			return fmt.Errorf("usage: %s", cmd.UsageLine())
		}
		return nil
	}
}

// MinArgs requires at least n positional arguments.
func MinArgs(n int) ArgValidator {
	return func(cmd *Command, args []string) error {
		if len(args) < n {
			return fmt.Errorf("usage: %s", cmd.UsageLine())
		}
		return nil
	}
}

// AllowedArgs permits positional argument counts matching any listed value.
func AllowedArgs(counts ...int) ArgValidator {
	return func(cmd *Command, args []string) error {
		if !slices.Contains(counts, len(args)) {
			return fmt.Errorf("usage: %s", cmd.UsageLine())
		}
		return nil
	}
}
