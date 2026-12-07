// siloctl accesses Silo's business HTTP API and local management socket.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/pflag"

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

func acceptsRequestFile(cmd string) bool {
	switch cmd {
	case "tenant", "credentials", "claim", "build", "configure", "renew", "checkpoint", "rollback", "fork", "fork-checkpoint":
		return true
	default:
		return false
	}
}

func runWithOutput(arguments []string, stdout io.Writer) error {
	if len(arguments) > 0 && arguments[0] == "admin" {
		return runAdminWithOutput(arguments[1:], stdout)
	}
	cfg, args, err := parseConfig(arguments)
	if errors.Is(err, pflag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(args) == 0 || cfg.TokenFile == "" {
		return errors.New(businessUsage)
	}
	if cfg.RequestFile != "" && !acceptsRequestFile(args[0]) {
		return fmt.Errorf("%s does not accept --request-file", args[0])
	}
	token, err := os.ReadFile(cfg.TokenFile)
	if err != nil {
		return err
	}
	client := sdk.New(cfg.Endpoint, strings.TrimSpace(string(token)))
	client.Tenant = cfg.Tenant

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	var value any
	switch args[0] {
	case "status":
		if len(args) != 1 {
			return errors.New("status takes no arguments")
		}
		value, err = client.Status(ctx)
	case "drain":
		if len(args) != 1 {
			return errors.New("drain takes no arguments")
		}
		value, err = client.Drain(ctx)
	case "list":
		if len(args) != 1 {
			return errors.New("list takes no arguments")
		}
		value, err = client.List(ctx)
	case "checkpoints":
		if len(args) != 1 {
			return errors.New("checkpoints takes no arguments")
		}
		value, err = client.Checkpoints(ctx)
	case "get":
		if len(args) != 2 {
			return errors.New("get requires a sandbox id")
		}
		value, err = client.Get(ctx, args[1])
	case "tenant":
		if len(args) != 1 {
			return errors.New("tenant requires --request-file FILE and takes no arguments")
		}
		var tenant types.Tenant
		if err = readRequestFile(cfg.RequestFile, &tenant); err != nil {
			return err
		}
		value, err = client.PutTenant(ctx, tenant)
	case "credentials":
		if len(args) != 1 {
			return errors.New("credentials requires --request-file FILE and takes no arguments")
		}
		var req types.CredentialsRequest
		if err = readRequestFile(cfg.RequestFile, &req); err != nil {
			return err
		}
		value, err = client.CreateCredentials(ctx, req)
	case "claim":
		if len(args) != 1 {
			return errors.New("claim expects no positional arguments")
		}
		var command types.Command
		if err = readRequestFile(cfg.RequestFile, &command); err != nil {
			return err
		}
		value, err = client.Claim(ctx, cfg.Key, command)
	case "build":
		if len(args) != 1 {
			return errors.New("build expects no positional arguments")
		}
		var command types.Command
		if err = readRequestFile(cfg.RequestFile, &command); err != nil {
			return err
		}
		value, err = client.Build(ctx, cfg.Key, command)
	case "configure":
		if len(args) != 2 {
			return errors.New("configure requires a sandbox id")
		}
		var command types.Command
		if err = readRequestFile(cfg.RequestFile, &command); err != nil {
			return err
		}
		value, err = client.Configure(ctx, args[1], cfg.Key, command)
	case "renew":
		if len(args) != 2 {
			return errors.New("renew requires a sandbox id")
		}
		var command types.Command
		if cfg.RequestFile != "" {
			if err = readRequestFile(cfg.RequestFile, &command); err != nil {
				return err
			}
		}
		value, err = client.Renew(ctx, args[1], cfg.Key, command)
	case "pause":
		if len(args) != 2 {
			return errors.New("pause requires a sandbox id")
		}
		value, err = client.Pause(ctx, args[1], cfg.Key)
	case "resume":
		if len(args) != 2 {
			return errors.New("resume requires a sandbox id")
		}
		value, err = client.Resume(ctx, args[1], cfg.Key)
	case "checkpoint":
		if len(args) != 2 {
			return errors.New("checkpoint requires a sandbox id")
		}
		var command types.Command
		if cfg.RequestFile != "" {
			if err = readRequestFile(cfg.RequestFile, &command); err != nil {
				return err
			}
		}
		value, err = client.Checkpoint(ctx, args[1], cfg.Key, command)
	case "rollback":
		if len(args) != 2 {
			return errors.New("rollback requires a sandbox id")
		}
		var command types.Command
		if err = readRequestFile(cfg.RequestFile, &command); err != nil {
			return err
		}
		value, err = client.Rollback(ctx, args[1], cfg.Key, command.CheckpointID)
	case "release":
		if len(args) != 2 {
			return errors.New("release requires a sandbox id")
		}
		value, err = client.Release(ctx, args[1], cfg.Key)
	case "fork":
		if len(args) != 2 {
			return errors.New("fork requires a sandbox id")
		}
		var command types.Command
		if cfg.RequestFile != "" {
			if err = readRequestFile(cfg.RequestFile, &command); err != nil {
				return err
			}
		}
		value, err = client.Fork(ctx, args[1], cfg.Key, command)
	case "fork-checkpoint":
		if len(args) != 2 {
			return errors.New("fork-checkpoint requires a checkpoint id")
		}
		var command types.Command
		if cfg.RequestFile != "" {
			if err = readRequestFile(cfg.RequestFile, &command); err != nil {
				return err
			}
		}
		value, err = client.ForkCheckpoint(ctx, args[1], cfg.Key, command)
	case "delete-checkpoint":
		if len(args) != 2 {
			return errors.New("delete-checkpoint requires a checkpoint id")
		}
		if err = client.DeleteCheckpoint(ctx, args[1], cfg.Key); err != nil {
			return err
		}
		return writeJSON(stdout, map[string]bool{
			"deleted": true,
		})
	case "exec":
		if len(args) < 3 {
			return errors.New("exec requires sandbox id and command")
		}
		connection, err := client.Connect(ctx, args[1])
		if err != nil {
			return err
		}
		defer func() {
			_ = connection.Close()
		}()
		command := args[2]
		if len(args) > 3 {
			parts := make([]string, len(args)-2)
			for index, argument := range args[2:] {
				parts[index] = "'" + strings.ReplaceAll(argument, "'", "'\\''") + "'"
			}
			command = strings.Join(parts, " ")
		}
		code, err := connection.Exec(ctx, command, os.Stdout, os.Stderr)
		if err != nil {
			return err
		}
		if code != 0 {
			return fmt.Errorf("guest command exited with status %d", code)
		}
		return nil
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil {
		return err
	}
	return writeJSON(stdout, value)
}
