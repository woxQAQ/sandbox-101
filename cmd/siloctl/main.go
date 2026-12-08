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

	if args[0] == "exec" {
		return runExec(ctx, client, args)
	}
	value, err := dispatchCommand(ctx, client, cfg, args)
	if err != nil {
		return err
	}
	return writeJSON(stdout, value)
}

func dispatchCommand(ctx context.Context, client *sdk.Client, cfg settings, args []string) (any, error) {
	if value, handled, err := dispatchControlCommand(ctx, client, cfg, args); handled {
		return value, err
	}
	return dispatchSandboxCommand(ctx, client, cfg, args)
}

func dispatchControlCommand(ctx context.Context, client *sdk.Client, cfg settings, args []string) (any, bool, error) {
	switch args[0] {
	case "status":
		if len(args) != 1 {
			return nil, true, errors.New("status takes no arguments")
		}
		value, err := client.Status(ctx)
		return value, true, err
	case "drain":
		if len(args) != 1 {
			return nil, true, errors.New("drain takes no arguments")
		}
		value, err := client.Drain(ctx)
		return value, true, err
	case "list":
		if len(args) != 1 {
			return nil, true, errors.New("list takes no arguments")
		}
		value, err := client.List(ctx)
		return value, true, err
	case "checkpoints":
		if len(args) != 1 {
			return nil, true, errors.New("checkpoints takes no arguments")
		}
		value, err := client.Checkpoints(ctx)
		return value, true, err
	case "get":
		if len(args) != 2 {
			return nil, true, errors.New("get requires a sandbox id")
		}
		value, err := client.Get(ctx, args[1])
		return value, true, err
	case "tenant":
		if len(args) != 1 {
			return nil, true, errors.New("tenant requires --request-file FILE and takes no arguments")
		}
		var tenant types.Tenant
		if err := readRequestFile(cfg.RequestFile, &tenant); err != nil {
			return nil, true, err
		}
		value, err := client.PutTenant(ctx, tenant)
		return value, true, err
	case "credentials":
		if len(args) != 1 {
			return nil, true, errors.New("credentials requires --request-file FILE and takes no arguments")
		}
		var req types.CredentialsRequest
		if err := readRequestFile(cfg.RequestFile, &req); err != nil {
			return nil, true, err
		}
		value, err := client.CreateCredentials(ctx, req)
		return value, true, err
	case "claim":
		if len(args) != 1 {
			return nil, true, errors.New("claim expects no positional arguments")
		}
		command, err := readCommandRequest(cfg.RequestFile, false)
		if err != nil {
			return nil, true, err
		}
		value, err := client.Claim(ctx, cfg.Key, command)
		return value, true, err
	case "build":
		if len(args) != 1 {
			return nil, true, errors.New("build expects no positional arguments")
		}
		command, err := readCommandRequest(cfg.RequestFile, false)
		if err != nil {
			return nil, true, err
		}
		value, err := client.Build(ctx, cfg.Key, command)
		return value, true, err
	default:
		return nil, false, nil
	}
}

func dispatchSandboxCommand(ctx context.Context, client *sdk.Client, cfg settings, args []string) (any, error) {
	switch args[0] {
	case "configure":
		id, cmd, err := parseTargetCommand(args, "configure requires a sandbox id", cfg.RequestFile, false)
		if err != nil {
			return nil, err
		}
		return client.Configure(ctx, id, cfg.Key, cmd)
	case "renew":
		id, cmd, err := parseTargetCommand(args, "renew requires a sandbox id", cfg.RequestFile, true)
		if err != nil {
			return nil, err
		}
		return client.Renew(ctx, id, cfg.Key, cmd)
	case "pause":
		if len(args) != 2 {
			return nil, errors.New("pause requires a sandbox id")
		}
		return client.Pause(ctx, args[1], cfg.Key)
	case "resume":
		if len(args) != 2 {
			return nil, errors.New("resume requires a sandbox id")
		}
		return client.Resume(ctx, args[1], cfg.Key)
	case "checkpoint":
		id, cmd, err := parseTargetCommand(args, "checkpoint requires a sandbox id", cfg.RequestFile, true)
		if err != nil {
			return nil, err
		}
		return client.Checkpoint(ctx, id, cfg.Key, cmd)
	case "rollback":
		id, cmd, err := parseTargetCommand(args, "rollback requires a sandbox id", cfg.RequestFile, false)
		if err != nil {
			return nil, err
		}
		return client.Rollback(ctx, id, cfg.Key, cmd.CheckpointID)
	case "release":
		if len(args) != 2 {
			return nil, errors.New("release requires a sandbox id")
		}
		return client.Release(ctx, args[1], cfg.Key)
	case "fork":
		id, cmd, err := parseTargetCommand(args, "fork requires a sandbox id", cfg.RequestFile, true)
		if err != nil {
			return nil, err
		}
		return client.Fork(ctx, id, cfg.Key, cmd)
	case "fork-checkpoint":
		id, cmd, err := parseTargetCommand(args, "fork-checkpoint requires a checkpoint id", cfg.RequestFile, true)
		if err != nil {
			return nil, err
		}
		return client.ForkCheckpoint(ctx, id, cfg.Key, cmd)
	case "delete-checkpoint":
		if len(args) != 2 {
			return nil, errors.New("delete-checkpoint requires a checkpoint id")
		}
		if err := client.DeleteCheckpoint(ctx, args[1], cfg.Key); err != nil {
			return nil, err
		}
		return map[string]bool{
			"deleted": true,
		}, nil
	default:
		return nil, fmt.Errorf("unknown command %q", args[0])
	}
}

func parseTargetCommand(args []string, usageErr, requestFile string, optional bool) (string, types.Command, error) {
	if len(args) != 2 {
		return "", types.Command{}, errors.New(usageErr)
	}
	command, err := readCommandRequest(requestFile, optional)
	return args[1], command, err
}

func readCommandRequest(path string, optional bool) (types.Command, error) {
	var command types.Command
	if optional && path == "" {
		return command, nil
	}
	err := readRequestFile(path, &command)
	return command, err
}

func runExec(ctx context.Context, client *sdk.Client, args []string) error {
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
}
