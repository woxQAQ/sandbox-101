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
	case "tenant", "credentials", "claim", "create-template", "configure", "renew", "checkpoint",
		"fork", "fork-template", "fork-checkpoint":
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

func dispatchControlCommand(
	ctx context.Context,
	client *sdk.Client,
	cfg settings,
	args []string,
) (any, bool, error) {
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
	case "templates":
		if len(args) != 1 {
			return nil, true, errors.New("templates takes no arguments")
		}
		value, err := client.Templates(ctx)
		return value, true, err
	case "get-template":
		if len(args) != 2 {
			return nil, true, errors.New("get-template requires a template id")
		}
		value, err := client.GetTemplate(ctx, args[1])
		return value, true, err
	case "delete-template":
		if len(args) != 2 {
			return nil, true, errors.New("delete-template requires a template id")
		}
		if err := client.DeleteTemplate(ctx, args[1], cfg.Key); err != nil {
			return nil, true, err
		}
		return map[string]bool{
			"deleted": true,
		}, true, nil
	case "fork-template":
		if len(args) != 2 {
			return nil, true, errors.New("fork-template requires a template id")
		}
		request, err := readRequest[types.ForkRequest](cfg.RequestFile, false)
		if err != nil {
			return nil, true, err
		}
		value, err := client.ForkTemplate(ctx, args[1], cfg.Key, request)
		return value, true, err
	case "checkpoints":
		if len(args) != 1 {
			return nil, true, errors.New("checkpoints takes no arguments")
		}
		value, err := client.Checkpoints(ctx)
		return value, true, err
	case "get-checkpoint":
		if len(args) != 2 {
			return nil, true, errors.New("get-checkpoint requires a checkpoint id")
		}
		value, err := client.GetCheckpoint(ctx, args[1])
		return value, true, err
	case "delete-checkpoint":
		if len(args) != 2 {
			return nil, true, errors.New("delete-checkpoint requires a checkpoint id")
		}
		if err := client.DeleteCheckpoint(ctx, args[1], cfg.Key); err != nil {
			return nil, true, err
		}
		return map[string]bool{
			"deleted": true,
		}, true, nil
	case "fork-checkpoint":
		if len(args) != 2 {
			return nil, true, errors.New("fork-checkpoint requires a checkpoint id")
		}
		request, err := readRequest[types.ForkRequest](cfg.RequestFile, false)
		if err != nil {
			return nil, true, err
		}
		value, err := client.ForkCheckpoint(ctx, args[1], cfg.Key, request)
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
		tenant, err := readRequest[types.Tenant](cfg.RequestFile, true)
		if err != nil {
			return nil, true, err
		}
		value, err := client.PutTenant(ctx, tenant)
		return value, true, err
	case "credentials":
		if len(args) != 1 {
			return nil, true, errors.New("credentials requires --request-file FILE and takes no arguments")
		}
		request, err := readRequest[types.CredentialsRequest](cfg.RequestFile, true)
		if err != nil {
			return nil, true, err
		}
		value, err := client.CreateCredentials(ctx, request)
		return value, true, err
	case "claim":
		if len(args) != 1 {
			return nil, true, errors.New("claim expects no positional arguments")
		}
		request, err := readRequest[types.ClaimSandboxRequest](cfg.RequestFile, true)
		if err != nil {
			return nil, true, err
		}
		value, err := client.Claim(ctx, cfg.Key, request)
		return value, true, err
	case "create-template":
		if len(args) != 1 {
			return nil, true, errors.New("create-template expects no positional arguments")
		}
		request, err := readRequest[types.CreateTemplateRequest](cfg.RequestFile, true)
		if err != nil {
			return nil, true, err
		}
		value, err := client.CreateTemplate(ctx, cfg.Key, request)
		return value, true, err
	default:
		return nil, false, nil
	}
}

func dispatchSandboxCommand(ctx context.Context, client *sdk.Client, cfg settings, args []string) (any, error) {
	switch args[0] {
	case "configure":
		id, err := targetID(args, "configure requires a sandbox id")
		if err != nil {
			return nil, err
		}
		request, err := readRequest[types.ConfigureSandboxRequest](cfg.RequestFile, true)
		if err != nil {
			return nil, err
		}
		return client.Configure(ctx, id, cfg.Key, request)
	case "renew":
		id, err := targetID(args, "renew requires a sandbox id")
		if err != nil {
			return nil, err
		}
		request, err := readRequest[types.RenewSandboxRequest](cfg.RequestFile, false)
		if err != nil {
			return nil, err
		}
		return client.Renew(ctx, id, cfg.Key, request)
	case "pause":
		id, err := targetID(args, "pause requires a sandbox id")
		if err != nil {
			return nil, err
		}
		return client.Pause(ctx, id, cfg.Key)
	case "resume":
		id, err := targetID(args, "resume requires a sandbox id")
		if err != nil {
			return nil, err
		}
		return client.Resume(ctx, id, cfg.Key)
	case "checkpoint":
		id, err := targetID(args, "checkpoint requires a sandbox id")
		if err != nil {
			return nil, err
		}
		request, err := readRequest[types.CreateCheckpointRequest](cfg.RequestFile, false)
		if err != nil {
			return nil, err
		}
		return client.Checkpoint(ctx, id, cfg.Key, request)
	case "release":
		id, err := targetID(args, "release requires a sandbox id")
		if err != nil {
			return nil, err
		}
		return client.Release(ctx, id, cfg.Key)
	case "fork":
		id, err := targetID(args, "fork requires a sandbox id")
		if err != nil {
			return nil, err
		}
		request, err := readRequest[types.ForkRequest](cfg.RequestFile, false)
		if err != nil {
			return nil, err
		}
		return client.Fork(ctx, id, cfg.Key, request)
	default:
		return nil, fmt.Errorf("unknown command %q", args[0])
	}
}

func targetID(args []string, usageErr string) (string, error) {
	if len(args) != 2 {
		return "", errors.New(usageErr)
	}
	return args[1], nil
}

// readRequest decodes one private JSON request file. A required request must be
// provided; an optional one leaves the zero value when no file is given.
func readRequest[T any](path string, required bool) (T, error) {
	var value T
	if !required && path == "" {
		return value, nil
	}
	err := readRequestFile(path, &value)
	return value, err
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
