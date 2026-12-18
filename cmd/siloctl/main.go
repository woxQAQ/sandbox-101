// Command siloctl administers a Silo node and accesses remote sandboxes.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/woxQAQ/silo/sdk"
)

const usage = `Usage: siloctl COMMAND [OPTIONS] [ARGS]
Place options after the subcommand and before positional arguments.

Local administration (--admin-socket PATH overrides SILO_ADMIN_SOCKET)
  status
  drain on|off
  image import [--digest DIGEST] REFERENCE          local OCI layout/archive (.tar/.tar.gz/.tar.zst) or remote OCI reference
  image get|delete DIGEST
  image list [--file FILE]

Remote (--base-url URL or SILO_BASE_URL, --token-file FILE or SILO_TOKEN)
  sandbox create|fork [--file FILE]                 full request JSON (image source: bare sha256 digest or remote OCI reference)
  sandbox get ID
  sandbox list [--file FILE]
  sandbox renew --ttl-seconds N ID
  sandbox egress [--file FILE] ID                   EgressSpec JSON
  sandbox pause|resume|destroy ID
  snapshot capture SANDBOX_ID
  snapshot get|delete ID
  snapshot list [--file FILE]
  exec [--cwd DIR] [--user USER] [--env-file FILE] [--timeout-ms N] ID [--] COMMAND [ARG ...]
  port-forward ID PORT                              raw stdin/stdout
  Remote calls accept --request-id ID, writes accept --idempotency-key KEY.
  renew, egress, pause, resume and destroy accept --expected-revision N.

Offline
  token mint --private-key FILE [--file FILE]       Capability JSON to token
  token inspect --public-key FILE [--token-file FILE]  verify token and print claims
  secret seal --namespace NS --public-key FILE [--file FILE]
    Seal SecretBundle JSON using EgressPublicKey JSON and print base64 sealed_blob.
  Ed25519 files contain standard base64 keys (private seed or full key).
  Use private files (0600) or piped input for tokens, signing keys and secrets.
  Protect mint stdout as a bearer credential.

Required JSON and inspect tokens default to stdin. Use - for stdin once.
List filters are optional List*Request JSON. Exec environment is a JSON string map.
Exec runs a single command string via the guest shell. With arguments it uses argv.
`

// CLI holds standard streams and environment lookup for siloctl subcommands.
type CLI struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Env    func(string) string
}

type inputError string

func (e inputError) Error() string {
	return string(e)
}

const badUsage = inputError("invalid command or arguments, see siloctl --help")

// Run returns 2 for usage errors, 1 for operational failures, or the guest exit status.
func (c *CLI) Run(ctx context.Context, args []string) int {
	commands := map[string]func(context.Context, []string) error{
		"status":       c.RunStatus,
		"drain":        c.RunDrain,
		"image":        c.RunImage,
		"sandbox":      c.RunSandbox,
		"snapshot":     c.RunSnapshot,
		"exec":         c.RunExec,
		"port-forward": c.RunPortForward,
		"token":        c.RunToken,
		"secret":       c.RunSecret,
	}
	name, rest := split(args)
	groupHelp := commands[name] != nil && len(rest) == 1 && (rest[0] == "--help" || rest[0] == "-h")
	if name == "help" || name == "-h" || name == "--help" || groupHelp {
		_, _ = io.WriteString(c.Stdout, usage)
		return 0
	}
	run := commands[name]
	if run == nil {
		_, _ = io.WriteString(c.Stderr, usage)
		return 2
	}
	err := run(ctx, rest)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = io.WriteString(c.Stdout, usage)
		return 0
	}
	if err == nil {
		return 0
	}
	return c.report(name, err)
}

func (c *CLI) report(name string, err error) int {
	if exit, ok := errors.AsType[guestExit](err); ok {
		return int(exit)
	}
	if invalid, ok := errors.AsType[inputError](err); ok {
		_, _ = fmt.Fprintln(c.Stderr, "siloctl:", invalid)
		return 2
	}
	// Only the SDK's sanitized API errors are safe to render verbatim.
	if api, ok := sdk.AsAPIError(err); ok {
		_ = json.NewEncoder(c.Stderr).Encode(api)
		return 1
	}
	switch {
	case errors.Is(err, sdk.ErrWorkloadPortRefused):
		_, _ = fmt.Fprintln(c.Stderr, "siloctl: guest port refused")
	case errors.Is(err, context.Canceled):
		_, _ = fmt.Fprintln(c.Stderr, "siloctl: canceled")
	case errors.Is(err, context.DeadlineExceeded):
		_, _ = fmt.Fprintln(c.Stderr, "siloctl: timed out")
	case name == "status":
		_, _ = fmt.Fprintln(c.Stderr, "siloctl: status failed, check admin socket access and node availability")
	default:
		_, _ = fmt.Fprintln(c.Stderr, "siloctl:", name, "failed, check state before retrying a write")
	}
	return 1
}

func (c *CLI) getenv(name string) string {
	if c.Env == nil {
		return ""
	}
	return c.Env(name)
}

func split(args []string) (string, []string) {
	if len(args) == 0 {
		return "", nil
	}
	return args[0], args[1:]
}

func flags() *flag.FlagSet {
	f := flag.NewFlagSet("siloctl", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	return f
}

func parseFlags(f *flag.FlagSet, args []string) error {
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return flag.ErrHelp
		}
		return badUsage
	}
	return nil
}

func parse(f *flag.FlagSet, args []string, count int) error {
	if err := parseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != count {
		return badUsage
	}
	for _, arg := range f.Args() {
		if strings.TrimSpace(arg) == "" {
			return badUsage
		}
	}
	return nil
}

func (c *CLI) output(value any, err error) error {
	if err != nil {
		return err
	}
	return json.NewEncoder(c.Stdout).Encode(value)
}

func (c *CLI) input(path string, private bool) ([]byte, error) {
	const maxBytes = 1 << 20
	const unreadable = inputError("cannot read input or input exceeds 1 MiB")
	r := c.Stdin
	if path == "-" && r == nil {
		return nil, unreadable
	}
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return nil, unreadable
		}
		defer func() {
			_ = file.Close()
		}()
		info, err := file.Stat()
		if err != nil || !info.Mode().IsRegular() {
			return nil, unreadable
		}
		if private && info.Mode().Perm()&0o077 != 0 {
			return nil, inputError("sensitive input requires a private file (0600) or stdin")
		}
		r = file
	}
	if file, ok := r.(*os.File); private && ok && path == "-" {
		info, err := file.Stat()
		if err != nil || info.Mode()&os.ModeCharDevice != 0 {
			return nil, inputError("pipe sensitive input or use a private file to prevent terminal echo")
		}
	}
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil || len(data) > maxBytes {
		clear(data)
		return nil, unreadable
	}
	return data, nil
}

func (c *CLI) filters(path string, dst any) error {
	if path == "" {
		return nil
	}
	return c.readJSON(path, dst, false)
}

func (c *CLI) readJSON(path string, dst any, private bool) error {
	data, err := c.input(path, private)
	if err != nil {
		return err
	}
	defer clear(data)
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) || decoder.Decode(dst) != nil || decoder.Decode(new(any)) != io.EOF {
		return inputError("expected one JSON object matching the request schema")
	}
	if req, ok := dst.(interface{ Validate() error }); ok && req.Validate() != nil {
		return inputError("invalid request fields")
	}
	return nil
}

func main() {
	cli := &CLI{
		Stdin:  os.Stdin,
		Stdout: os.Stdout,
		Stderr: os.Stderr,
		Env:    os.Getenv,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// Restore default signal handling if a terminal read outlives cancellation.
	context.AfterFunc(ctx, stop)
	code := cli.Run(ctx, os.Args[1:])
	stop()
	os.Exit(code)
}
