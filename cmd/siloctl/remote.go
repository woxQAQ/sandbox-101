package main

import (
	"context"
	"flag"
	"strconv"
	"strings"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

type remote struct {
	flags     *flag.FlagSet
	url       string
	tokenFile string
	requestID string
	key       string
	opts      []sdk.CallOption
}

func (c *CLI) remote(write bool) *remote {
	r := &remote{
		flags: flags(),
	}
	r.flags.StringVar(&r.url, "base-url", c.getenv("SILO_BASE_URL"), "business API URL")
	r.flags.StringVar(&r.tokenFile, "token-file", "", "private capability file")
	r.flags.StringVar(&r.requestID, "request-id", "", "request correlation ID")
	if write {
		r.flags.StringVar(&r.key, "idempotency-key", "", "write idempotency key")
	}
	return r
}

func (c *CLI) connect(r *remote) (*sdk.Client, error) {
	token := c.getenv("SILO_TOKEN")
	if r.tokenFile != "" {
		data, err := c.input(r.tokenFile, true)
		if err != nil {
			return nil, err
		}
		token = strings.TrimSpace(string(data))
		clear(data)
	}
	if r.url == "" || token == "" {
		return nil, inputError("provide --base-url and --token-file or SILO_BASE_URL and SILO_TOKEN")
	}
	if r.requestID != "" {
		r.opts = append(r.opts, sdk.WithRequestID(r.requestID))
	}
	if r.key != "" {
		r.opts = append(r.opts, sdk.WithIdempotencyKey(r.key))
	}
	client, err := sdk.NewClient(sdk.ClientConfig{
		BaseURL: r.url,
		Token:   token,
	})
	if err != nil {
		return nil, inputError("invalid base URL or capability token")
	}
	return client, nil
}

// Parse decimal counters explicitly. flag.Uint64 treats leading zeros as
// octal, which would silently change a revision precondition.
func decimal(dst *uint64) func(string) error {
	return func(value string) error {
		n, err := strconv.ParseUint(value, 10, 64)
		*dst = n
		return err
	}
}

type sandboxOptions struct {
	file     string
	revision uint64
	ttl      uint64
}

func (s *sandboxOptions) parse(f *flag.FlagSet, op string, args []string) error {
	count := 1
	switch op {
	case "create", "fork":
		count = 0
		f.StringVar(&s.file, "file", "-", "request JSON")
	case "list":
		count = 0
		f.StringVar(&s.file, "file", "", "list filters")
	case "get":
	case "renew", "egress", "pause", "resume", "destroy":
		f.Func("expected-revision", "revision precondition", decimal(&s.revision))
		if op == "renew" {
			f.Func("ttl-seconds", "lease duration", decimal(&s.ttl))
		}
		if op == "egress" {
			f.StringVar(&s.file, "file", "-", "replacement EgressSpec JSON")
		}
	default:
		return badUsage
	}
	return parse(f, args, count)
}

// RunSandbox keeps omitted fork overrides distinct from explicit empty objects.
func (c *CLI) RunSandbox(ctx context.Context, args []string) error {
	op, args := split(args)
	r := c.remote(op != "get" && op != "list")
	var opts sandboxOptions
	if err := opts.parse(r.flags, op, args); err != nil {
		return err
	}
	client, err := c.connect(r)
	if err != nil {
		return err
	}
	id := r.flags.Arg(0)
	switch op {
	case "create":
		var req types.CreateSandboxRequest
		if err := c.readJSON(opts.file, &req, false); err != nil {
			return err
		}
		return c.output(client.CreateSandbox(ctx, req, r.opts...))
	case "fork":
		var req types.ForkSandboxRequest
		if err := c.readJSON(opts.file, &req, false); err != nil {
			return err
		}
		return c.output(client.ForkSandbox(ctx, req, r.opts...))
	case "list":
		var req types.ListSandboxesRequest
		if err := c.filters(opts.file, &req); err != nil {
			return err
		}
		return c.output(client.ListSandboxes(ctx, req, r.opts...))
	case "get":
		return c.output(client.GetSandbox(ctx, id, r.opts...))
	case "renew":
		req := types.RenewSandboxRequest{
			SandboxID:        id,
			ExpectedRevision: opts.revision,
			TTLSeconds:       opts.ttl,
		}
		if req.Validate() != nil {
			return inputError("renew requires --ttl-seconds with a positive lease duration")
		}
		return c.output(client.RenewSandbox(ctx, req, r.opts...))
	case "egress":
		req := types.SetEgressRequest{
			SandboxID:        id,
			ExpectedRevision: opts.revision,
		}
		if err := c.readJSON(opts.file, &req.Egress, false); err != nil {
			return err
		}
		return c.output(client.SetEgress(ctx, req, r.opts...))
	case "pause":
		req := types.PauseSandboxRequest{
			SandboxID:        id,
			ExpectedRevision: opts.revision,
		}
		return c.output(client.PauseSandbox(ctx, req, r.opts...))
	case "resume":
		req := types.ResumeSandboxRequest{
			SandboxID:        id,
			ExpectedRevision: opts.revision,
		}
		return c.output(client.ResumeSandbox(ctx, req, r.opts...))
	case "destroy":
		req := types.DestroySandboxRequest{
			SandboxID:        id,
			ExpectedRevision: opts.revision,
		}
		return client.DestroySandbox(ctx, req, r.opts...)
	default:
		return badUsage
	}
}

// RunSnapshot captures a sandbox or queries and deletes private snapshots.
func (c *CLI) RunSnapshot(ctx context.Context, args []string) error {
	op, args := split(args)
	r := c.remote(op == "capture" || op == "delete")
	var file string
	count := 1
	switch op {
	case "list":
		count = 0
		r.flags.StringVar(&file, "file", "", "list filters")
	case "get", "capture", "delete":
	default:
		return badUsage
	}
	if err := parse(r.flags, args, count); err != nil {
		return err
	}
	client, err := c.connect(r)
	if err != nil {
		return err
	}
	id := r.flags.Arg(0)
	switch op {
	case "get":
		return c.output(client.GetSnapshot(ctx, id, r.opts...))
	case "capture":
		return c.output(client.CaptureSnapshot(ctx, types.CaptureSnapshotRequest{
			SandboxID: id,
		}, r.opts...))
	case "delete":
		return client.DeleteSnapshot(ctx, types.DeleteSnapshotRequest{
			SnapshotID: id,
		}, r.opts...)
	}
	var req types.ListSnapshotsRequest
	if err := c.filters(file, &req); err != nil {
		return err
	}
	return c.output(client.ListSnapshots(ctx, req, r.opts...))
}
