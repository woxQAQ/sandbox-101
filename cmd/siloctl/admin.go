package main

import (
	"context"
	"flag"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func (c *CLI) admin(f *flag.FlagSet, args []string, count int) (*sdk.AdminClient, error) {
	socket := f.String("admin-socket", c.getenv("SILO_ADMIN_SOCKET"), "local administration socket")
	if err := parse(f, args, count); err != nil {
		return nil, err
	}
	if *socket == "" {
		return nil, inputError("set SILO_ADMIN_SOCKET or pass --admin-socket PATH")
	}
	client, err := sdk.NewAdminClient(sdk.AdminConfig{
		SocketPath: *socket,
	})
	if err != nil {
		return nil, inputError("expected an absolute admin socket path")
	}
	return client, nil
}

// RunStatus reads node health and capacity over the admin socket.
func (c *CLI) RunStatus(ctx context.Context, args []string) error {
	client, err := c.admin(flags(), args, 0)
	if err != nil {
		return err
	}
	return c.output(client.GetNodeStatus(ctx))
}

// RunDrain explicitly enables or disables draining.
func (c *CLI) RunDrain(ctx context.Context, args []string) error {
	f := flags()
	client, err := c.admin(f, args, 1)
	if err != nil {
		return err
	}
	if f.Arg(0) != "on" && f.Arg(0) != "off" {
		return badUsage
	}
	return c.output(client.SetDraining(ctx, types.SetDrainingRequest{
		Draining: f.Arg(0) == "on",
	}))
}

// RunImage manages node-public images over the admin socket.
func (c *CLI) RunImage(ctx context.Context, args []string) error {
	op, args := split(args)
	f := flags()
	var digest, file string
	count := 1
	switch op {
	case "import":
		f.StringVar(&digest, "digest", "", "expected single-platform manifest digest (sha256:...)")
	case "list":
		count = 0
		f.StringVar(&file, "file", "", "list filters")
	case "get", "delete":
	default:
		return badUsage
	}
	client, err := c.admin(f, args, count)
	if err != nil {
		return err
	}
	switch op {
	case "import":
		return c.output(client.ImportImage(ctx, types.ImportImageRequest{
			Reference: f.Arg(0),
			Digest:    digest,
		}))
	case "get":
		return c.output(client.GetImage(ctx, f.Arg(0)))
	case "delete":
		return client.DeleteImage(ctx, types.DeleteImageRequest{
			Digest: f.Arg(0),
		})
	}
	var req types.ListImagesRequest
	if err := c.filters(file, &req); err != nil {
		return err
	}
	return c.output(client.ListImages(ctx, req))
}
