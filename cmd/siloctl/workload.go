package main

import (
	"context"
	"errors"
	"io"
	"strconv"

	"github.com/woxQAQ/silo/protocol"
)

type guestExit int

func (guestExit) Error() string {
	return "guest process exited unsuccessfully"
}

// RunExec preserves separate guest output streams and the guest exit status.
func (c *CLI) RunExec(ctx context.Context, args []string) error {
	r := c.remote(false)
	f := r.flags
	var req protocol.ExecRequest
	f.StringVar(&req.Cwd, "cwd", "", "guest working directory")
	f.StringVar(&req.User, "user", "", "guest user")
	f.Func("timeout-ms", "execution timeout in milliseconds", decimal(&req.TimeoutMs))
	env := f.String("env-file", "", "guest environment JSON")
	if err := parseFlags(f, args); err != nil {
		return err
	}
	id, command := split(f.Args())
	if len(command) > 0 && command[0] == "--" {
		command = command[1:]
	}
	req.Command, req.Args = split(command)
	if id == "" || req.Command == "" {
		return badUsage
	}
	if *env != "" {
		if err := c.readJSON(*env, &req.Env, false); err != nil {
			return err
		}
	}
	client, err := c.connect(r)
	if err != nil {
		return err
	}
	session, err := client.OpenSession(ctx, id, r.opts...)
	if err != nil {
		return err
	}
	defer func() {
		_ = session.Close()
	}()
	result, err := session.Exec(ctx, req)
	if _, writeErr := c.Stdout.Write(result.Stdout); writeErr != nil {
		return writeErr
	}
	if _, writeErr := c.Stderr.Write(result.Stderr); writeErr != nil {
		return writeErr
	}
	if result.TimedOut {
		return guestExit(124)
	}
	if err != nil {
		return err
	}
	if result.ExitCode < 0 || result.ExitCode > 255 {
		return guestExit(255)
	}
	if result.ExitCode != 0 {
		return guestExit(result.ExitCode)
	}
	return nil
}

// RunPortForward bridges one raw connection. EOF on stdin finishes the request
// while leaving the response readable until the guest closes its write side.
func (c *CLI) RunPortForward(ctx context.Context, args []string) error {
	r := c.remote(false)
	if err := parse(r.flags, args, 2); err != nil {
		return err
	}
	port, err := strconv.ParseUint(r.flags.Arg(1), 10, 16)
	if err != nil || port == 0 || r.tokenFile == "-" {
		return badUsage
	}
	client, err := c.connect(r)
	if err != nil {
		return err
	}
	conn, err := client.OpenPort(ctx, r.flags.Arg(0), uint16(port), r.opts...)
	if err != nil {
		return err
	}
	defer func() {
		_ = conn.Close()
	}()
	writer, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		return errors.ErrUnsupported
	}
	// A guest may close before stdin produces another byte. Never wait for
	// a blocked terminal read once the response stream has finished.
	upload := make(chan error, 1)
	go func() {
		_, err := io.Copy(conn, c.Stdin)
		if err == nil {
			err = writer.CloseWrite()
		}
		upload <- err
		if err != nil {
			_ = conn.Close()
		}
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	_, err = io.Copy(c.Stdout, conn)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	select {
	case inputErr := <-upload:
		return errors.Join(inputErr, err)
	default:
		return err
	}
}
