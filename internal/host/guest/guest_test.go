package guest

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/unixsock"
	"github.com/woxQAQ/silo/protocol"
)

// Keep the control client's structured failure matrix at the actual CH
// handshake and wire frame boundary, using only an owned Unix peer.
func TestSiloGuestStructuredFailures(t *testing.T) {
	for _, scenario := range []struct {
		method        string
		code          string
		want          error
		wantUncertain bool
	}{
		{"activate", "invalid", nil, false},
		{"info", "not_found", host.ErrIncompatible, false},
		{"prepare_template", "conflict", host.ErrConflict, false},
		{"prepare_template", "quiesced", host.ErrConflict, false},
		{"activate", "resource_exhausted", host.ErrExhausted, false},
		{"activate", "unauthorized", nil, false},
		{"info", "internal", nil, false},
		{"info", "future_code", nil, false},
		{"info", "", nil, false},
		{"exec", "invalid", host.ErrInvalid, false},
		{"exec", "conflict", host.ErrConflict, false},
		{"exec", "quiesced", host.ErrConflict, false},
		{"exec", "resource_exhausted", host.ErrExhausted, false},
		{"exec", "internal", nil, true},
		{"exec", "future_code", nil, true},
		{"exec", "", nil, true},
	} {
		t.Run(scenario.method+"/"+scenario.code, func(t *testing.T) {
			resource := host.Resource{
				RunDir: t.TempDir(),
			}
			if err := os.Mkdir(filepath.Join(resource.RunDir, "io"), 0o700); err != nil {
				t.Fatal(err)
			}
			listener, err := unixsock.Listen(host.GuestSocket(resource))
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- func() error {
					conn, err := listener.Accept()
					if err != nil {
						return err
					}
					defer conn.Close()
					_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
					reader := bufio.NewReader(conn)
					line, err := reader.ReadString('\n')
					if err != nil {
						return err
					}
					port := 2046
					if scenario.method == "info" || scenario.method == "exec" {
						port = 2048
					}
					if line != fmt.Sprintf("CONNECT %d\n", port) {
						return fmt.Errorf("unexpected portal handshake %q", line)
					}
					if _, err = io.WriteString(conn, fmt.Sprintf("OK %d\n", port)); err != nil {
						return err
					}
					request, err := protocol.ReadFrame(reader)
					if err != nil {
						return err
					}
					if request.Method != scenario.method || request.ID == "" || !request.EOF {
						return fmt.Errorf("invalid correlated control request")
					}
					if scenario.method == "exec" && request.Params["command"] != "true" {
						return fmt.Errorf("unexpected exec command")
					}
					return protocol.WriteFrame(conn, &protocol.Frame{
						ID:     request.ID,
						Method: request.Method,
						Params: map[string]any{
							"error_code": scenario.code,
						},
						Error: "private guest/agent/src/system.rs:42:7",
						EOF:   true,
					})
				}()
			}()
			client := Client{}
			switch scenario.method {
			case "info":
				err = client.Info(ctx, resource)
			case "activate":
				err = client.Activate(ctx, resource, host.GuestActivation{})
			case "prepare_template":
				err = client.PrepareTemplate(ctx, resource)
			case "exec":
				err = client.Exec(ctx, resource, "true")
			}
			if err == nil || strings.Contains(err.Error(), "system.rs") {
				t.Fatalf("structured failure: %#v", err)
			}
			if scenario.want != nil {
				if !errors.Is(err, scenario.want) {
					t.Fatalf("structured failure = %v, want %v", err, scenario.want)
				}
			} else if scenario.wantUncertain {
				if !errs.IsUncertain(err) {
					t.Fatalf("structured failure = %v, want StatusUncertain (got %v)", err, errs.StatusOf(err))
				}
			} else {
				if errs.IsUncertain(err) {
					t.Fatalf("untyped failure %s/%s unexpectedly resolved Uncertain: %v", scenario.method, scenario.code, err)
				}
				for _, unexpected := range []error{
					host.ErrConflict,
					host.ErrIncompatible,
					host.ErrExhausted,
					host.ErrInvalid,
				} {
					if errors.Is(err, unexpected) {
						t.Fatalf("untyped failure %s/%s unexpectedly matched %v: %v", scenario.method, scenario.code, unexpected, err)
					}
				}
			}
			if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
		})
	}
}
