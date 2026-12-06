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

	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/unixsock"
	"github.com/woxQAQ/haven/protocol"
)

// Keep the control client's structured failure/keyed execution matrix at the
// actual CH handshake and protobuf boundary, using only an owned Unix peer.
func TestHavenGuestStructuredFailuresAndKeyedFence(t *testing.T) {
	for _, scenario := range []struct {
		method string
		code   string
		want   error
	}{
		{"activate", "invalid", nil},
		{"info", "not_found", errs.ErrManualRecovery},
		{"prepare_template", "conflict", errs.ErrConflict},
		{"prepare_template", "quiesced", errs.ErrConflict},
		{"activate", "resource_exhausted", errs.ErrExhausted},
		{"activate", "unauthorized", nil},
		{"info", "internal", nil},
		{"info", "future_code", nil},
		{"info", "", nil},
		{"exec", "invalid", errs.ErrInvalid},
		{"exec", "result_unknown", errs.ErrUnknown},
		{"exec", "exec_in_progress", errs.ErrConflict},
		{"exec", "exec_key_conflict", errs.ErrConflict},
		{"exec", "exec_ledger_capacity_exhausted", errs.ErrExhausted},
		{"exec", "internal", errs.ErrUnknown},
		{"exec", "future_code", errs.ErrUnknown},
		{"exec", "", errs.ErrUnknown},
	} {
		t.Run(scenario.method+"/"+scenario.code, func(t *testing.T) {
			resource := loomtypes.Resource{
				RunDir: t.TempDir(),
			}
			if err := os.Mkdir(filepath.Join(resource.RunDir, "io"), 0o700); err != nil {
				t.Fatal(err)
			}
			listener, err := unixsock.Listen(Socket(resource))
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
					if scenario.method == "exec" && (request.Params["exec_key"] != "same-key" || request.Params["command"] != "true") {
						return fmt.Errorf("keyed execution identity changed")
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
				err = client.Activate(ctx, resource, Activation{})
			case "prepare_template":
				err = client.PrepareTemplate(ctx, resource)
			case "exec":
				err = client.Exec(ctx, resource, "same-key", "true")
			}
			if err == nil || strings.Contains(err.Error(), "system.rs") {
				t.Fatalf("structured failure: %#v", err)
			}
			if scenario.want != nil {
				if !errors.Is(err, scenario.want) {
					t.Fatalf("structured failure = %v, want %v", err, scenario.want)
				}
			} else {
				for _, unexpected := range []error{
					errs.ErrConflict,
					errs.ErrUnknown,
					errs.ErrManualRecovery,
					errs.ErrExhausted,
					errs.ErrInvalid,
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
