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
		{"freeze", "unauthorized", host.ErrIncompatible, false},
		{"freeze", "conflict", host.ErrConflict, false},
		{"freeze", "invalid", host.ErrInvalid, false},
		{"freeze", "resource_exhausted", host.ErrExhausted, false},
		{"freeze", "internal", nil, true},
		{"thaw", "unauthorized", host.ErrIncompatible, false},
		{"thaw", "conflict", host.ErrConflict, false},
		{"thaw", "invalid", host.ErrInvalid, false},
		{"thaw", "internal", nil, true},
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
				_, err = client.Activate(ctx, resource, host.GuestActivation{})
			case "freeze":
				_, err = client.Freeze(ctx, resource, "op-1")
			case "thaw":
				_, err = client.Thaw(ctx, resource, host.GuestThawRequest{
					Mode:      host.GuestThawOwned,
					OpID:      "op-1",
					FreezeGen: 1,
				})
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

func TestGuestFreezeDialVsPostWriteUncertaintyAndInfoReadiness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := Client{}

	// 1. Pre-write dial failure (missing vsock socket) is NOT StatusUncertain.
	missing := host.Resource{
		RunDir: t.TempDir(),
	}
	if _, err := client.Freeze(ctx, missing, "op-dial"); err == nil || errs.IsUncertain(err) {
		t.Fatalf("pre-write dial Freeze = %v (uncertain=%v), want definite non-uncertain error", err, errs.IsUncertain(err))
	}

	// 2. Post-write EOF (guest dropped reply after receiving freeze frame) IS StatusUncertain.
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

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		_, _ = reader.ReadString('\n')
		_, _ = io.WriteString(conn, "OK 2046\n")
		_, _ = protocol.ReadFrame(reader)
		// Drop connection without replying after reading freeze frame.
	}()
	if _, err := client.Freeze(ctx, resource, "op-drop"); err == nil || !errs.IsUncertain(err) {
		t.Fatalf("post-write drop Freeze = %v (uncertain=%v), want StatusUncertain", err, errs.IsUncertain(err))
	}

	// 3. Info rejects quiesced or frozen workload and accepts active && !quiesced && !frozen.
	for _, tc := range []struct {
		name   string
		params map[string]any
		want   error
	}{
		{
			name: "ready",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": false,
				"frozen":   false,
			},
			want: nil,
		},
		{
			name: "ready-with-state",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": false,
				"frozen":   false,
				"state":    "running",
			},
			want: nil,
		},
		{
			name: "freezing-state",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": false,
				"frozen":   false,
				"state":    "freezing",
			},
			want: host.ErrConflict,
		},
		{
			name: "thawing-state",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": false,
				"frozen":   false,
				"state":    "thawing",
			},
			want: host.ErrConflict,
		},
		{
			name: "failed-state",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": false,
				"frozen":   false,
				"state":    "failed",
			},
			want: host.ErrConflict,
		},
		{
			name: "still-frozen",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": false,
				"frozen":   true,
			},
			want: host.ErrConflict,
		},
		{
			name: "still-quiesced",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": true,
				"frozen":   false,
			},
			want: host.ErrConflict,
		},
		{
			name: "legacy-missing-frozen",
			params: map[string]any{
				"protocol": 1,
				"portal":   "workload",
				"active":   true,
				"quiesced": false,
			},
			want: host.ErrIncompatible,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				reader := bufio.NewReader(conn)
				_, _ = reader.ReadString('\n')
				_, _ = io.WriteString(conn, "OK 2048\n")
				req, err := protocol.ReadFrame(reader)
				if err != nil {
					return
				}
				_ = protocol.WriteFrame(conn, &protocol.Frame{
					ID:     req.ID,
					Method: req.Method,
					Params: tc.params,
					EOF:    true,
				})
			}()
			got := client.Info(ctx, resource)
			if tc.want == nil {
				if got != nil {
					t.Fatalf("Info(%s) = %v, want nil", tc.name, got)
				}
			} else if !errors.Is(got, tc.want) {
				t.Fatalf("Info(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func captureThawParams(t *testing.T, ctx context.Context, req host.GuestThawRequest) map[string]any {
	t.Helper()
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

	reqCh := make(chan *protocol.Frame, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		_, _ = reader.ReadString('\n')
		_, _ = io.WriteString(conn, "OK 2046\n")
		frame, readErr := protocol.ReadFrame(reader)
		if readErr != nil {
			return
		}
		reqCh <- frame
		_ = protocol.WriteFrame(conn, &protocol.Frame{
			ID:     frame.ID,
			Method: frame.Method,
			Params: map[string]any{
				"frozen":     false,
				"freeze_gen": req.FreezeGen,
			},
			EOF: true,
		})
	}()

	got, err := (Client{}).Thaw(ctx, resource, req)
	if err != nil {
		t.Fatalf("Thaw failed: %v", err)
	}
	if got.Frozen {
		t.Fatalf("Thaw returned frozen=true")
	}
	return (<-reqCh).Params
}

func TestGuestThawModeEncodingAndValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := (Client{}).Thaw(ctx, host.Resource{
		RunDir: t.TempDir(),
	}, host.GuestThawRequest{
		Mode: host.GuestThawMode(99),
	}); !errors.Is(err, host.ErrInvalid) {
		t.Fatalf("invalid GuestThawMode = %v, want host.ErrInvalid", err)
	}

	for _, tc := range []struct {
		name        string
		req         host.GuestThawRequest
		wantAbort   bool
		wantReclaim bool
	}{
		{
			name: "abort",
			req: host.GuestThawRequest{
				Mode: host.GuestThawAbort,
				OpID: "op-abort",
			},
			wantAbort: true,
		},
		{
			name: "reclaim",
			req: host.GuestThawRequest{
				Mode:      host.GuestThawReclaim,
				FreezeGen: 2,
			},
			wantReclaim: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := captureThawParams(t, ctx, tc.req)
			abortVal, _ := params["abort"].(bool)
			reclaimVal, _ := params["reclaim"].(bool)
			if abortVal != tc.wantAbort || reclaimVal != tc.wantReclaim {
				t.Fatalf("Thaw(%s) wire params = %+v, want abort=%v reclaim=%v", tc.name, params, tc.wantAbort, tc.wantReclaim)
			}
		})
	}

	reclaimZero := captureThawParams(t, ctx, host.GuestThawRequest{
		Mode:      host.GuestThawReclaim,
		FreezeGen: 0,
	})
	if gen, ok := reclaimZero["freeze_gen"].(float64); !ok || gen != 0 || reclaimZero["reclaim"] != true {
		t.Fatalf("Thaw(reclaim, gen=0) wire params = %+v, want explicit freeze_gen=0 and reclaim=true", reclaimZero)
	}
}

func TestGuestActivateFailedStateAndThawStillFailed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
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

	go func() {
		for range 2 {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			reader := bufio.NewReader(conn)
			_, _ = reader.ReadString('\n')
			_, _ = io.WriteString(conn, "OK 2046\n")
			frame, readErr := protocol.ReadFrame(reader)
			if readErr != nil {
				_ = conn.Close()
				return
			}
			var params map[string]any
			if frame.Method == "activate" {
				params = map[string]any{
					"sandbox_id":     "sb-failed",
					"network":        "none",
					"identity_reset": false,
					"state":          "failed",
					"frozen":         false,
					"op_id":          "op-fail",
					"freeze_gen":     1,
				}
			} else {
				params = map[string]any{
					"state":      "failed",
					"frozen":     false,
					"freeze_gen": 1,
				}
			}
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     frame.ID,
				Method: frame.Method,
				Params: params,
				EOF:    true,
			})
			_ = conn.Close()
		}
	}()

	client := Client{}
	act, err := client.Activate(ctx, resource, host.GuestActivation{
		SandboxID:  "sb-failed",
		Network:    "none",
		KeepFrozen: true,
	})
	if err != nil {
		t.Fatalf("Activate failed: %v", err)
	}
	if act.State != "failed" || act.Frozen || act.FreezeGen != 1 || !act.NeedsReclaim() {
		t.Fatalf("Activate parsed %+v, want State=failed Frozen=false FreezeGen=1 NeedsReclaim=true", act)
	}

	if _, err := client.Thaw(ctx, resource, host.GuestThawRequest{
		Mode:      host.GuestThawReclaim,
		FreezeGen: 1,
	}); err == nil || !errs.IsUncertain(err) {
		t.Fatalf("Thaw returning state=failed = %v, want StatusUncertain", err)
	}
}
