package guest

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/protocol"
)

func TestSystemAgentWaitsForGuestVsockListener(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "vsock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var attempts atomic.Int32
	done := make(chan error, 1)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				done <- err
				return
			}
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			reader := bufio.NewReader(conn)
			line, err := reader.ReadString('\n')
			if err != nil || line != "CONNECT 2046\n" {
				conn.Close()
				done <- io.ErrUnexpectedEOF
				return
			}
			if attempts.Add(1) < 3 {
				conn.Close()
				continue
			}
			if _, err := io.WriteString(conn, "OK 1073741824\n"); err != nil {
				conn.Close()
				done <- err
				return
			}
			frame, err := protocol.ReadFrame(reader)
			if err == nil {
				err = protocol.WriteFrame(conn, &protocol.Frame{
					ID: frame.ID,
					Params: map[string]any{
						"protocol": 1,
						"portal":   "control",
					},
					EOF: true,
				})
			}
			conn.Close()
			done <- err
			return
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := SystemAgent(ctx, socket, "instance", false); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected two pre-listener rejections, got %d attempts", attempts.Load())
	}
}

func TestSystemAgentRestoreVerifiesFrozenAndSamplesClockAfterDial(t *testing.T) {
	t.Run("rejects_unfrozen_or_legacy_ping", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			params map[string]any
		}{
			{
				name: "missing-features",
				params: map[string]any{
					"protocol": 1,
					"portal":   "control",
					"frozen":   true,
				},
			},
			{
				name: "not-frozen",
				params: map[string]any{
					"protocol": 1,
					"portal":   "control",
					"features": []string{"workload_freezer"},
					"state":    "running",
					"frozen":   false,
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				socket := filepath.Join(t.TempDir(), "vsock")
				listener, err := net.Listen("unix", socket)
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
					_, _ = io.WriteString(conn, "OK 1073741824\n")
					frame, err := protocol.ReadFrame(reader)
					if err == nil {
						_ = protocol.WriteFrame(conn, &protocol.Frame{
							ID:     frame.ID,
							Params: tc.params,
							EOF:    true,
						})
					}
				}()
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				if err := SystemAgent(ctx, socket, "instance", true); !errors.Is(err, host.ErrIncompatible) {
					t.Fatalf("SystemAgent(restore=true, %s) = %v, want host.ErrIncompatible", tc.name, err)
				}
			})
		}
	})

	t.Run("samples_clock_sync_after_dial_retries", func(t *testing.T) {
		socket := filepath.Join(t.TempDir(), "vsock")
		listener, err := net.Listen("unix", socket)
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()

		var clockSyncAttempts atomic.Int32
		var dialConnectedAt atomic.Int64
		var observedClockNS atomic.Int64
		done := make(chan error, 1)
		go func() {
			step := 0
			for step < 3 {
				conn, err := listener.Accept()
				if err != nil {
					done <- err
					return
				}
				_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
				reader := bufio.NewReader(conn)
				line, err := reader.ReadString('\n')
				if err != nil || line != "CONNECT 2046\n" {
					conn.Close()
					done <- io.ErrUnexpectedEOF
					return
				}
				// Reject first two clock_sync dial attempts to introduce >=100ms dial backoff.
				if step == 2 && clockSyncAttempts.Add(1) < 3 {
					conn.Close()
					continue
				}
				if step == 2 {
					dialConnectedAt.Store(time.Now().UnixNano())
				}
				if _, err := io.WriteString(conn, "OK 1073741824\n"); err != nil {
					conn.Close()
					done <- err
					return
				}
				frame, err := protocol.ReadFrame(reader)
				if err != nil {
					conn.Close()
					done <- err
					return
				}
				var replyParams map[string]any
				switch frame.Method {
				case "ping":
					replyParams = map[string]any{
						"protocol":   1,
						"portal":     "control",
						"features":   []string{"workload_freezer"},
						"state":      "frozen",
						"frozen":     true,
						"op_id":      "op-1",
						"freeze_gen": 1,
					}
				case "reseed":
					replyParams = map[string]any{
						"entropy_bytes": len(frame.Data),
						"reseed_ioctl":  true,
					}
				case "clock_sync":
					sec := int64(frame.Params["unix_seconds"].(float64))
					nsec := int64(frame.Params["nanoseconds"].(float64))
					observedClockNS.Store(sec*int64(time.Second) + nsec)
					replyParams = map[string]any{}
				}
				err = protocol.WriteFrame(conn, &protocol.Frame{
					ID:     frame.ID,
					Params: replyParams,
					EOF:    true,
				})
				conn.Close()
				if err != nil {
					done <- err
					return
				}
				step++
			}
			done <- nil
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := SystemAgent(ctx, socket, "instance", true); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if observedClockNS.Load() < dialConnectedAt.Load()-int64(5*time.Millisecond) {
			t.Fatalf("clock_sync timestamp %d predated post-retry dial connect %d", observedClockNS.Load(), dialConnectedAt.Load())
		}
	})
}
