package component_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestPreviewSigningParameters(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.Command{
		Image: harness.DefaultImage,
		Shape: harness.DefaultShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := api.New(api.Services{
		Authentication: cp.App.Authentication,
		Dataplane:      cp.App.Dataplane,
	})
	for _, tc := range []struct {
		query  string
		status int
	}{
		{"port=8080", http.StatusOK},
		{"port=8080&ttl_seconds=1", http.StatusOK},
		{"port=abc", http.StatusBadRequest},
		{"port=65536", http.StatusBadRequest},
		{"port=8080&ttl_seconds=", http.StatusBadRequest},
		{"port=8080&ttl_seconds=abc", http.StatusBadRequest},
		{"port=8080&ttl_seconds=0", http.StatusBadRequest},
		{"port=8080&ttl_seconds=-1", http.StatusBadRequest},
		{"port=8080&ttl_seconds=9223372037", http.StatusBadRequest},
		{"port=8080&ttl_seconds=10&ttl_seconds=20", http.StatusBadRequest},
		{"port=8080&ttl_seconds=%zz", http.StatusBadRequest},
	} {
		t.Run(tc.query, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/sandboxes/"+delivery.Sandbox.ID+"/preview?"+tc.query, strings.NewReader(`{}`))
			req.Header.Set("Authorization", "Bearer "+harness.RootToken)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("HTTP %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			if tc.status == http.StatusOK {
				var body map[string]string
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || !strings.HasPrefix(body["url"], "/preview/") {
					t.Fatalf("preview response missing signed url: %s (%v)", w.Body, err)
				}
				return
			}
			var failure types.APIError
			if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || failure.Code != types.CodeInvalid {
				t.Fatalf("invalid preview error body: %s (%v)", w.Body, err)
			}
		})
	}
}

func TestPreviewPreservesAdmissionErrorsDuringForward(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.Command{
		Image: harness.DefaultImage,
		Shape: harness.DefaultShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	id := delivery.Sandbox.ID
	path, err := cp.App.Dataplane.PreviewURL(t.Context(), cp.Tenant, dataplane.PreviewRequest{
		SandboxID: id,
		Port:      8080,
		TTL:       time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := api.New(api.Services{
		Dataplane: cp.App.Dataplane,
	})
	check := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if w.Code != want {
			t.Fatalf("HTTP %d, want %d: %s", w.Code, want, w.Body)
		}
	}
	cp.Guest.Before = func(string, hosttypes.Resource) error {
		return errs.NewUncertain("test.guest.before")
	}
	check(http.StatusBadGateway)
	cp.Guest.Before = func(effect string, _ hosttypes.Resource) error {
		if effect == "connect" {
			_, err := cp.App.Sandbox.Configure(t.Context(), cp.Tenant, "", types.Command{
				SandboxID: id,
			})
			return err
		}
		return nil
	}
	check(http.StatusConflict)
}

func TestPreviewBoundsForwardAndResponseHeaders(t *testing.T) {
	for _, stage := range []string{"forward", "headers"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cp := harness.OpenControlPlane(t, nil)
				delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.Command{
					Image:      harness.DefaultImage,
					Shape:      harness.DefaultShape,
					TTLSeconds: 600,
				})
				if err != nil {
					t.Fatal(err)
				}
				path, err := cp.App.Dataplane.PreviewURL(t.Context(), cp.Tenant, dataplane.PreviewRequest{
					SandboxID: delivery.Sandbox.ID,
					Port:      8080,
					TTL:       5 * time.Minute,
				})
				if err != nil {
					t.Fatal(err)
				}
				handler := api.New(api.Services{
					Dataplane: cp.App.Dataplane,
				})
				cp.Guest.OnForward = func(ctx context.Context, _ hosttypes.Resource, _ int) (net.Conn, error) {
					if stage == "forward" {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					client, server := net.Pipe()
					go func() {
						defer func() {
							_ = server.Close()
						}()
						reader := bufio.NewReader(server)
						if _, err := http.ReadRequest(reader); err != nil {
							t.Error(err)
						}
						_, _ = reader.ReadByte()
					}()
					return client, nil
				}
				start := time.Now()
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
				elapsed := time.Since(start)
				if w.Code != http.StatusBadGateway {
					t.Fatalf("%s returned HTTP %d, want 502: %s", stage, w.Code, w.Body)
				}
				if w.Header().Get("Referrer-Policy") != "no-referrer" {
					t.Fatalf("missing Referrer-Policy on preview timeout: %v", w.Header())
				}
				var failure types.APIError
				if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || failure.Code != types.CodeInternal {
					t.Fatalf("unexpected timeout error body: %s (%v)", w.Body, err)
				}
				want := 5 * time.Second
				if stage == "headers" {
					want = 30 * time.Second
				}
				if elapsed < want || elapsed > want+time.Second {
					t.Fatalf("%s ended after %v, want ~%v", stage, elapsed, want)
				}
			})
		})
	}
}
