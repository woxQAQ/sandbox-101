package component_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

func TestPreviewSigningParameters(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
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
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: harness.ShapePtr(harness.DefaultShape),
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
			_, err := cp.App.Sandbox.Configure(t.Context(), cp.Tenant, "", id, types.ConfigureSandboxRequest{})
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
				delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.ClaimSandboxRequest{
					Image:      harness.DefaultImage,
					Shape:      harness.ShapePtr(harness.DefaultShape),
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

func TestPreviewURLsSurviveRestartAndDualKeyRotation(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	cp.Guest.OnForward = func(_ context.Context, _ hosttypes.Resource, _ int) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer func() {
				_ = server.Close()
			}()
			req, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, req.Body)
			_ = req.Body.Close()
			_, _ = io.WriteString(server, "HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\npreview-ok")
		}()
		return client, nil
	}
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.ClaimSandboxRequest{
		Image:      harness.DefaultImage,
		Shape:      harness.ShapePtr(harness.DefaultShape),
		TTLSeconds: 600,
	})
	if err != nil {
		t.Fatal(err)
	}
	mint := func() string {
		t.Helper()
		path, err := cp.App.Dataplane.PreviewURL(t.Context(), cp.Tenant, dataplane.PreviewRequest{
			SandboxID: delivery.Sandbox.ID,
			Port:      8080,
			TTL:       5 * time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	requestPreview := func(path string, wantStatus int) {
		t.Helper()
		handler := api.New(api.Services{
			Dataplane: cp.App.Dataplane,
		})
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if w.Code != wantStatus {
			t.Fatalf("GET %s = HTTP %d, want %d: %s", path, w.Code, wantStatus, w.Body)
		}
		if wantStatus == http.StatusOK && w.Body.String() != "preview-ok" {
			t.Fatalf("GET %s body = %q, want %q", path, w.Body.String(), "preview-ok")
		}
	}

	url1 := mint()
	requestPreview(url1, http.StatusOK)

	// Restart daemon without rotating: previously minted URL remains valid.
	cp.Reopen(t, nil)
	requestPreview(url1, http.StatusOK)

	// First rotation: k1 moves to Previous, k2 becomes Current.
	// Both url1 (k1) and newly minted url2 (k2) validate during the overlap window.
	if err := cp.App.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	rot1, err := application.RotatePreviewKeys(cp.StateDir)
	if err != nil {
		t.Fatalf("first RotatePreviewKeys: %v", err)
	}
	if !rot1.PreviousKeyRetained || rot1.RotatedAt.IsZero() {
		t.Fatalf("unexpected first rotation metadata: %+v", rot1)
	}
	cp.Reopen(t, nil)
	requestPreview(url1, http.StatusOK)
	url2 := mint()
	if url2 == url1 {
		t.Fatalf("expected new signature after key rotation, got identical url %q", url2)
	}
	requestPreview(url2, http.StatusOK)
	flip := "0"
	if url2[len(url2)-2] == '0' {
		flip = "1"
	}
	requestPreview(url2[:len(url2)-2]+flip+"/", http.StatusNotFound)

	// Second rotation: k2 moves to Previous, k3 becomes Current, k1 is evicted.
	if err := cp.App.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	rot2, err := application.RotatePreviewKeys(cp.StateDir)
	if err != nil {
		t.Fatalf("second RotatePreviewKeys: %v", err)
	}
	if !rot2.PreviousKeyRetained {
		t.Fatalf("expected previous key retained on second rotation: %+v", rot2)
	}
	cp.Reopen(t, nil)
	requestPreview(url1, http.StatusNotFound)
	requestPreview(url2, http.StatusOK)
	url3 := mint()
	requestPreview(url3, http.StatusOK)
}

func TestPreviewPausedSandboxUsesPausedUntilAndAutoResumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := harness.OpenControlPlane(t, nil)
		delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.ClaimSandboxRequest{
			Image:      harness.DefaultImage,
			Shape:      harness.ShapePtr(harness.DefaultShape),
			TTLSeconds: 60,
			OnExpire:   types.OnExpirePause,
			Policy: types.Policy{
				Mode: types.PolicyModeNone,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		id := delivery.Sandbox.ID
		cp.Guest.OnForward = func(_ context.Context, _ hosttypes.Resource, _ int) (net.Conn, error) {
			client, server := net.Pipe()
			go func() {
				defer func() {
					_ = server.Close()
				}()
				reader := bufio.NewReader(server)
				if _, err := http.ReadRequest(reader); err != nil {
					return
				}
				_, _ = io.WriteString(server, "HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nresumed!!")
			}()
			return client, nil
		}

		// Advance past running Deadline and reap -> sandbox auto-pauses with
		// stale Deadline < now < PausedUntil.
		time.Sleep(61 * time.Second)
		if err := cp.App.Sandbox.ExpireLeases(t.Context()); err != nil {
			t.Fatal(err)
		}
		paused, err := cp.App.Catalog.Get(t.Context(), cp.Tenant, id)
		if err != nil || paused.State != types.StatePaused {
			t.Fatalf("expected paused sandbox, got %+v (%v)", paused, err)
		}

		path, err := cp.App.Dataplane.PreviewURL(t.Context(), cp.Tenant, dataplane.PreviewRequest{
			SandboxID: id,
			Port:      8080,
			TTL:       30 * time.Second,
		})
		if err != nil {
			t.Fatalf("PreviewURL on auto-paused sandbox failed: %v", err)
		}
		handler := api.New(api.Services{
			Dataplane: cp.App.Dataplane,
		})
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if w.Code != http.StatusOK || w.Body.String() != "resumed!!" {
			t.Fatalf("GET %s = HTTP %d %q, want 200 \"resumed!!\"", path, w.Code, w.Body.String())
		}
	})
}
