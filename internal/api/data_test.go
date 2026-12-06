package api_test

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

	"github.com/woxQAQ/haven/internal/api"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/dataplane"
	"github.com/woxQAQ/haven/internal/errs"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestPreviewSigningParameters(t *testing.T) {
	app, _, _, _ := testapp.SandboxFixture(t)
	owner := auth.Principal{
		TenantID: "tenant",
	}
	claim, err := app.CommandAdmission.Execute(t.Context(), owner, "preview", workflow.Intent{
		Action: "claim",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := api.New(api.Services{
		Authentication: app.Authentication,
		Dataplane:      app.Dataplane,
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
			req := httptest.NewRequest(http.MethodPost, "/v1/sandboxes/"+claim.Result.SandboxID+"/preview?"+tc.query, strings.NewReader(`{}`))
			req.Header.Set("Authorization", "Bearer fixture-root-token")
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
	app, _, guest, _ := testapp.SandboxFixture(t)
	owner := auth.Principal{
		TenantID: "tenant",
	}
	claim, err := app.CommandAdmission.Execute(t.Context(), owner, "preview-handoff", workflow.Intent{
		Action: "claim",
		Image:  testfixture.ColdImage,
		Shape:  testfixture.ColdShape,
	})
	if err != nil {
		t.Fatal(err)
	}
	id := claim.Result.SandboxID
	path, err := app.Dataplane.PreviewURL(t.Context(), owner, dataplane.PreviewRequest{
		SandboxID: id,
		Port:      8080,
		TTL:       time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := api.New(api.Services{
		Dataplane: app.Dataplane,
	})
	check := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if w.Code != want {
			t.Fatalf("HTTP %d, want %d: %s", w.Code, want, w.Body)
		}
	}
	guest.Before = func(string, loomtypes.Resource) error {
		return errs.ErrUnknown
	}
	check(http.StatusBadGateway)
	guest.Before = func(effect string, _ loomtypes.Resource) error {
		if effect == "connect" {
			_, err := app.CommandAdmission.Execute(t.Context(), owner, "configure-during-forward", workflow.Intent{
				Action:    "configure",
				SandboxID: id,
			})
			return err
		}
		return nil
	}
	check(http.StatusConflict)
}

func TestPreviewBoundsForwardAndResponseHeaders(t *testing.T) {
	for _, stage := range []string{
		"forward",
		"headers",
	} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				app, _, guest, _ := testapp.SandboxFixture(t)
				owner := auth.Principal{
					TenantID: "tenant",
				}
				claim, err := app.CommandAdmission.Execute(t.Context(), owner, "preview-timeout-"+stage, workflow.Intent{
					Action:     "claim",
					Image:      testfixture.ColdImage,
					Shape:      testfixture.ColdShape,
					TTLSeconds: 600,
				})
				if err != nil {
					t.Fatal(err)
				}
				path, err := app.Dataplane.PreviewURL(t.Context(), owner, dataplane.PreviewRequest{
					SandboxID: claim.Result.SandboxID,
					Port:      8080,
					TTL:       5 * time.Minute,
				})
				if err != nil {
					t.Fatal(err)
				}
				handler := api.New(api.Services{
					Dataplane: app.Dataplane,
				})
				guest.OnForward = func(ctx context.Context, _ loomtypes.Resource, _ int) (net.Conn, error) {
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
						// The upstream sends no headers; wait until the proxy closes the socket.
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
