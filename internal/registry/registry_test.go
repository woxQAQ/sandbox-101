package registry

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/netguard"
)

func TestDialRegistryRejectsNonPublicDestinations(t *testing.T) {
	for _, addr := range []string{
		"127.0.0.1:443",
		"[::ffff:127.0.0.1]:443",
		"169.254.169.254:443",
		"10.0.0.1:443",
	} {
		conn, err := dialRegistry(t.Context(), "tcp", addr)
		if conn != nil {
			_ = conn.Close()
		}
		if !errors.Is(err, ErrDenied) || !errors.Is(err, netguard.ErrDenied) {
			t.Errorf("%s: expected registry and destination policy errors, got %v", addr, err)
		}
	}
}

func TestClientClassifiesRedirectPolicyAndTransportFailure(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://registry.invalid/manifest", http.StatusFound)
	}))
	defer server.Close()
	client := NewClient(Options{
		Transport: PublicHTTPS(server.Client().Transport.(*http.Transport)),
	})
	host := server.Listener.Addr().String()
	repo, err := client.Open(host + "/guest")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.FetchReference(t.Context(), host+"/guest:v1"); !errors.Is(err, ErrDenied) || errs.IsTemporary(err) {
		t.Fatalf("HTTP downgrade should be permanent ErrDenied: %v", err)
	}
	server.Close()
	if _, _, err := repo.FetchReference(t.Context(), host+"/guest:v1"); !errs.IsTemporary(err) {
		t.Fatalf("connection failure should be temporary: %v", err)
	}
}

func TestClientClassifiesNotFoundAndServerBusy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		wantTemp bool
		wantMiss bool
	}{
		{
			name:     "not_found",
			status:   http.StatusNotFound,
			wantMiss: true,
		},
		{
			name:     "rate_limited",
			status:   http.StatusTooManyRequests,
			wantTemp: true,
		},
		{
			name:     "service_unavailable",
			status:   http.StatusServiceUnavailable,
			wantTemp: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := NewClient(Options{
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					return &http.Response{
						Request:    r,
						StatusCode: tc.status,
						Body:       http.NoBody,
					}, nil
				}),
			})
			repo, err := client.Open("registry.invalid/guest")
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = repo.FetchReference(t.Context(), "registry.invalid/guest:v1")
			if tc.wantMiss && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected os.ErrNotExist, got %v", err)
			}
			if tc.wantTemp && !errs.IsTemporary(err) {
				t.Fatalf("expected temporary error, got %v", err)
			}
		})
	}
}
