package storage

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func TestRegistryHTTPRedirectCredentials(t *testing.T) {
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, name := range []string{"Authorization", "Cookie", "Referer", "Accept-Encoding"} {
			if r.Header.Get(name) != "" {
				t.Errorf("unexpected %s at redirect target", name)
			}
		}
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = io.WriteString(w, "opaque")
	}))
	defer cdn.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "alice" || password != "secret:1" {
			t.Error("missing exact registry credential")
		}
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/blob?signature=private", http.StatusFound)
			return
		}
		http.Redirect(w, r, cdn.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	host := origin.Listener.Addr().String()
	hosts := []string{host, cdn.Listener.Addr().String()}
	file := filepath.Join(t.TempDir(), "auth.json")
	encoded := base64.StdEncoding.EncodeToString([]byte("alice:secret:1"))
	data := fmt.Sprintf(`{"auths":{%q:{"auth":%q},%q:{"auth":%q}}}`, host, encoded, hosts[1], encoded)
	if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := RegistryConfig{
		AuthFile:                    file,
		AllowedPrivateRegistries:    hosts,
		AllowInsecureHTTPRegistries: hosts,
		AllowedPrivateCIDRs:         []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
	}
	client, err := cfg.client(types.ImageRef{
		Registry: host,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(t.Context(), "GET", origin.URL+"/start", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Cookie", "private=1")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "opaque" {
		t.Fatalf("expected raw redirected bytes, got %q, %v", body, err)
	}
}

func TestRegistryHTTPNetworkGuard(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("unauthorized connection reached loopback")
	}))
	defer server.Close()
	host := server.Listener.Addr().String()
	for _, tc := range []struct {
		name    string
		target  string
		allowed string
		cidr    string
	}{
		{"missing port", host, "127.0.0.1", "127.0.0.0/8"},
		{"wrong network", host, host, "10.0.0.0/8"},
		{"overbroad loopback", host, host, "126.0.0.0/7"},
		{"resolved loopback", "localhost:443", "", "127.0.0.0/8"},
		{"mapped private", "[::ffff:10.1.2.3]", "", "10.0.0.0/8"},
		{"link local", "169.254.169.254", "169.254.169.254", "169.254.0.0/16"},
		{"metadata", "[fd00:ec2::254]", "[fd00:ec2::254]", "fd00::/8"},
		{"shared network", "100.100.100.200", "100.100.100.200", "100.64.0.0/10"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := RegistryConfig{
				AllowedPrivateRegistries:    []string{tc.allowed},
				AllowInsecureHTTPRegistries: []string{tc.target},
				AllowedPrivateCIDRs:         []netip.Prefix{netip.MustParsePrefix(tc.cidr)},
			}
			client, err := cfg.client(types.ImageRef{
				Registry: tc.target,
			})
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Get("http://" + tc.target)
			if err == nil {
				resp.Body.Close()
				t.Fatal("unexpected successful request")
			}
			if domain, ok := types.AsDomainError(err); !ok || domain.Code != types.ErrCodeInvalidInput {
				t.Fatalf("expected policy rejection, got %v", err)
			}
		})
	}
}

type hubExchange func(*http.Request) (*http.Response, error)

func (f hubExchange) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestRegistryHTTPHubChallenge(t *testing.T) {
	client, err := (RegistryConfig{}).client(types.ImageRef{
		Registry:   "docker.io",
		Repository: "library/alpine",
	})
	if err != nil {
		t.Fatal(err)
	}
	client.Transport.(*registryTransport).public.RegisterProtocol("https", hubExchange(func(r *http.Request) (*http.Response, error) {
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       http.NoBody,
		}
		switch r.URL.Host {
		case "registry-1.docker.io":
			if r.Header.Get("Authorization") != "Bearer public" {
				resp.StatusCode = http.StatusUnauthorized
				resp.Header.Set("WWW-Authenticate", `Bearer realm="https://attacker.example/token",scope="repository:other:push"`)
			}
		case "auth.docker.io":
			q := r.URL.Query()
			if r.URL.Path != "/token" || q.Get("scope") != "repository:library/alpine:pull" || q.Get("service") != "registry.docker.io" || r.Header.Get("Authorization") != "" {
				t.Error("token request escaped anonymous pull scope")
			}
			resp.Body = io.NopCloser(strings.NewReader(`{"token":"public"}`))
		default:
			t.Fatal("unexpected token destination")
		}
		return resp, nil
	}))
	req, err := http.NewRequestWithContext(t.Context(), "GET", "https://registry-1.docker.io/v2/library/alpine/manifests/latest", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("private", "secret")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatal("pull did not retry with scoped bearer token")
	}
}
