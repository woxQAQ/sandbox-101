package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/types"
)

func TestUpgradeRetainsReadAheadAndHalfClose(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: silo-v1\r\nX-Silo-Port-Status: ready\r\n\r\nhead")
		payload, err := io.ReadAll(conn)
		if err != nil {
			t.Error(err)
			return
		}
		conn.Write(payload)
	}))
	defer server.Close()
	client, err := NewClient(ClientConfig{
		BaseURL:    server.URL,
		Token:      "cap",
		HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	conn, err := client.OpenPort(ctx, "box", 8080)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err = io.WriteString(conn, "tail"); err != nil {
		t.Fatal(err)
	}
	if err = conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(conn)
	if err != nil || string(data) != "headtail" {
		t.Fatalf("after half-close got %q, %v", data, err)
	}
}

type controlTransport func(*http.Request) (*http.Response, error)

func (f controlTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestRetryStopsAtUnknownOutcome(t *testing.T) {
	var bodies []string
	var key string
	transport := controlTransport(func(r *http.Request) (*http.Response, error) {
		data, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if r.Header.Get("Idempotency-Key") != key {
			t.Fatal("request changed idempotency key")
		}
		bodies = append(bodies, string(data))
		code, body := 503, `{"code":"Unavailable","recovery":"Retryable"}`
		if len(bodies) > 1 {
			code, body = 504, `{"code":"OutcomeUnknown","recovery":"OutcomeUnknown","target_id":"box"}`
		}
		return &http.Response{
			StatusCode: code,
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})
	client, err := NewClient(ClientConfig{
		BaseURL: "https://node",
		Token:   "cap",
		HTTPClient: &http.Client{
			Transport: transport,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := types.RenewSandboxRequest{
		SandboxID:        "box",
		TTLSeconds:       60,
		ExpectedRevision: 4,
	}
	_, err = client.RenewSandbox(t.Context(), req)
	if !IsRetryable(err) || len(bodies) != 1 {
		t.Fatalf("unkeyed write sent %d times: %v", len(bodies), err)
	}
	bodies = nil
	key = "key"
	_, err = client.RenewSandbox(t.Context(), req, WithIdempotencyKey(key))
	e, ok := AsAPIError(err)
	if !ok || !IsOutcomeUnknown(err) || e.TargetID != "box" {
		t.Fatalf("lost reconciliation target: %v", err)
	}
	if len(bodies) != 2 || bodies[0] == "" || bodies[0] != bodies[1] {
		t.Fatalf("unexpected replays: %q", bodies)
	}
}

func TestCapabilityCannotFollowRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/elsewhere" {
			t.Error("followed a redirect with an authenticated request")
			return
		}
		if r.Header.Get("Authorization") == "" {
			t.Error("missing initial capability")
		}
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client, err := NewClient(ClientConfig{
		BaseURL:    server.URL,
		Token:      "cap",
		HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.GetSandbox(t.Context(), "box"); err == nil || IsRetryable(err) {
		t.Fatalf("unexpected redirect result: %v", err)
	}
}

func TestImportImageReferences(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	for _, ref := range []string{"registry.example.org:5000/team/base:v2", "/srv/images/base.tar.zst"} {
		t.Run(filepath.Base(ref), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "admin.sock")
			listener, err := net.Listen("unix", path)
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			mux.HandleFunc("POST /v1/admin/images", func(w http.ResponseWriter, r *http.Request) {
				var body map[string]string
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["reference"] != ref {
					t.Errorf("import body = %v, want reference %q, err = %v", body, ref, err)
				}
				fmt.Fprintf(w, `{"digest":%q,"state":"ready"}`, digest)
			})
			server := &http.Server{
				Handler: mux,
			}
			go server.Serve(listener)
			defer server.Close()
			admin, err := NewAdminClient(AdminConfig{
				SocketPath: path,
			})
			if err != nil {
				t.Fatal(err)
			}
			image, err := admin.ImportImage(t.Context(), types.ImportImageRequest{
				Reference: ref,
			})
			if err != nil || image.Digest != digest {
				t.Fatalf("import digest = %q, want %q, err = %v", image.Digest, digest, err)
			}
		})
	}
}

func TestCreateSandboxResolvesImageTag(t *testing.T) {
	const tag = "registry.example.org:5000/team/base:v2"
	digest := "sha256:" + strings.Repeat("b", 64)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Source map[string]string `json:"source"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.Source["kind"] != "image" || body.Source["id"] != tag {
			t.Errorf("create source = %v, want image %q", body.Source, tag)
		}
		fmt.Fprintf(w, `{"id":"box","source":{"kind":"image","id":%q}}`, digest)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	client, err := NewClient(ClientConfig{
		BaseURL: server.URL,
		Token:   "cap",
	})
	if err != nil {
		t.Fatal(err)
	}
	box, err := client.CreateSandbox(t.Context(), types.CreateSandboxRequest{
		Source: types.SandboxSource{
			Kind: types.SandboxSourceImage,
			ID:   tag,
		},
		Shape: types.Shape{
			VCPUs:     1,
			MemoryMiB: 384,
			DiskMiB:   128,
		},
		Lifecycle: types.LifecyclePolicy{
			OnExpire: types.ExpireActionDestroy,
		},
		TTLSeconds: 300,
	})
	if err != nil || box.Source.Kind != types.SandboxSourceImage || box.Source.ID != digest {
		t.Fatalf("sandbox source = %v, want image %q, err = %v", box.Source, digest, err)
	}
}

func TestAdminNeverFallsBackToCallerTransport(t *testing.T) {
	called := false
	transport := controlTransport(func(*http.Request) (*http.Response, error) {
		called = true
		return nil, errors.New("unexpected fallback")
	})
	client, err := NewAdminClient(AdminConfig{
		SocketPath: filepath.Join(t.TempDir(), "missing.sock"),
		HTTPClient: &http.Client{
			Transport: transport,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.GetNodeStatus(t.Context()); err == nil || called {
		t.Fatalf("missing socket: err=%v, fallback=%t", err, called)
	}
}
