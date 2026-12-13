package registry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestRegistryBodyCompletionPreservesConnection(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "small manifest")
	}))
	defer server.Close()
	client := server.Client()
	transport := client.Transport
	var requestCtx context.Context
	client.Transport = progressTransport{
		base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			requestCtx = r.Context()
			return transport.RoundTrip(r)
		}),
	}
	for i := range 2 {
		var reused bool
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				reused = info.Reused
			},
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		closeErr := resp.Body.Close()
		if err != nil || closeErr != nil || string(data) != "small manifest" || requestCtx.Err() != nil {
			t.Fatalf("body=%q read=%v close=%v context=%v", data, err, closeErr, requestCtx.Err())
		}
		if i > 0 && !reused {
			t.Fatal("second response required a new TLS connection")
		}
	}
}

type finalResponse struct {
	cancel context.CancelFunc
}

func (b finalResponse) Read(p []byte) (int, error) {
	b.cancel()
	return copy(p, "ok"), io.EOF
}

func TestRegistryFinalBytesWinOverConcurrentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := http.Client{
		Transport: progressTransport{
			base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    200,
					Request:       r,
					Body:          io.NopCloser(finalResponse{cancel}),
					ContentLength: 2,
				}, nil
			}),
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://registry.invalid/", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	data, err := io.ReadAll(resp.Body)
	if err != nil || string(data) != "ok" {
		t.Fatalf("final bytes=%q, err=%v", data, err)
	}
}
