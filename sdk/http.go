package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/woxQAQ/silo/types"
)

type endpoint struct {
	base      string
	token     string
	transport http.RoundTripper
	streams   *http.Transport
	timeout   time.Duration
}

func newEndpoint(base string, cfg ClientConfig) endpoint {
	var client http.Client
	if cfg.HTTPClient != nil {
		client = *cfg.HTTPClient
	}
	t := &http.Transport{
		TLSHandshakeTimeout: 10 * time.Second,
	}
	// Copy only connection settings. Proxies and TLS dial overrides could route
	// credentials elsewhere or bypass the standard HTTPS handshake.
	if supplied, ok := client.Transport.(*http.Transport); ok {
		t.DialContext = supplied.DialContext
		t.ResponseHeaderTimeout = supplied.ResponseHeaderTimeout
		t.MaxResponseHeaderBytes = supplied.MaxResponseHeaderBytes
		if supplied.TLSHandshakeTimeout > 0 {
			t.TLSHandshakeTimeout = supplied.TLSHandshakeTimeout
		}
		if supplied.TLSClientConfig != nil {
			t.TLSClientConfig = supplied.TLSClientConfig.Clone()
			t.TLSClientConfig.NextProtos = []string{"http/1.1"}
		}
	}
	if cfg.DialContext != nil {
		t.DialContext = cfg.DialContext
	}
	// A pooled transport may silently replay a keyed write after a disconnect.
	t.DisableKeepAlives = true
	t.Protocols = new(http.Protocols)
	t.Protocols.SetHTTP1(true)
	api := endpoint{
		base:      base,
		token:     cfg.Token,
		transport: t,
		streams:   t,
		timeout:   client.Timeout,
	}
	if _, ok := client.Transport.(*http.Transport); client.Transport != nil && !ok {
		api.transport = client.Transport
	}
	return api
}

type request struct {
	method string
	path   string
	query  url.Values
	body   any
}

func listQuery[S ~string](states []S, limit int, cursor string) url.Values {
	q := url.Values{}
	for _, s := range states {
		q.Add("state", string(s))
	}
	if limit != 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	return q
}

func validHeader(value string) bool {
	return strings.TrimSpace(value) == value && !strings.ContainsFunc(value, func(r rune) bool {
		return r < 32 || r == 127
	})
}

func (api endpoint) prepare(ctx context.Context, r request, opts []CallOption) (*http.Request, error) {
	for segment := range strings.SplitSeq(strings.TrimPrefix(r.path, "/"), "/") {
		if segment == "" || segment == "." || segment == ".." {
			return nil, errors.New("invalid resource path")
		}
	}
	var options CallOptions
	for _, opt := range opts {
		opt(&options)
	}
	if len(options.IdempotencyKey) > 256 || !validHeader(options.IdempotencyKey) || !validHeader(options.RequestID) {
		return nil, errors.New("invalid request headers")
	}
	var body io.Reader
	if r.body != nil {
		data, err := json.Marshal(r.body)
		if err != nil {
			return nil, errors.New("invalid request body")
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, api.base+r.path, body)
	if err != nil {
		return nil, errors.New("invalid request")
	}
	req.URL.RawQuery = r.query.Encode()
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if api.token != "" && r.path != "/healthz" {
		req.Header.Set("Authorization", "Bearer "+api.token)
	}
	if options.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", options.IdempotencyKey)
	}
	if options.RequestID != "" {
		req.Header.Set("X-Request-Id", options.RequestID)
	}
	return req, nil
}

func control[T any](ctx context.Context, api endpoint, r request, opts ...CallOption) (T, error) {
	var result T
	err := api.control(ctx, r, &result, opts...)
	if err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}

func (api endpoint) control(ctx context.Context, r request, out any, opts ...CallOption) error {
	req, err := api.prepare(ctx, r, opts)
	if err != nil {
		return err
	}
	return api.run(req, func(attempt *http.Request) error {
		// RoundTrip never follows redirects, even with a permissive caller policy.
		resp, err := api.transport.RoundTrip(attempt)
		if err != nil {
			return transportError(attempt.Context())
		}
		defer func() {
			_ = resp.Body.Close()
		}()
		if resp.StatusCode/100 != 2 {
			return responseError(resp)
		}
		if out == nil {
			return nil
		}
		if err := decodeJSON(resp.Body, out); err != nil {
			return transportError(attempt.Context())
		}
		return nil
	})
}

func (api endpoint) run(req *http.Request, send func(*http.Request) error) error {
	ctx := req.Context()
	if api.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, api.timeout)
		defer cancel()
	}
	// Opening a stream can wake a sandbox or renew a lease despite using GET.
	readOnly := req.Method == http.MethodGet && req.Header.Get("Upgrade") == ""
	keyed := req.Header.Get("Idempotency-Key") != ""
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		current := req.Clone(ctx)
		if attempt > 0 && req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return err
			}
			current.Body = body
		}
		err := send(current)
		if attempt >= 2 || (!readOnly && !keyed) || !IsRetryable(err) {
			return err
		}
		e, _ := AsAPIError(err)
		delay := max(100<<attempt, min(e.RetryAfterMs, 2000))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(delay) * time.Millisecond):
		}
	}
}

func transportError(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return errors.New("silo HTTP exchange failed")
}

func decodeJSON(body io.Reader, out any) error {
	const maxResponse = 32 << 20
	data, err := io.ReadAll(io.LimitReader(body, maxResponse+1))
	if err != nil || len(data) > maxResponse {
		return errors.New("failed to read bounded response")
	}
	if !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
		return errors.New("invalid JSON response")
	}
	return json.Unmarshal(data, out)
}

func responseError(resp *http.Response) error {
	var e types.APIError
	if resp.StatusCode < 400 || decodeJSON(resp.Body, &e) != nil || !e.Code.Valid() || e.Recovery != e.Code.Recovery() {
		return errors.New("invalid Silo HTTP response")
	}
	public := (&types.DomainError{
		Code:         e.Code,
		TargetID:     e.TargetID,
		RetryAfterMs: e.RetryAfterMs,
	}).Public(e.RequestID)
	return &public
}
