// Package sdk provides the Go client for Silo control operations, local UDS
// node administration, offline capability/egress helpers, and direct workload
// streams.
package sdk

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/woxQAQ/silo/types"
)

// ClientConfig configures a remote TCP business API client authenticated with
// an offline Ed25519 Capability token. HTTPClient supplies the timeout and
// transport settings. Custom RoundTrippers handle control requests only.
// Upgrades use direct HTTP/1.1 with the configured dialer and TLS settings.
// The timeout covers retries and the handshake, never the upgraded stream.
type ClientConfig struct {
	BaseURL     string
	Token       string
	HTTPClient  *http.Client
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
}

// CallOptions carries per-request HTTP control headers such as Idempotency-Key
// and X-Request-Id.
type CallOptions struct {
	IdempotencyKey string
	RequestID      string
}

// CallOption mutates CallOptions for a single SDK request.
type CallOption func(*CallOptions)

// WithIdempotencyKey attaches an Idempotency-Key header to a write request.
func WithIdempotencyKey(key string) CallOption {
	return func(o *CallOptions) {
		o.IdempotencyKey = key
	}
}

// WithRequestID attaches an X-Request-Id header for end-to-end correlation.
func WithRequestID(id string) CallOption {
	return func(o *CallOptions) {
		o.RequestID = id
	}
}

// Client invokes Silo's remote TCP business routes and opens multiplexed
// OpenSession and raw TCP OpenPort workload streams.
type Client struct {
	api endpoint
}

const (
	sandboxes = "/v1/sandboxes"
	snapshots = "/v1/snapshots"
)

func sandboxPath(id string) string {
	return sandboxes + "/" + url.PathEscape(id)
}

// NewClient validates cfg and constructs a Client targeting cfg.BaseURL.
func NewClient(cfg ClientConfig) (*Client, error) {
	base, err := url.Parse(cfg.BaseURL)
	if err != nil || base.Hostname() == "" || base.User != nil || strings.ContainsAny(cfg.BaseURL, "?#") {
		return nil, errors.New("invalid Silo base URL")
	}
	if base.Scheme != "http" && base.Scheme != "https" {
		return nil, errors.New("expected HTTP or HTTPS")
	}
	if cfg.Token == "" || strings.ContainsAny(cfg.Token, " \t\r\n") || !validHeader(cfg.Token) {
		return nil, errors.New("invalid capability token")
	}
	return &Client{newEndpoint(strings.TrimRight(base.String(), "/"), cfg)}, nil
}

// Healthz checks minimal server liveness via GET /healthz.
func (c *Client) Healthz(ctx context.Context) error {
	return c.api.control(ctx, request{
		method: http.MethodGet,
		path:   "/healthz",
	}, nil)
}

// CreateSandbox calls POST /v1/sandboxes. When req.Source.Kind is
// SandboxSourceImage, req.Source.ID accepts either a bare single-platform
// sha256 digest or a remote OCI reference resolved locally first (IfNotPresent)
// and pulled on demand when allowed by host registry policy. The returned
// Sandbox.Source.ID is always normalized to the resolved single-platform digest.
func (c *Client) CreateSandbox(ctx context.Context, req types.CreateSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	return control[types.Sandbox](ctx, c.api, request{
		method: http.MethodPost,
		path:   sandboxes,
		body:   req,
	}, opts...)
}

// ForkSandbox calls POST /v1/sandboxes/fork.
func (c *Client) ForkSandbox(ctx context.Context, req types.ForkSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	return control[types.Sandbox](ctx, c.api, request{
		method: http.MethodPost,
		path:   sandboxes + "/fork",
		body:   req,
	}, opts...)
}

// GetSandbox calls GET /v1/sandboxes/{id}.
func (c *Client) GetSandbox(ctx context.Context, sandboxID string, opts ...CallOption) (types.Sandbox, error) {
	return control[types.Sandbox](ctx, c.api, request{
		method: http.MethodGet,
		path:   sandboxPath(sandboxID),
	}, opts...)
}

// ListSandboxes calls GET /v1/sandboxes.
func (c *Client) ListSandboxes(ctx context.Context, req types.ListSandboxesRequest, opts ...CallOption) (types.ListSandboxesResponse, error) {
	q := listQuery(req.States, req.Limit, req.Cursor)
	for _, k := range slices.Sorted(maps.Keys(req.Labels)) {
		if k == "" || strings.Contains(k, "=") {
			return types.ListSandboxesResponse{}, errors.New("invalid label filter")
		}
		q.Add("label", k+"="+req.Labels[k])
	}
	return control[types.ListSandboxesResponse](ctx, c.api, request{
		method: http.MethodGet,
		path:   sandboxes,
		query:  q,
	}, opts...)
}

// RenewSandbox calls POST /v1/sandboxes/{id}/renew.
func (c *Client) RenewSandbox(ctx context.Context, req types.RenewSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	return control[types.Sandbox](ctx, c.api, request{
		method: http.MethodPost,
		path:   sandboxPath(req.SandboxID) + "/renew",
		body:   req,
	}, opts...)
}

// SetEgress calls POST /v1/sandboxes/{id}/egress.
func (c *Client) SetEgress(ctx context.Context, req types.SetEgressRequest, opts ...CallOption) (types.Sandbox, error) {
	return control[types.Sandbox](ctx, c.api, request{
		method: http.MethodPost,
		path:   sandboxPath(req.SandboxID) + "/egress",
		body:   req,
	}, opts...)
}

// CaptureSnapshot calls POST /v1/sandboxes/{id}/capture.
func (c *Client) CaptureSnapshot(ctx context.Context, req types.CaptureSnapshotRequest, opts ...CallOption) (types.Snapshot, error) {
	return control[types.Snapshot](ctx, c.api, request{
		method: http.MethodPost,
		path:   sandboxPath(req.SandboxID) + "/capture",
		body:   req,
	}, opts...)
}

// PauseSandbox calls POST /v1/sandboxes/{id}/pause.
func (c *Client) PauseSandbox(ctx context.Context, req types.PauseSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	return control[types.Sandbox](ctx, c.api, request{
		method: http.MethodPost,
		path:   sandboxPath(req.SandboxID) + "/pause",
		body:   req,
	}, opts...)
}

// ResumeSandbox calls POST /v1/sandboxes/{id}/resume.
func (c *Client) ResumeSandbox(ctx context.Context, req types.ResumeSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	return control[types.Sandbox](ctx, c.api, request{
		method: http.MethodPost,
		path:   sandboxPath(req.SandboxID) + "/resume",
		body:   req,
	}, opts...)
}

// DestroySandbox calls DELETE /v1/sandboxes/{id}.
func (c *Client) DestroySandbox(ctx context.Context, req types.DestroySandboxRequest, opts ...CallOption) error {
	q := url.Values{}
	if req.ExpectedRevision != 0 {
		q.Set("expected_revision", strconv.FormatUint(req.ExpectedRevision, 10))
	}
	return c.api.control(ctx, request{
		method: http.MethodDelete,
		path:   sandboxPath(req.SandboxID),
		query:  q,
	}, nil, opts...)
}

// GetSnapshot calls GET /v1/snapshots/{id}.
func (c *Client) GetSnapshot(ctx context.Context, snapshotID string, opts ...CallOption) (types.Snapshot, error) {
	return control[types.Snapshot](ctx, c.api, request{
		method: http.MethodGet,
		path:   snapshots + "/" + url.PathEscape(snapshotID),
	}, opts...)
}

// ListSnapshots calls GET /v1/snapshots.
func (c *Client) ListSnapshots(ctx context.Context, req types.ListSnapshotsRequest, opts ...CallOption) (types.ListSnapshotsResponse, error) {
	q := listQuery(req.States, req.Limit, req.Cursor)
	if req.SourceSandboxID != "" {
		q.Set("source_sandbox_id", req.SourceSandboxID)
	}
	return control[types.ListSnapshotsResponse](ctx, c.api, request{
		method: http.MethodGet,
		path:   snapshots,
		query:  q,
	}, opts...)
}

// DeleteSnapshot calls DELETE /v1/snapshots/{id}.
func (c *Client) DeleteSnapshot(ctx context.Context, req types.DeleteSnapshotRequest, opts ...CallOption) error {
	return c.api.control(ctx, request{
		method: http.MethodDelete,
		path:   snapshots + "/" + url.PathEscape(req.SnapshotID),
	}, nil, opts...)
}

// OpenSession upgrades GET /v1/sandboxes/{id}/session to a multiplexed
// protocol.Frame workload session.
func (c *Client) OpenSession(ctx context.Context, sandboxID string, opts ...CallOption) (*Session, error) {
	conn, err := c.api.upgrade(ctx, sandboxPath(sandboxID)+"/session", "X-Silo-Stream-Status", opts...)
	if err != nil {
		return nil, err
	}
	return newSession(conn), nil
}

// OpenPort upgrades GET /v1/sandboxes/{id}/ports/{port} to a raw bidirectional
// TCP stream supporting CloseWrite half-close. When the server responds 101
// with X-Silo-Port-Status: refused, OpenPort returns ErrWorkloadPortRefused.
func (c *Client) OpenPort(ctx context.Context, sandboxID string, port uint16, opts ...CallOption) (net.Conn, error) {
	if port == 0 {
		return nil, errors.New("invalid workload port")
	}
	path := sandboxPath(sandboxID) + "/ports/" + strconv.Itoa(int(port))
	return c.api.upgrade(ctx, path, "X-Silo-Port-Status", opts...)
}
