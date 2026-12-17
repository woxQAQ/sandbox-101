// Package sdk provides the Go client for Silo control operations, local UDS
// node administration, offline capability/egress helpers, and direct workload
// streams.
package sdk

import (
	"context"
	"net"
	"net/http"

	"github.com/woxQAQ/silo/types"
)

// ClientConfig configures a remote TCP business API client authenticated with
// an offline Ed25519 Capability token.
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
	panic("unimplemented")
}

// WithRequestID attaches an X-Request-Id header for end-to-end correlation.
func WithRequestID(id string) CallOption {
	panic("unimplemented")
}

// Client invokes Silo's remote TCP business routes and opens multiplexed
// OpenSession and raw TCP OpenPort workload streams.
type Client struct{}

// NewClient validates cfg and constructs a Client targeting cfg.BaseURL.
func NewClient(cfg ClientConfig) (*Client, error) {
	panic("unimplemented")
}

// Healthz checks minimal server liveness via GET /healthz.
func (c *Client) Healthz(ctx context.Context) error {
	panic("unimplemented")
}

// CreateSandbox calls POST /v1/sandboxes.
func (c *Client) CreateSandbox(ctx context.Context, req types.CreateSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	panic("unimplemented")
}

// ForkSandbox calls POST /v1/sandboxes/fork.
func (c *Client) ForkSandbox(ctx context.Context, req types.ForkSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	panic("unimplemented")
}

// GetSandbox calls GET /v1/sandboxes/{id}.
func (c *Client) GetSandbox(ctx context.Context, sandboxID string, opts ...CallOption) (types.Sandbox, error) {
	panic("unimplemented")
}

// ListSandboxes calls GET /v1/sandboxes.
func (c *Client) ListSandboxes(ctx context.Context, req types.ListSandboxesRequest, opts ...CallOption) (types.ListSandboxesResponse, error) {
	panic("unimplemented")
}

// RenewSandbox calls POST /v1/sandboxes/{id}/renew.
func (c *Client) RenewSandbox(ctx context.Context, req types.RenewSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	panic("unimplemented")
}

// SetEgress calls POST /v1/sandboxes/{id}/egress.
func (c *Client) SetEgress(ctx context.Context, req types.SetEgressRequest, opts ...CallOption) (types.Sandbox, error) {
	panic("unimplemented")
}

// CaptureSnapshot calls POST /v1/sandboxes/{id}/capture.
func (c *Client) CaptureSnapshot(ctx context.Context, req types.CaptureSnapshotRequest, opts ...CallOption) (types.Snapshot, error) {
	panic("unimplemented")
}

// PauseSandbox calls POST /v1/sandboxes/{id}/pause.
func (c *Client) PauseSandbox(ctx context.Context, req types.PauseSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	panic("unimplemented")
}

// ResumeSandbox calls POST /v1/sandboxes/{id}/resume.
func (c *Client) ResumeSandbox(ctx context.Context, req types.ResumeSandboxRequest, opts ...CallOption) (types.Sandbox, error) {
	panic("unimplemented")
}

// DestroySandbox calls DELETE /v1/sandboxes/{id}.
func (c *Client) DestroySandbox(ctx context.Context, req types.DestroySandboxRequest, opts ...CallOption) error {
	panic("unimplemented")
}

// GetSnapshot calls GET /v1/snapshots/{id}.
func (c *Client) GetSnapshot(ctx context.Context, snapshotID string, opts ...CallOption) (types.Snapshot, error) {
	panic("unimplemented")
}

// ListSnapshots calls GET /v1/snapshots.
func (c *Client) ListSnapshots(ctx context.Context, req types.ListSnapshotsRequest, opts ...CallOption) (types.ListSnapshotsResponse, error) {
	panic("unimplemented")
}

// DeleteSnapshot calls DELETE /v1/snapshots/{id}.
func (c *Client) DeleteSnapshot(ctx context.Context, req types.DeleteSnapshotRequest, opts ...CallOption) error {
	panic("unimplemented")
}

// OpenSession upgrades GET /v1/sandboxes/{id}/session to a multiplexed
// protocol.Frame workload session.
func (c *Client) OpenSession(ctx context.Context, sandboxID string, opts ...CallOption) (*Session, error) {
	panic("unimplemented")
}

// OpenPort upgrades GET /v1/sandboxes/{id}/ports/{port} to a raw bidirectional
// TCP stream supporting CloseWrite half-close. When the server responds 101
// with X-Silo-Port-Status: refused, OpenPort returns ErrWorkloadPortRefused.
func (c *Client) OpenPort(ctx context.Context, sandboxID string, port uint16, opts ...CallOption) (net.Conn, error) {
	panic("unimplemented")
}
