package sdk

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/woxQAQ/silo/types"
)

// AdminConfig configures a local Unix domain socket administration client
// authenticated via kernel SO_PEERCRED. Only HTTPClient.Timeout is used.
// SocketPath must be absolute.
type AdminConfig struct {
	SocketPath string
	HTTPClient *http.Client
}

// AdminClient invokes Silo's local-only node administration routes over a Unix
// domain socket.
type AdminClient struct {
	api endpoint
}

const images = "/v1/admin/images"

// NewAdminClient validates cfg and constructs an AdminClient targeting
// cfg.SocketPath.
func NewAdminClient(cfg AdminConfig) (*AdminClient, error) {
	if !filepath.IsAbs(cfg.SocketPath) || strings.ContainsRune(cfg.SocketPath, 0) {
		return nil, errors.New("expected absolute admin socket path")
	}
	// A caller-supplied proxy or RoundTripper must never route admin traffic off-node.
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", cfg.SocketPath)
		},
		DisableKeepAlives: true,
	}
	api := endpoint{
		base:      "http://localhost",
		transport: transport,
	}
	if cfg.HTTPClient != nil {
		api.timeout = cfg.HTTPClient.Timeout
	}
	return &AdminClient{api}, nil
}

// GetNodeStatus calls GET /v1/admin/status.
func (c *AdminClient) GetNodeStatus(ctx context.Context) (types.NodeStatus, error) {
	return control[types.NodeStatus](ctx, c.api, request{
		method: http.MethodGet,
		path:   "/v1/admin/status",
	})
}

// SetDraining calls POST /v1/admin/drain.
func (c *AdminClient) SetDraining(ctx context.Context, req types.SetDrainingRequest) (types.NodeStatus, error) {
	return control[types.NodeStatus](ctx, c.api, request{
		method: http.MethodPost,
		path:   "/v1/admin/drain",
		body:   req,
	})
}

// ImportImage calls POST /v1/admin/images. Reference may be an absolute host
// OCI layout directory, a local .tar/.tar.gz/.tar.zst archive, or a remote OCI
// reference (explicitly refreshing the local reference index to the latest
// host-matching single-platform digest).
func (c *AdminClient) ImportImage(ctx context.Context, req types.ImportImageRequest) (types.Image, error) {
	return control[types.Image](ctx, c.api, request{
		method: http.MethodPost,
		path:   images,
		body:   req,
	})
}

// GetImage calls GET /v1/admin/images/{digest}.
func (c *AdminClient) GetImage(ctx context.Context, digest string) (types.Image, error) {
	return control[types.Image](ctx, c.api, request{
		method: http.MethodGet,
		path:   images + "/" + url.PathEscape(digest),
	})
}

// ListImages calls GET /v1/admin/images.
func (c *AdminClient) ListImages(ctx context.Context, req types.ListImagesRequest) (types.ListImagesResponse, error) {
	q := listQuery(req.States, req.Limit, req.Cursor)
	return control[types.ListImagesResponse](ctx, c.api, request{
		method: http.MethodGet,
		path:   images,
		query:  q,
	})
}

// DeleteImage calls DELETE /v1/admin/images/{digest}.
func (c *AdminClient) DeleteImage(ctx context.Context, req types.DeleteImageRequest) error {
	return c.api.control(ctx, request{
		method: http.MethodDelete,
		path:   images + "/" + url.PathEscape(req.Digest),
	}, nil)
}
