package sdk

import (
	"context"
	"net/http"

	"github.com/woxQAQ/silo/types"
)

// AdminConfig configures a local Unix domain socket administration client
// authenticated via kernel SO_PEERCRED.
type AdminConfig struct {
	SocketPath string
	HTTPClient *http.Client
}

// AdminClient invokes Silo's local-only node administration routes over a Unix
// domain socket.
type AdminClient struct{}

// NewAdminClient validates cfg and constructs an AdminClient targeting
// cfg.SocketPath.
func NewAdminClient(cfg AdminConfig) (*AdminClient, error) {
	panic("unimplemented")
}

// GetNodeStatus calls GET /v1/admin/status.
func (c *AdminClient) GetNodeStatus(ctx context.Context) (types.NodeStatus, error) {
	panic("unimplemented")
}

// SetDraining calls POST /v1/admin/drain.
func (c *AdminClient) SetDraining(ctx context.Context, req types.SetDrainingRequest) (types.NodeStatus, error) {
	panic("unimplemented")
}

// ImportImage calls POST /v1/admin/images.
func (c *AdminClient) ImportImage(ctx context.Context, req types.ImportImageRequest) (types.Image, error) {
	panic("unimplemented")
}

// GetImage calls GET /v1/admin/images/{digest}.
func (c *AdminClient) GetImage(ctx context.Context, digest string) (types.Image, error) {
	panic("unimplemented")
}

// ListImages calls GET /v1/admin/images.
func (c *AdminClient) ListImages(ctx context.Context, req types.ListImagesRequest) (types.ListImagesResponse, error) {
	panic("unimplemented")
}

// DeleteImage calls DELETE /v1/admin/images/{digest}.
func (c *AdminClient) DeleteImage(ctx context.Context, req types.DeleteImageRequest) error {
	panic("unimplemented")
}
