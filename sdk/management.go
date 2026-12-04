package sdk

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/woxQAQ/haven/loom/unixsocket"
	"github.com/woxQAQ/haven/types"
)

// ManagementClient speaks only the local protocol. Socket possession and kernel
// peer credentials establish administrator authority at the daemon.
type ManagementClient struct {
	client *Client
}

func NewManagement(socket string) *ManagementClient {
	client := New("http://haven.local", "")
	client.HTTP.Transport = &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return unixsocket.Dial(dialCtx, socket)
		},
	}
	return &ManagementClient{
		client: client,
	}
}

func (m *ManagementClient) Status(ctx context.Context) (types.NodeStatus, error) {
	return call[types.NodeStatus](ctx, m.client, controlRequest{
		Method: "GET",
		Path:   "/v1/status",
	})
}

func (m *ManagementClient) Manage(ctx context.Context, request types.ManagementRequest) (types.ManagementResponse, error) {
	return call[types.ManagementResponse](ctx, m.client, controlRequest{
		Method: "POST",
		Path:   "/v1/manage",
		Body:   request,
	})
}

func (m *ManagementClient) Operation(ctx context.Context, id string) (types.ManagementOperation, error) {
	return call[types.ManagementOperation](ctx, m.client, controlRequest{
		Method: "GET",
		Path:   "/v1/operations/" + url.PathEscape(id),
	})
}
