package api

import (
	"context"
	"net"
	"net/http"
)

// PeerCredentials holds kernel-verified SO_PEERCRED identity extracted from a
// local Unix domain socket client connection.
type PeerCredentials struct {
	UID uint32
	GID uint32
	PID int32
}

// AdminHandler serves Silo's local-only Unix domain socket administration
// routes authenticated via SO_PEERCRED UID checks (never mounted on TCP):
//   - GET    /v1/admin/status          (200 types.NodeStatus)
//   - POST   /v1/admin/drain           (200 types.NodeStatus)
//   - POST   /v1/admin/images          (201 types.Image)
//   - GET    /v1/admin/images          (200 types.ListImagesResponse)
//   - GET    /v1/admin/images/{digest} (200 types.Image)
//   - DELETE /v1/admin/images/{digest} (200 {"deleted":true})
type AdminHandler struct{}

var _ http.Handler = (*AdminHandler)(nil)

// NewAdminHandler validates cfg and wires Silo's SO_PEERCRED admin routes.
func NewAdminHandler(cfg AdminConfig) (*AdminHandler, error) {
	panic("unimplemented")
}

// ServeHTTP verifies kernel peer credentials from the connection context and
// dispatches local node administration requests.
func (h *AdminHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	panic("unimplemented")
}

// AdminConnContext extracts SO_PEERCRED credentials from a Unix domain socket
// connection and attaches them to ctx for http.Server.ConnContext.
func AdminConnContext(ctx context.Context, c net.Conn) context.Context {
	panic("unimplemented")
}

// PeerCredentialsFromContext retrieves kernel-verified PeerCredentials stored
// by AdminConnContext.
func PeerCredentialsFromContext(ctx context.Context) (PeerCredentials, bool) {
	panic("unimplemented")
}

// NewAdminServer constructs an http.Server configured with AdminConnContext so
// every request served by handler carries kernel-verified PeerCredentials.
func NewAdminServer(handler http.Handler) *http.Server {
	panic("unimplemented")
}
