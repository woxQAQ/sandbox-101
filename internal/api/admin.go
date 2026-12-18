package api

import (
	"context"
	"net"
	"net/http"
	"os"
	"slices"
	"syscall"
	"time"

	"github.com/woxQAQ/silo/types"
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
type AdminHandler struct {
	cfg AdminConfig
	mux *http.ServeMux
}

var _ http.Handler = (*AdminHandler)(nil)

// NewAdminHandler validates cfg and wires Silo's SO_PEERCRED admin routes.
func NewAdminHandler(cfg AdminConfig) (*AdminHandler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.AllowedUIDs = slices.Clone(cfg.AllowedUIDs)
	h := &AdminHandler{
		cfg: cfg,
		mux: http.NewServeMux(),
	}
	h.mux.HandleFunc("GET /v1/admin/status", route(200, h.cfg.OnInternalError, h.status))
	h.mux.HandleFunc("POST /v1/admin/drain", route(200, h.cfg.OnInternalError, h.drain))
	h.mux.HandleFunc("POST /v1/admin/images", route(201, h.cfg.OnInternalError, h.importImage))
	h.mux.HandleFunc("GET /v1/admin/images", route(200, h.cfg.OnInternalError, h.listImages))
	h.mux.HandleFunc("GET /v1/admin/images/{digest}", route(200, h.cfg.OnInternalError, h.getImage))
	h.mux.HandleFunc("DELETE /v1/admin/images/{digest}", route(200, h.cfg.OnInternalError, h.deleteImage))
	return h, nil
}

// ServeHTTP verifies kernel peer credentials from the connection context and
// dispatches local node administration requests.
func (h *AdminHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	peer, ok := PeerCredentialsFromContext(r.Context())
	if !ok || peer.UID != 0 && peer.UID != uint32(os.Geteuid()) && !slices.Contains(h.cfg.AllowedUIDs, peer.UID) {
		WriteError(w, requestID(r, h.cfg.RequestIDGenerator), forbidden)
		return
	}
	dispatch(h.mux, h.cfg.RequestIDGenerator, w, r)
}

func (h *AdminHandler) status(_ http.ResponseWriter, r *request) (any, error) {
	if err := r.parse(); err != nil {
		return nil, err
	}
	return h.cfg.Engine.GetNodeStatus(r.Context())
}

func (h *AdminHandler) drain(_ http.ResponseWriter, r *request) (any, error) {
	var req types.SetDrainingRequest
	if r.decode(&req, "") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.SetDraining(r.Context(), req)
}

func (h *AdminHandler) importImage(_ http.ResponseWriter, r *request) (any, error) {
	var req types.ImportImageRequest
	if r.decode(&req, "") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.ImportImage(r.Context(), req)
}

func (h *AdminHandler) getImage(_ http.ResponseWriter, r *request) (any, error) {
	if err := r.parse(); err != nil {
		return nil, err
	}
	return h.cfg.Engine.GetImage(r.Context(), r.PathValue("digest"))
}

func (h *AdminHandler) deleteImage(_ http.ResponseWriter, r *request) (any, error) {
	req := types.DeleteImageRequest{
		Digest: r.PathValue("digest"),
	}
	if r.decode(&req, "digest") != nil {
		return nil, invalid
	}
	return map[string]bool{
		"deleted": true,
	}, h.cfg.Engine.DeleteImage(r.Context(), req)
}

type peerKey struct{}

func unixPeer(c net.Conn) *PeerCredentials {
	conn, ok := c.(*net.UnixConn)
	if !ok {
		return nil
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil
	}
	var cred *syscall.Ucred
	var sockErr error
	err = raw.Control(func(fd uintptr) {
		cred, sockErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	})
	if err != nil || sockErr != nil || cred == nil || cred.Pid <= 0 {
		return nil
	}
	return &PeerCredentials{
		UID: cred.Uid,
		GID: cred.Gid,
		PID: cred.Pid,
	}
}

// AdminConnContext extracts SO_PEERCRED credentials from a Unix domain socket
// connection and attaches them to ctx for http.Server.ConnContext.
func AdminConnContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, peerKey{}, unixPeer(c))
}

// PeerCredentialsFromContext retrieves kernel-verified PeerCredentials stored
// by AdminConnContext.
func PeerCredentialsFromContext(ctx context.Context) (PeerCredentials, bool) {
	peer, _ := ctx.Value(peerKey{}).(*PeerCredentials)
	if peer == nil {
		return PeerCredentials{}, false
	}
	return *peer, true
}

// NewAdminServer constructs an http.Server configured with AdminConnContext so
// every request served by handler carries kernel-verified PeerCredentials.
func NewAdminServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ConnContext:       AdminConnContext,
		ReadHeaderTimeout: 5 * time.Second,
	}
}
