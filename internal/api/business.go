package api

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// BusinessHandler serves Silo's remote TCP business routes over Go's standard
// library http.ServeMux and http.Hijacker:
//   - GET    /healthz (unauthenticated minimal liveness probe)
//   - POST   /v1/sandboxes                     (ActionSandboxCreate -> 201)
//   - POST   /v1/sandboxes/fork                (ActionSandboxFork -> 201)
//   - GET    /v1/sandboxes                     (ActionSandboxRead -> 200)
//   - GET    /v1/sandboxes/{id}                (ActionSandboxRead -> 200)
//   - POST   /v1/sandboxes/{id}/renew          (ActionSandboxRenew -> 200)
//   - POST   /v1/sandboxes/{id}/egress         (ActionSandboxSetEgress -> 200)
//   - POST   /v1/sandboxes/{id}/capture        (ActionSandboxCapture -> 201)
//   - POST   /v1/sandboxes/{id}/pause          (ActionSandboxPause -> 200)
//   - POST   /v1/sandboxes/{id}/resume         (ActionSandboxResume -> 200)
//   - DELETE /v1/sandboxes/{id}                (ActionSandboxDestroy -> 200)
//   - GET    /v1/snapshots                     (ActionSnapshotRead -> 200)
//   - GET    /v1/snapshots/{id}                (ActionSnapshotRead -> 200)
//   - DELETE /v1/snapshots/{id}                (ActionSnapshotDelete -> 200)
//   - GET    /v1/sandboxes/{id}/session        (ActionSessionOpen -> 101 Upgrade: silo-v1)
//   - GET    /v1/sandboxes/{id}/ports/{port}   (ActionPortOpen -> 101 Upgrade: silo-v1)
type BusinessHandler struct {
	cfg BusinessConfig
	mux *http.ServeMux
}

var _ http.Handler = (*BusinessHandler)(nil)

// NewBusinessHandler validates cfg and wires Silo's business routes and
// offline Capability authorization middleware.
func NewBusinessHandler(cfg BusinessConfig) (*BusinessHandler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.DialVsock == nil {
		cfg.DialVsock = protocol.DialVsockPort
	}
	h := &BusinessHandler{
		cfg: cfg,
		mux: http.NewServeMux(),
	}
	h.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{
			"status": "ok",
		})
	})
	h.handle("POST /v1/sandboxes", types.ActionSandboxCreate, 201, h.createSandbox)
	h.handle("POST /v1/sandboxes/fork", types.ActionSandboxFork, 201, h.forkSandbox)
	h.handle("GET /v1/sandboxes", types.ActionSandboxRead, 200, h.listSandboxes)
	h.handle("GET /v1/sandboxes/{id}", types.ActionSandboxRead, 200, h.getSandbox)
	h.handle("POST /v1/sandboxes/{id}/renew", types.ActionSandboxRenew, 200, h.renewSandbox)
	h.handle("POST /v1/sandboxes/{id}/egress", types.ActionSandboxSetEgress, 200, h.setEgress)
	h.handle("POST /v1/sandboxes/{id}/capture", types.ActionSandboxCapture, 201, h.captureSnapshot)
	h.handle("POST /v1/sandboxes/{id}/pause", types.ActionSandboxPause, 200, h.pauseSandbox)
	h.handle("POST /v1/sandboxes/{id}/resume", types.ActionSandboxResume, 200, h.resumeSandbox)
	h.handle("DELETE /v1/sandboxes/{id}", types.ActionSandboxDestroy, 200, h.destroySandbox)
	h.handle("GET /v1/snapshots", types.ActionSnapshotRead, 200, h.listSnapshots)
	h.handle("GET /v1/snapshots/{id}", types.ActionSnapshotRead, 200, h.getSnapshot)
	h.handle("DELETE /v1/snapshots/{id}", types.ActionSnapshotDelete, 200, h.deleteSnapshot)
	h.handle("GET /v1/sandboxes/{id}/session", types.ActionSessionOpen, 101, h.stream)
	h.handle("GET /v1/sandboxes/{id}/ports/{port}", types.ActionPortOpen, 101, h.stream)
	return h, nil
}

// ServeHTTP dispatches business HTTP requests and workload stream upgrades.
func (h *BusinessHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	dispatch(h.mux, h.cfg.RequestIDGenerator, w, r)
}

func (h *BusinessHandler) handle(pattern string, action types.Action, status int, fn endpoint) {
	h.mux.HandleFunc(pattern, route(status, h.cfg.OnInternalError, func(w http.ResponseWriter, r *request) (any, error) {
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") || len(r.Header.Values("Authorization")) != 1 {
			return nil, unauthenticated
		}
		cap, err := types.VerifyCapability(token, h.cfg.Keys, h.cfg.Clock())
		if err != nil {
			return nil, unauthenticated
		}
		r.cap = cap
		if action == types.ActionPortOpen {
			p, err := strconv.ParseUint(r.PathValue("port"), 10, 16)
			if err != nil || p == 0 {
				return nil, invalid
			}
			r.port = uint16(p)
		}
		// Fork authorizes the decoded parent instead of a path parameter.
		if action != types.ActionSandboxFork && !cap.Permits(action, r.PathValue("id"), r.port) {
			return nil, forbidden
		}
		return fn(w, r)
	}))
}

func (h *BusinessHandler) createSandbox(_ http.ResponseWriter, r *request) (any, error) {
	req := types.CreateSandboxRequest{}
	if r.decode(&req, "") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.CreateSandbox(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) forkSandbox(_ http.ResponseWriter, r *request) (any, error) {
	req := types.ForkSandboxRequest{}
	if r.decode(&req, "") != nil {
		return nil, invalid
	}
	if !r.cap.Permits(types.ActionSandboxFork, req.ParentSandboxID, 0) {
		return nil, forbidden
	}
	return h.cfg.Engine.ForkSandbox(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) getSandbox(_ http.ResponseWriter, r *request) (any, error) {
	if r.parse() != nil {
		return nil, invalid
	}
	return h.cfg.Engine.GetSandbox(r.Context(), r.cap.Namespace, r.PathValue("id"))
}

func (h *BusinessHandler) renewSandbox(_ http.ResponseWriter, r *request) (any, error) {
	req := types.RenewSandboxRequest{
		SandboxID: r.PathValue("id"),
	}
	if r.decode(&req, "sandbox_id") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.RenewSandbox(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) setEgress(_ http.ResponseWriter, r *request) (any, error) {
	req := types.SetEgressRequest{
		SandboxID: r.PathValue("id"),
	}
	if r.decode(&req, "sandbox_id") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.SetEgress(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) captureSnapshot(_ http.ResponseWriter, r *request) (any, error) {
	req := types.CaptureSnapshotRequest{
		SandboxID: r.PathValue("id"),
	}
	if r.decode(&req, "sandbox_id") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.CaptureSnapshot(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) pauseSandbox(_ http.ResponseWriter, r *request) (any, error) {
	req := types.PauseSandboxRequest{
		SandboxID: r.PathValue("id"),
	}
	if r.decode(&req, "sandbox_id") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.PauseSandbox(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) resumeSandbox(_ http.ResponseWriter, r *request) (any, error) {
	req := types.ResumeSandboxRequest{
		SandboxID: r.PathValue("id"),
	}
	if r.decode(&req, "sandbox_id") != nil {
		return nil, invalid
	}
	return h.cfg.Engine.ResumeSandbox(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) destroySandbox(_ http.ResponseWriter, r *request) (any, error) {
	req := types.DestroySandboxRequest{
		SandboxID: r.PathValue("id"),
	}
	if r.decode(&req, "sandbox_id", "expected_revision") != nil {
		return nil, invalid
	}
	return map[string]bool{
		"destroyed": true,
	}, h.cfg.Engine.DestroySandbox(r.Context(), r.cap.Namespace, r.key, req)
}

func (h *BusinessHandler) getSnapshot(_ http.ResponseWriter, r *request) (any, error) {
	if r.parse() != nil {
		return nil, invalid
	}
	return h.cfg.Engine.GetSnapshot(r.Context(), r.cap.Namespace, r.PathValue("id"))
}

func (h *BusinessHandler) deleteSnapshot(_ http.ResponseWriter, r *request) (any, error) {
	req := types.DeleteSnapshotRequest{
		SnapshotID: r.PathValue("id"),
	}
	if r.decode(&req, "snapshot_id") != nil {
		return nil, invalid
	}
	return map[string]bool{
		"deleted": true,
	}, h.cfg.Engine.DeleteSnapshot(r.Context(), r.cap.Namespace, r.key, req)
}
