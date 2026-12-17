package api

import "net/http"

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
type BusinessHandler struct{}

var _ http.Handler = (*BusinessHandler)(nil)

// NewBusinessHandler validates cfg and wires Silo's business routes and
// offline Capability authorization middleware.
func NewBusinessHandler(cfg BusinessConfig) (*BusinessHandler, error) {
	panic("unimplemented")
}

// ServeHTTP dispatches business HTTP requests and workload stream upgrades.
func (h *BusinessHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	panic("unimplemented")
}
