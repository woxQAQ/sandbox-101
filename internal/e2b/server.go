package e2b

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/types"
)

// Authenticator authenticates tenant/root bearer or API key tokens.
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (auth.Principal, error)
}

// CatalogService provides read-only scoped views of sandboxes.
type CatalogService interface {
	List(ctx context.Context, principal auth.Principal) ([]types.Sandbox, error)
	Get(ctx context.Context, principal auth.Principal, id string) (types.Sandbox, error)
}

// SandboxService executes sandbox lifecycle mutations.
type SandboxService interface {
	Claim(ctx context.Context, principal auth.Principal, key string, req types.ClaimSandboxRequest) (types.SandboxDelivery, error)
	Pause(ctx context.Context, principal auth.Principal, key, sandboxID string, expectedDeadline timeOrZero) (types.Sandbox, error)
	Resume(ctx context.Context, principal auth.Principal, key, sandboxID string) (types.Sandbox, error)
	Release(ctx context.Context, principal auth.Principal, key, sandboxID string, expectedDeadline timeOrZero) (types.Sandbox, error)
	SetLeaseTimeout(ctx context.Context, principal auth.Principal, sandboxID string, ttlSeconds int64) (types.Sandbox, error)
}

// DataplaneService provides sandbox dataplane admission, vsock connect, port
// forwarding, and domain-separated capability signing.
type DataplaneService interface {
	CapabilitySigner
	AdmitData(ctx context.Context, principal auth.Principal, id string) (types.Sandbox, error)
	Connect(ctx context.Context, principal auth.Principal, id string) (net.Conn, error)
	ForwardPort(ctx context.Context, principal auth.Principal, sandboxID string, port int) (dataplane.PreviewTarget, error)
}

// Services bundles the narrow Silo dependencies consumed by the E2B adapter.
type Services struct {
	Authentication Authenticator
	Catalog        CatalogService
	Sandbox        SandboxService
	Dataplane      DataplaneService
}

// Handler serves E2B Control REST, envd ConnectRPC/REST, and user-port traffic.
type Handler struct {
	services       Services
	config         Config
	processes      *processRegistry
	proxyTransport *http.Transport
}

// New constructs an E2B protocol adapter handler.
func New(services Services, cfg Config) *Handler {
	return &Handler{
		services:       services,
		config:         cfg,
		processes:      newProcessRegistry(cfg.maxProcessesPerSandbox()),
		proxyTransport: newPortProxyTransport(),
	}
}

// Close releases in-memory process handles and idle reverse-proxy connections.
func (h *Handler) Close() {
	h.processes.CloseAll()
	if h.proxyTransport != nil {
		h.proxyTransport.CloseIdleConnections()
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if sandboxID, port, ok := h.resolveDataPlaneTarget(r); ok {
		if port == DefaultEnvdPort {
			h.serveEnvd(w, r, sandboxID)
			return
		}
		h.serveUserPort(w, r, sandboxID, port)
		return
	}
	h.serveControl(w, r)
}

func (h *Handler) resolveDataPlaneTarget(r *http.Request) (string, int, bool) {
	if sandboxID := strings.TrimSpace(r.Header.Get("E2b-Sandbox-Id")); sandboxID != "" {
		port := DefaultEnvdPort
		if rawPort := strings.TrimSpace(r.Header.Get("E2b-Sandbox-Port")); rawPort != "" {
			parsed, err := strconv.Atoi(rawPort)
			if err != nil || parsed < 1 || parsed > 65535 {
				return sandboxID, -1, true
			}
			port = parsed
		}
		return sandboxID, port, true
	}
	domain := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(h.config.Domain), "."))
	if domain == "" {
		return "", 0, false
	}
	host := strings.ToLower(stripPort(r.Host))
	suffix := "." + domain
	if !strings.HasSuffix(host, suffix) {
		return "", 0, false
	}
	label := strings.TrimSuffix(host, suffix)
	// api.<domain> routes to Control Plane REST; <port>-<sandboxID>.<domain> routes to data plane.
	if label == "api" || label == "sandbox" {
		return "", 0, false
	}
	portStr, sandboxID, ok := strings.Cut(label, "-")
	if !ok || sandboxID == "" {
		return "", 0, false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, false
	}
	return sandboxID, port, true
}

func stripPort(hostport string) string {
	if host, _, err := net.SplitHostPort(hostport); err == nil {
		return host
	}
	return hostport
}

func (h *Handler) authorizeEnvd(r *http.Request, sandboxID, filePath, fileOp string) (auth.Principal, string, bool) {
	if token := extractEnvdAccessToken(r); token != "" {
		return verifyEnvdToken(h.services.Dataplane, token, sandboxID)
	}
	if fileOp != "" {
		return verifyPresignedFileQuery(h.services.Dataplane, r, sandboxID, filePath, fileOp)
	}
	return auth.Principal{}, "", false
}

func (h *Handler) verifyEpoch(ctx context.Context, principal auth.Principal, sandboxID, wantEpoch string) (types.Sandbox, error) {
	sb, err := h.services.Catalog.Get(ctx, principal, sandboxID)
	if err != nil {
		return types.Sandbox{}, err
	}
	if sb.Epoch != wantEpoch || sb.State == types.StateTerminated {
		return types.Sandbox{}, errs.Fail(sandbox.ErrNotFound, "e2b.epoch_mismatch")
	}
	return sb, nil
}

type e2bErrorBody struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func writeE2BError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e2bErrorBody{
		Code:    status,
		Message: message,
	})
}

func writeDomainError(w http.ResponseWriter, err error) {
	status, msg, shouldRetry := mapDomainErrorWithRetry(err)
	if shouldRetry != "" {
		w.Header().Set(types.HeaderShouldRetry, shouldRetry)
		if shouldRetry == "true" {
			w.Header().Set("Retry-After", "1")
		}
	}
	writeE2BError(w, status, msg)
}

func mapDomainError(err error) (int, string) {
	status, msg, _ := mapDomainErrorWithRetry(err)
	return status, msg
}

func mapDomainErrorWithRetry(err error) (int, string, string) {
	switch {
	case errors.Is(err, auth.ErrUnauthenticated):
		return http.StatusUnauthorized, "unauthorized", "false"
	case errors.Is(err, auth.ErrForbidden):
		return http.StatusForbidden, "forbidden", "false"
	case errors.Is(err, auth.ErrNotVisible), errors.Is(err, sandbox.ErrNotFound), errors.Is(err, dataplane.ErrNotFound):
		return http.StatusNotFound, "sandbox not found", "false"
	case errors.Is(err, sandbox.ErrIdempotencyInFlight):
		return http.StatusConflict, "idempotent request already in flight", "true"
	case errors.Is(err, sandbox.ErrConflict), errors.Is(err, dataplane.ErrConflict):
		return http.StatusConflict, "operation conflicts with sandbox state", "false"
	case errors.Is(err, sandbox.ErrCapacityExhausted):
		return http.StatusTooManyRequests, "capacity exhausted", "true"
	case errors.Is(err, sandbox.ErrIncompatible), errors.Is(err, dataplane.ErrIncompatible):
		return http.StatusUnprocessableEntity, "incompatible resource", "false"
	}
	if msg, ok := errs.InputMessage(err); ok {
		return http.StatusBadRequest, msg, "false"
	}
	if errs.IsUncertain(err) || errors.Is(err, sandbox.ErrIdempotencyOutcomeUnknown) {
		return http.StatusServiceUnavailable, "request outcome unknown", "false"
	}
	if errs.IsTemporary(err) {
		return http.StatusServiceUnavailable, "service temporarily unavailable", "true"
	}
	return http.StatusInternalServerError, "internal server error", ""
}

func domainErrToConnect(err error) *connectError {
	status, msg := mapDomainError(err)
	switch status {
	case http.StatusBadRequest:
		return newConnectError(connectCodeInvalidArgument, msg)
	case http.StatusUnauthorized:
		return newConnectError(connectCodeUnauthenticated, msg)
	case http.StatusForbidden:
		return newConnectError(connectCodePermissionDenied, msg)
	case http.StatusNotFound:
		return newConnectError(connectCodeNotFound, msg)
	case http.StatusConflict:
		return newConnectError(connectCodeFailedPrecondition, msg)
	case http.StatusTooManyRequests:
		return newConnectError(connectCodeResourceExhausted, msg)
	case http.StatusServiceUnavailable:
		return newConnectError(connectCodeUnavailable, msg)
	default:
		return newConnectError(connectCodeInternal, msg)
	}
}

func guestErrCodeToConnect(code, message string) *connectError {
	switch code {
	case "invalid":
		return newConnectError(connectCodeInvalidArgument, message)
	case "not_found":
		return newConnectError(connectCodeNotFound, message)
	case "conflict", "quiesced":
		return newConnectError(connectCodeFailedPrecondition, message)
	case "resource_exhausted":
		return newConnectError(connectCodeResourceExhausted, message)
	case "unauthorized":
		return newConnectError(connectCodePermissionDenied, message)
	default:
		return newConnectError(connectCodeInternal, message)
	}
}
