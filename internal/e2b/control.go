package e2b

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/types"
)

type timeOrZero = time.Time

const (
	defaultE2BTimeoutSeconds = int64(300)
	maxControlBodyBytes      = 1 << 20
)

type e2bCreateSandboxRequest struct {
	TemplateID         string            `json:"templateID"`
	Timeout            int64             `json:"timeout"`
	AutoPause          bool              `json:"autoPause"`
	EnvVars            map[string]string `json:"envVars"`
	Metadata           map[string]string `json:"metadata"`
	AllowInternetSnake *bool             `json:"allow_internet_access"`
	AllowInternetCamel *bool             `json:"allowInternetAccess"`
	Secure             *bool             `json:"secure"`
}

type e2bSandboxResponse struct {
	TemplateID         string  `json:"templateID"`
	SandboxID          string  `json:"sandboxID"`
	Alias              string  `json:"alias,omitempty"`
	ClientID           string  `json:"clientID"`
	EnvdVersion        string  `json:"envdVersion"`
	EnvdAccessToken    string  `json:"envdAccessToken,omitempty"`
	TrafficAccessToken *string `json:"trafficAccessToken,omitempty"`
	Domain             *string `json:"domain,omitempty"`
	CPUCount           int     `json:"cpuCount,omitempty"`
	MemoryMB           int64   `json:"memoryMB,omitempty"`
}

type e2bSandboxDetail struct {
	TemplateID             string            `json:"templateID"`
	Alias                  string            `json:"alias,omitempty"`
	SandboxID              string            `json:"sandboxID"`
	ClientID               string            `json:"clientID"`
	StartedAt              time.Time         `json:"startedAt"`
	EndAt                  time.Time         `json:"endAt"`
	CPUCount               int               `json:"cpuCount"`
	MemoryMB               int64             `json:"memoryMB"`
	DiskSizeMB             int64             `json:"diskSizeMB"`
	Metadata               map[string]string `json:"metadata,omitempty"`
	State                  string            `json:"state"`
	EnvdVersion            string            `json:"envdVersion"`
	EnvdAccessToken        string            `json:"envdAccessToken,omitempty"`
	Domain                 *string           `json:"domain,omitempty"`
	PausedRetentionSeconds *int64            `json:"pausedRetentionSeconds"`
	ExpiresAt              *time.Time        `json:"expiresAt"`
}

type e2bTimeoutRequest struct {
	Timeout int64 `json:"timeout"`
}

type e2bConnectRequest struct {
	Timeout int64 `json:"timeout"`
}

func (h *Handler) serveControl(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
		w.WriteHeader(http.StatusOK)
		return
	}
	principal, ok := h.authenticateControl(w, r)
	if !ok {
		return
	}
	path := strings.TrimSuffix(r.URL.Path, "/")
	switch {
	case path == "/sandboxes" || path == "/v2/sandboxes":
		switch r.Method {
		case http.MethodPost:
			h.handleCreateSandbox(w, r, principal)
		case http.MethodGet:
			h.handleListSandboxes(w, r, principal, path == "/v2/sandboxes")
		default:
			writeE2BError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
		return
	case strings.HasPrefix(path, "/sandboxes/"):
		h.routeSandboxAction(w, r, principal, strings.TrimPrefix(path, "/sandboxes/"))
		return
	case strings.HasPrefix(path, "/v2/sandboxes/"):
		h.routeSandboxAction(w, r, principal, strings.TrimPrefix(path, "/v2/sandboxes/"))
		return
	default:
		writeE2BError(w, http.StatusNotFound, "not found")
	}
}

func (h *Handler) routeSandboxAction(w http.ResponseWriter, r *http.Request, principal auth.Principal, tail string) {
	sandboxID, action, hasAction := strings.Cut(tail, "/")
	if sandboxID == "" {
		writeE2BError(w, http.StatusNotFound, "not found")
		return
	}
	if !hasAction {
		switch r.Method {
		case http.MethodGet:
			h.handleGetSandbox(w, r, principal, sandboxID)
		case http.MethodDelete:
			h.handleDeleteSandbox(w, r, principal, sandboxID)
		default:
			writeE2BError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
		return
	}
	if r.Method != http.MethodPost {
		writeE2BError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	switch action {
	case "timeout":
		h.handleTimeoutSandbox(w, r, principal, sandboxID)
	case "pause":
		h.handlePauseSandbox(w, r, principal, sandboxID)
	case "connect", "resume":
		h.handleConnectSandbox(w, r, principal, sandboxID)
	default:
		writeE2BError(w, http.StatusNotFound, "not found")
	}
}

func (h *Handler) authenticateControl(w http.ResponseWriter, r *http.Request) (auth.Principal, bool) {
	token := strings.TrimSpace(r.Header.Get("X-API-Key"))
	if token == "" {
		if authHeader := r.Header.Get("Authorization"); strings.HasPrefix(authHeader, "Bearer ") {
			token = strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
		}
	}
	if token == "" {
		writeE2BError(w, http.StatusUnauthorized, "API key required")
		return auth.Principal{}, false
	}
	principal, err := h.services.Authentication.Authenticate(r.Context(), token)
	if err != nil {
		writeE2BError(w, http.StatusUnauthorized, "invalid API key")
		return auth.Principal{}, false
	}
	if principal.SandboxID != "" {
		writeE2BError(w, http.StatusForbidden, "tenant API key required")
		return auth.Principal{}, false
	}
	if principal.Root && r.Header.Get("X-Tenant-ID") != "" {
		principal.TenantID = r.Header.Get("X-Tenant-ID")
	}
	return principal, true
}

func (h *Handler) handleCreateSandbox(w http.ResponseWriter, r *http.Request, principal auth.Principal) {
	var req e2bCreateSandboxRequest
	if err := decodeControlJSON(r, &req, false); err != nil {
		writeE2BError(w, http.StatusBadRequest, err.Error())
		return
	}
	target, ok := h.config.ResolveTemplate(req.TemplateID)
	if !ok {
		writeE2BError(w, http.StatusNotFound, "template not found")
		return
	}
	ttl := req.Timeout
	if ttl <= 0 {
		ttl = defaultE2BTimeoutSeconds
	}
	onExpire := types.OnExpireKill
	if req.AutoPause {
		onExpire = types.OnExpirePause
	}
	policy := h.resolveCreatePolicy(req)
	claimReq := types.ClaimSandboxRequest{
		Image:      target.Image,
		Shape:      target.Shape,
		TemplateID: target.TemplateID,
		TTLSeconds: ttl,
		OnExpire:   onExpire,
		Env:        req.EnvVars,
		Metadata:   req.Metadata,
		Policy:     policy,
	}
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(idemKey) > 256 {
		writeE2BError(w, http.StatusBadRequest, "Idempotency-Key exceeds 256 bytes")
		return
	}
	delivery, err := h.services.Sandbox.Claim(r.Context(), principal, idemKey, claimReq)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	resp := h.toSandboxResponse(delivery.Sandbox, req.TemplateID, target.Alias)
	writeJSON(w, http.StatusCreated, resp)
}

func (h *Handler) resolveCreatePolicy(req e2bCreateSandboxRequest) types.Policy {
	allow := req.AllowInternetSnake
	if allow == nil {
		allow = req.AllowInternetCamel
	}
	if allow != nil && !*allow {
		return types.Policy{
			Mode: types.PolicyModeNone,
		}
	}
	return h.config.effectiveDefaultPolicy()
}

func (h *Handler) handleListSandboxes(w http.ResponseWriter, r *http.Request, principal auth.Principal, v2 bool) {
	sandboxes, err := h.services.Catalog.List(r.Context(), principal)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	allowedStates := parseStateFilter(r.URL.Query()["state"], v2)
	wantMeta, err := parseMetadataFilter(r.URL.Query().Get("metadata"))
	if err != nil {
		writeE2BError(w, http.StatusBadRequest, "invalid metadata query")
		return
	}
	filtered := make([]types.Sandbox, 0, len(sandboxes))
	for _, sb := range sandboxes {
		if _, ok := allowedStates[sb.State]; !ok {
			continue
		}
		if !matchesMetadata(sb.Metadata, wantMeta) {
			continue
		}
		filtered = append(filtered, sb)
	}
	slices.SortFunc(filtered, func(a, b types.Sandbox) int {
		if !a.CreatedAt.Equal(b.CreatedAt) {
			if a.CreatedAt.After(b.CreatedAt) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	page, nextToken := paginateSandboxes(filtered, r.URL.Query().Get("nextToken"), r.URL.Query().Get("limit"))
	if nextToken != "" {
		w.Header().Set("X-Next-Token", nextToken)
	}
	out := make([]e2bSandboxDetail, 0, len(page))
	for _, sb := range page {
		out = append(out, h.toSandboxDetail(sb, false))
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *Handler) handleGetSandbox(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string) {
	sb, err := h.services.Catalog.Get(r.Context(), principal, sandboxID)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if sb.State == types.StateTerminated {
		writeE2BError(w, http.StatusNotFound, "sandbox not found")
		return
	}
	writeJSON(w, http.StatusOK, h.toSandboxDetail(sb, true))
}

func (h *Handler) handleDeleteSandbox(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string) {
	before, err := h.services.Catalog.Get(r.Context(), principal, sandboxID)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if before.State == types.StateTerminated {
		writeE2BError(w, http.StatusNotFound, "sandbox not found")
		return
	}
	if _, err := h.services.Sandbox.Release(r.Context(), principal, "", sandboxID, time.Time{}); err != nil {
		writeDomainError(w, err)
		return
	}
	h.processes.DropSandbox(sandboxID)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleTimeoutSandbox(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string) {
	var req e2bTimeoutRequest
	if err := decodeControlJSON(r, &req, false); err != nil {
		writeE2BError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Timeout < 1 {
		writeE2BError(w, http.StatusBadRequest, "timeout must be positive")
		return
	}
	if _, err := h.services.Sandbox.SetLeaseTimeout(r.Context(), principal, sandboxID, req.Timeout); err != nil {
		writeDomainError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handlePauseSandbox(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string) {
	if _, err := h.services.Sandbox.Pause(r.Context(), principal, "", sandboxID, time.Time{}); err != nil {
		writeDomainError(w, err)
		return
	}
	h.processes.DropSandbox(sandboxID)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleConnectSandbox(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string) {
	var req e2bConnectRequest
	if err := decodeControlJSON(r, &req, true); err != nil {
		writeE2BError(w, http.StatusBadRequest, err.Error())
		return
	}
	sb, err := h.services.Catalog.Get(r.Context(), principal, sandboxID)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if sb.State == types.StateTerminated {
		writeE2BError(w, http.StatusNotFound, "sandbox not found")
		return
	}
	status := http.StatusOK
	if sb.State == types.StatePaused {
		sb, err = h.services.Sandbox.Resume(r.Context(), principal, "", sandboxID)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		status = http.StatusCreated
	}
	if req.Timeout > 0 {
		sb, err = h.services.Sandbox.SetLeaseTimeout(r.Context(), principal, sandboxID, req.Timeout)
		if err != nil {
			writeDomainError(w, err)
			return
		}
	}
	writeJSON(w, status, h.toSandboxResponse(sb, sb.Image, ""))
}

func (h *Handler) toSandboxResponse(sb types.Sandbox, templateID, alias string) e2bSandboxResponse {
	if templateID == "" {
		templateID = sb.Image
	}
	resp := e2bSandboxResponse{
		TemplateID:      templateID,
		SandboxID:       sb.ID,
		Alias:           alias,
		ClientID:        DefaultClientID,
		EnvdVersion:     ReportedEnvdVersion,
		EnvdAccessToken: issueEnvdToken(h.services.Dataplane, sb),
		CPUCount:        sb.Shape.VCPUs,
		MemoryMB:        sb.Shape.MemoryMiB,
	}
	if !h.config.AllowPublicPorts {
		tok := issueTrafficToken(h.services.Dataplane, sb)
		resp.TrafficAccessToken = &tok
	}
	if h.config.Domain != "" {
		d := h.config.Domain
		resp.Domain = &d
	}
	return resp
}

func (h *Handler) toSandboxDetail(sb types.Sandbox, includeToken bool) e2bSandboxDetail {
	endAt := sb.Deadline
	var expiresAt *time.Time
	var pausedRetention *int64
	if sb.State == types.StatePaused && !sb.PausedUntil.IsZero() {
		t := sb.PausedUntil
		expiresAt = &t
		if rem := int64(time.Until(t).Seconds()); rem > 0 {
			pausedRetention = &rem
		}
	}
	detail := e2bSandboxDetail{
		TemplateID:             sb.Image,
		SandboxID:              sb.ID,
		ClientID:               DefaultClientID,
		StartedAt:              sb.CreatedAt,
		EndAt:                  endAt,
		CPUCount:               sb.Shape.VCPUs,
		MemoryMB:               sb.Shape.MemoryMiB,
		DiskSizeMB:             sb.Shape.DiskMiB,
		Metadata:               sb.Metadata,
		State:                  sb.State,
		EnvdVersion:            ReportedEnvdVersion,
		PausedRetentionSeconds: pausedRetention,
		ExpiresAt:              expiresAt,
	}
	if includeToken && sb.State != types.StateTerminated {
		detail.EnvdAccessToken = issueEnvdToken(h.services.Dataplane, sb)
	}
	if h.config.Domain != "" {
		d := h.config.Domain
		detail.Domain = &d
	}
	return detail
}

func parseStateFilter(values []string, v2 bool) map[string]struct{} {
	if len(values) == 0 {
		if v2 {
			return map[string]struct{}{
				types.StateRunning: {},
				types.StatePaused:  {},
			}
		}
		return map[string]struct{}{
			types.StateRunning: {},
		}
	}
	out := make(map[string]struct{}, len(values))
	for _, raw := range values {
		for item := range strings.SplitSeq(raw, ",") {
			if s := strings.TrimSpace(item); s != "" {
				out[s] = struct{}{}
			}
		}
	}
	return out
}

func parseMetadataFilter(raw string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	q, err := url.ParseQuery(raw)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(q))
	for k, vals := range q {
		if len(vals) > 0 {
			out[k] = vals[0]
		}
	}
	return out, nil
}

func matchesMetadata(actual, want map[string]string) bool {
	for k, v := range want {
		if actual[k] != v {
			return false
		}
	}
	return true
}

func paginateSandboxes(items []types.Sandbox, cursor, limitStr string) ([]types.Sandbox, string) {
	start := 0
	if cursor != "" {
		if decoded, err := base64.RawURLEncoding.DecodeString(cursor); err == nil {
			if idx, err := strconv.Atoi(string(decoded)); err == nil && idx > 0 {
				start = idx
			}
		}
	}
	if start >= len(items) {
		return nil, ""
	}
	limit := 100
	if limitStr != "" {
		if n, err := strconv.Atoi(limitStr); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	end := min(start+limit, len(items))
	next := ""
	if end < len(items) {
		next = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(end)))
	}
	return items[start:end], next
}

func decodeControlJSON(r *http.Request, out any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return errors.New("request body required")
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxControlBodyBytes+1))
	if err != nil {
		return errors.New("failed to read request body")
	}
	if len(body) > maxControlBodyBytes {
		return errors.New("request body exceeds 1 MiB")
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		if allowEmpty {
			return nil
		}
		return errors.New("empty JSON body")
	}
	if err := json.Unmarshal(body, out); err != nil {
		return errors.New("invalid JSON request body")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
