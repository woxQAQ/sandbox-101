// Package api adapts Silo's synchronous REST business protocol and local
// management socket onto domain services.
package api

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/tenant"
	"github.com/woxQAQ/silo/types"
)

// NodeControl exposes node status queries and admission draining.
type NodeControl interface {
	// Status reports current draining state for an authorized root principal.
	Status(principal auth.Principal) (types.NodeStatus, error)
	// Drain closes admission for new workload allocations on behalf of a root principal.
	Drain(principal auth.Principal) error
}

// Services names the business capabilities exposed by the public HTTP API.
type Services struct {
	Authentication *auth.Authenticator
	Catalog        *sandbox.Catalog
	Sandbox        *sandbox.Service
	Tenants        *tenant.Service
	Dataplane      *dataplane.Plane
	Node           NodeControl
	Credentials    *sandbox.Credentials
}

func New(services Services) http.Handler {
	h := services
	router := gin.New()
	router.RedirectTrailingSlash = false
	router.RedirectFixedPath = false
	router.HandleMethodNotAllowed = true
	router.UseRawPath = true
	_ = router.SetTrustedProxies(nil)
	router.Use(recoverPanic, noStore)
	router.NoRoute(func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, "/v1/") {
			h.authenticate(c)
			if c.IsAborted() {
				return
			}
		}
		notFound(c)
	})
	router.NoMethod(func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, "/v1/") {
			h.authenticate(c)
			if c.IsAborted() {
				return
			}
		}
		writeAPIError(c, http.StatusMethodNotAllowed, types.APIError{
			Code:    types.CodeInvalid,
			Message: "method not allowed",
		}, retryForbidden)
	})
	router.Match([]string{http.MethodGet, http.MethodHead}, "/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, map[string]string{
			"status": "ok",
		})
	})

	v1 := router.Group("/v1", h.authenticate)
	{
		v1.POST("/tenants", h.putTenant)
		v1.POST("/credentials", h.postCredentials)
		v1.GET("/status", h.status)
		v1.POST("/node/drain", h.drainNode)

		v1.GET("/sandboxes", h.listSandboxes)
		v1.GET("/sandboxes/:id", h.getSandbox)
		v1.POST("/sandboxes", h.claimSandbox)
		v1.DELETE("/sandboxes/:id", h.releaseSandbox)
		v1.POST("/sandboxes/:id/configure", h.configureSandbox)
		v1.POST("/sandboxes/:id/renew", h.renewSandbox)
		v1.POST("/sandboxes/:id/pause", h.pauseSandbox)
		v1.POST("/sandboxes/:id/resume", h.resumeSandbox)
		v1.POST("/sandboxes/:id/checkpoint", h.checkpointSandbox)
		v1.POST("/sandboxes/:id/rollback", h.rollbackSandbox)
		v1.POST("/sandboxes/:id/fork", h.forkSandbox)

		v1.POST("/builds", h.buildSnapshot)
		v1.GET("/checkpoints", h.listCheckpoints)
		v1.DELETE("/checkpoints/:id", h.deleteCheckpoint)
		v1.POST("/checkpoints/:id/fork", h.forkCheckpoint)
	}

	previewTransport := newPreviewTransport()
	router.Any("/preview/*path", func(c *gin.Context) {
		h.preview(c, previewTransport)
	})
	v1.GET("/sandboxes/:id/connect", h.connectSandbox)
	v1.POST("/sandboxes/:id/preview", h.previewSandbox)
	return router
}

func principal(c *gin.Context) auth.Principal {
	return c.MustGet("principal").(auth.Principal)
}

func (h *Services) authenticate(c *gin.Context) {
	header := c.GetHeader("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		notFound(c)
		return
	}
	token := strings.TrimPrefix(header, "Bearer ")
	value, err := h.Authentication.Authenticate(c.Request.Context(), token)
	if err != nil {
		writeError(c, err)
		return
	}
	if value.Root && c.GetHeader("X-Tenant-ID") != "" {
		value.TenantID = c.GetHeader("X-Tenant-ID")
	}
	c.Set("principal", value)
}

func optionalIdemKey(c *gin.Context) (string, bool) {
	key := c.GetHeader("Idempotency-Key")
	if len(key) > 256 {
		invalidRequest(c, "Idempotency-Key exceeds 256 bytes")
		return "", false
	}
	return key, true
}

func (h *Services) putTenant(c *gin.Context) {
	owner := principal(c)
	if !owner.Root {
		writeAPIError(c, http.StatusForbidden, types.APIError{
			Code:    types.CodeForbidden,
			Message: "root access required",
		}, retryForbidden)
		return
	}
	var value types.Tenant
	if err := decodeJSON(c, &value); err != nil {
		writeError(c, err)
		return
	}
	if value.ID == "" || value.MaxSandboxes < 1 || value.MaxStorageMiB < 1 {
		invalidRequest(c, "tenant id and positive quotas required")
		return
	}
	if value.Token == "" {
		var entropy [32]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			writeError(c, err)
			return
		}
		value.Token = "tenant_" + hex.EncodeToString(entropy[:])
	}
	if _, err := h.Tenants.PutTenant(c.Request.Context(), owner, value); err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, value)
}

func (h *Services) status(c *gin.Context) {
	value, err := h.Node.Status(principal(c))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (h *Services) drainNode(c *gin.Context) {
	if err := h.Node.Drain(principal(c)); err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, types.DrainResult{
		Draining: true,
	})
}

func (h *Services) listSandboxes(c *gin.Context) {
	value, err := h.Catalog.List(c.Request.Context(), principal(c))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (h *Services) getSandbox(c *gin.Context) {
	value, err := h.Catalog.Get(c.Request.Context(), principal(c), c.Param("id"))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (h *Services) claimSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action: types.ActionClaim,
	})
	if !ok {
		return
	}
	delivery, err := h.Sandbox.Claim(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, delivery)
}

func (h *Services) configureSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:    types.ActionConfigure,
		SandboxID: c.Param("id"),
	})
	if !ok {
		return
	}
	sb, err := h.Sandbox.Configure(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sb)
}

func (h *Services) renewSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:     types.ActionRenew,
		SandboxID:  c.Param("id"),
		AllowEmpty: true,
	})
	if !ok {
		return
	}
	sb, err := h.Sandbox.Renew(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sb)
}

func (h *Services) pauseSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:     types.ActionPause,
		SandboxID:  c.Param("id"),
		AllowEmpty: true,
	})
	if !ok {
		return
	}
	sb, err := h.Sandbox.Pause(c.Request.Context(), principal(c), key, cmd.SandboxID)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sb)
}

func (h *Services) resumeSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:     types.ActionResume,
		SandboxID:  c.Param("id"),
		AllowEmpty: true,
	})
	if !ok {
		return
	}
	sb, err := h.Sandbox.Resume(c.Request.Context(), principal(c), key, cmd.SandboxID)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sb)
}

func (h *Services) checkpointSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:     types.ActionCheckpoint,
		SandboxID:  c.Param("id"),
		AllowEmpty: true,
	})
	if !ok {
		return
	}
	cp, err := h.Sandbox.Checkpoint(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, cp)
}

func (h *Services) rollbackSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:    types.ActionRollback,
		SandboxID: c.Param("id"),
	})
	if !ok {
		return
	}
	sb, err := h.Sandbox.Rollback(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sb)
}

func (h *Services) forkSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:     types.ActionFork,
		SandboxID:  c.Param("id"),
		AllowEmpty: true,
	})
	if !ok {
		return
	}
	if cmd.CheckpointID != "" {
		invalidRequest(c, "sandbox fork source is the route sandbox")
		return
	}
	delivery, err := h.Sandbox.Fork(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, delivery)
}

func (h *Services) releaseSandbox(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:     types.ActionRelease,
		SandboxID:  c.Param("id"),
		AllowEmpty: true,
	})
	if !ok {
		return
	}
	sb, err := h.Sandbox.Release(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sb)
}

func (h *Services) buildSnapshot(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action: types.ActionBuild,
	})
	if !ok {
		return
	}
	cp, err := h.Sandbox.Build(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, cp)
}

func (h *Services) listCheckpoints(c *gin.Context) {
	value, err := h.Catalog.Checkpoints(c.Request.Context(), principal(c))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (h *Services) deleteCheckpoint(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	if err := h.Sandbox.DeleteCheckpoint(c.Request.Context(), principal(c), key, c.Param("id")); err != nil {
		writeError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Services) forkCheckpoint(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	cmd, ok := decode(c, routeTarget{
		Action:       types.ActionFork,
		CheckpointID: c.Param("id"),
		AllowEmpty:   true,
	})
	if !ok {
		return
	}
	if cmd.SandboxID != "" {
		invalidRequest(c, "checkpoint fork source is the route checkpoint")
		return
	}
	delivery, err := h.Sandbox.Fork(c.Request.Context(), principal(c), key, cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, delivery)
}

type routeTarget struct {
	Action       string
	SandboxID    string
	CheckpointID string
	AllowEmpty   bool
}

// decode strictly reads one public command. The path decides action and target;
// repeated action or ID values in the body must agree with it.
func decode(c *gin.Context, target routeTarget) (types.Command, bool) {
	var command types.Command
	if !target.AllowEmpty || c.Request.ContentLength != 0 {
		if err := decodeJSON(c, &command); err != nil {
			writeError(c, err)
			return command, false
		}
	}
	if command.Action != "" && command.Action != target.Action {
		invalidRequest(c, "request action disagrees with the route")
		return command, false
	}
	if target.SandboxID != "" && command.SandboxID != "" && command.SandboxID != target.SandboxID {
		invalidRequest(c, "request sandbox id disagrees with the route")
		return command, false
	}
	if target.CheckpointID != "" && command.CheckpointID != "" && command.CheckpointID != target.CheckpointID {
		invalidRequest(c, "request checkpoint id disagrees with the route")
		return command, false
	}
	command.Action = target.Action
	if target.SandboxID != "" {
		command.SandboxID = target.SandboxID
	}
	if target.CheckpointID != "" {
		command.CheckpointID = target.CheckpointID
	}
	return command, true
}
