// Package api adapts Silo's synchronous REST business protocol and local
// management socket onto domain services.
package api

import (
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

// New constructs the public HTTP router for Silo's control-plane and data-plane APIs.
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
		v1.POST("/claim", h.claimSandbox)
		v1.DELETE("/sandboxes/:id", h.releaseSandbox)
		v1.POST("/sandboxes/:id/configure", h.configureSandbox)
		v1.POST("/sandboxes/:id/renew", h.renewSandbox)
		v1.POST("/sandboxes/:id/pause", h.pauseSandbox)
		v1.POST("/sandboxes/:id/resume", h.resumeSandbox)
		v1.POST("/sandboxes/:id/checkpoint", h.checkpointSandbox)
		v1.POST("/sandboxes/:id/fork", h.forkSandbox)

		v1.POST("/templates", h.createTemplate)
		v1.GET("/templates", h.listTemplates)
		v1.GET("/templates/:id", h.getTemplate)
		v1.DELETE("/templates/:id", h.deleteTemplate)
		v1.POST("/templates/:id/fork", h.forkTemplate)

		v1.GET("/checkpoints", h.listCheckpoints)
		v1.GET("/checkpoints/:id", h.getCheckpoint)
		v1.DELETE("/checkpoints/:id", h.deleteCheckpoint)
		v1.POST("/checkpoints/:id/claim", h.claimCheckpoint)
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
