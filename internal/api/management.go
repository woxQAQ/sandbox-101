package api

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/gc"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/types"
)

// ManagementServices names the node capabilities exposed to the local
// administrator socket. Authentication comes from the unix peer, not tokens.
type ManagementServices struct {
	Node    NodeControl
	Images  *image.Service
	GC      *gc.Collector
	Sandbox *sandbox.Service
}

// NewManagement adapts authenticated local administration to Silo. The unix
// peer check gates every path, routed or not; passed requests run as the
// synthetic node administrator.
func NewManagement(services ManagementServices) http.Handler {
	router := gin.New()
	router.RedirectTrailingSlash = false
	router.RedirectFixedPath = false
	router.UseRawPath = true
	_ = router.SetTrustedProxies(nil)
	router.Use(recoverPanic, noStore, func(c *gin.Context) {
		if !authorizedLocalPeer(c.Request.Context()) {
			writeAPIError(c, http.StatusForbidden, types.APIError{
				Code:    types.CodeForbidden,
				Message: "local administrator peer required",
			}, retryForbidden)
			return
		}
		c.Set("principal", auth.Principal{
			Root:     true,
			TenantID: "node-admin",
		})
	})
	router.NoRoute(func(c *gin.Context) {
		notFound(c)
	})
	router.GET("/v1/status", services.status)
	router.POST("/v1/manage", services.manage)
	return router
}

func (s ManagementServices) status(c *gin.Context) {
	value, err := s.Node.Status(principal(c))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (s ManagementServices) manage(c *gin.Context) {
	var request types.ManagementRequest
	if err := decodeJSON(c, &request); err != nil {
		writeError(c, err)
		return
	}
	ctx := c.Request.Context()
	owner := principal(c)
	switch request.Action {
	case types.ManagementActionImport:
		if request.Import == nil || request.GC != nil || request.Quarantine != nil {
			invalidRequest(c, "import requires only import options")
			return
		}
		info, err := s.Images.Import(ctx, owner, *request.Import)
		if err != nil {
			writeError(c, err)
			return
		}
		c.JSON(http.StatusOK, types.ManagementResponse{
			Image: &info,
		})
	case types.ManagementActionGC:
		if request.GC == nil || request.Import != nil || request.Quarantine != nil {
			invalidRequest(c, "gc requires only gc options")
			return
		}
		report, err := s.GC.Collect(ctx, owner, *request.GC)
		if err != nil {
			writeError(c, err)
			return
		}
		c.JSON(http.StatusOK, types.ManagementResponse{
			GC: &report,
		})
	case types.ManagementActionQuarantine:
		if request.Quarantine == nil || request.Import != nil || request.GC != nil {
			invalidRequest(c, "quarantine requires only quarantine options")
			return
		}
		if s.Sandbox == nil {
			internalFailure(c)
			return
		}
		report, err := s.Sandbox.ManageQuarantine(ctx, owner, *request.Quarantine)
		if err != nil {
			writeError(c, err)
			return
		}
		c.JSON(http.StatusOK, types.ManagementResponse{
			Quarantine: &report,
		})
	default:
		invalidRequest(c, "unsupported management action")
	}
}
