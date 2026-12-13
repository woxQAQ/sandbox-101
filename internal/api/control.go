package api

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/woxQAQ/silo/types"
)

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
	var request types.ClaimSandboxRequest
	if err := decodeJSON(c, &request); err != nil {
		writeError(c, err)
		return
	}
	delivery, err := h.Sandbox.Claim(c.Request.Context(), principal(c), key, request)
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
	var request types.ConfigureSandboxRequest
	if err := decodeJSON(c, &request); err != nil {
		writeError(c, err)
		return
	}
	sb, err := h.Sandbox.Configure(c.Request.Context(), principal(c), key, c.Param("id"), request)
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
	var request types.RenewSandboxRequest
	if err := decodeJSONBody(c, &request, true); err != nil {
		writeError(c, err)
		return
	}
	sb, err := h.Sandbox.Renew(c.Request.Context(), principal(c), key, c.Param("id"), request)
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
	sb, err := h.Sandbox.Pause(c.Request.Context(), principal(c), key, c.Param("id"), time.Time{})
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
	sb, err := h.Sandbox.Resume(c.Request.Context(), principal(c), key, c.Param("id"))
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
	var request types.CreateCheckpointRequest
	if err := decodeJSONBody(c, &request, true); err != nil {
		writeError(c, err)
		return
	}
	cp, err := h.Sandbox.Checkpoint(c.Request.Context(), principal(c), key, c.Param("id"), request)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, cp)
}

func (h *Services) forkSandbox(c *gin.Context) {
	key, request, ok := decodeForkRequest(c)
	if !ok {
		return
	}
	delivery, err := h.Sandbox.Fork(c.Request.Context(), principal(c), key, c.Param("id"), request)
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
	sb, err := h.Sandbox.Release(c.Request.Context(), principal(c), key, c.Param("id"), time.Time{})
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sb)
}

func (h *Services) createTemplate(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	var request types.CreateTemplateRequest
	if err := decodeJSON(c, &request); err != nil {
		writeError(c, err)
		return
	}
	tpl, err := h.Sandbox.CreateTemplate(c.Request.Context(), principal(c), key, request)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, tpl)
}

func (h *Services) listTemplates(c *gin.Context) {
	value, err := h.Catalog.Templates(c.Request.Context(), principal(c))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (h *Services) getTemplate(c *gin.Context) {
	value, err := h.Catalog.GetTemplate(c.Request.Context(), principal(c), c.Param("id"))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (h *Services) deleteTemplate(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	if err := h.Sandbox.DeleteTemplate(c.Request.Context(), principal(c), key, c.Param("id")); err != nil {
		writeError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Services) forkTemplate(c *gin.Context) {
	key, request, ok := decodeForkRequest(c)
	if !ok {
		return
	}
	delivery, err := h.Sandbox.ForkTemplate(c.Request.Context(), principal(c), key, c.Param("id"), request)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, delivery)
}

func (h *Services) listCheckpoints(c *gin.Context) {
	value, err := h.Catalog.Checkpoints(c.Request.Context(), principal(c))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, value)
}

func (h *Services) getCheckpoint(c *gin.Context) {
	value, err := h.Catalog.GetCheckpoint(c.Request.Context(), principal(c), c.Param("id"))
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

func (h *Services) claimCheckpoint(c *gin.Context) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return
	}
	var request types.ClaimCheckpointRequest
	if err := decodeJSONBody(c, &request, true); err != nil {
		writeError(c, err)
		return
	}
	delivery, err := h.Sandbox.ClaimCheckpoint(c.Request.Context(), principal(c), key, c.Param("id"), request)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, delivery)
}

func (h *Services) forkCheckpoint(c *gin.Context) {
	key, request, ok := decodeForkRequest(c)
	if !ok {
		return
	}
	delivery, err := h.Sandbox.ForkCheckpoint(c.Request.Context(), principal(c), key, c.Param("id"), request)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, delivery)
}

// decodeForkRequest reads the optional fork body shared by all fork routes.
func decodeForkRequest(c *gin.Context) (string, types.ForkRequest, bool) {
	key, ok := optionalIdemKey(c)
	if !ok {
		return "", types.ForkRequest{}, false
	}
	var request types.ForkRequest
	if err := decodeJSONBody(c, &request, true); err != nil {
		writeError(c, err)
		return "", types.ForkRequest{}, false
	}
	return key, request, true
}
