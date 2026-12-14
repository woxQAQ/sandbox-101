package e2b

import (
	"context"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/dataplane"
	"github.com/woxQAQ/silo/types"
)

type portTargetKey struct{}

func newPortProxyTransport() *http.Transport {
	return &http.Transport{
		MaxIdleConns:          32,
		IdleConnTimeout:       15 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			target := ctx.Value(portTargetKey{}).(dataplane.PreviewTarget)
			dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return target.Forward(dialCtx)
		},
	}
}

func (h *Handler) serveUserPort(w http.ResponseWriter, r *http.Request, sandboxID string, port int) {
	if port < 1 || port > 65535 {
		writeE2BError(w, http.StatusBadRequest, "invalid sandbox port")
		return
	}
	var principal auth.Principal
	if token := extractEnvdAccessToken(r); token != "" {
		p, epoch, ok := verifyTrafficToken(h.services.Dataplane, token, sandboxID)
		if !ok {
			writeE2BError(w, http.StatusUnauthorized, "invalid sandbox traffic access token")
			return
		}
		if _, err := h.verifyEpoch(r.Context(), p, sandboxID, epoch); err != nil {
			writeDomainError(w, err)
			return
		}
		principal = p
	} else if h.config.AllowPublicPorts {
		sb, err := h.services.Catalog.Get(r.Context(), auth.Principal{
			Root:     true,
			TenantID: "node-admin",
		}, sandboxID)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if sb.State == types.StateTerminated {
			writeE2BError(w, http.StatusNotFound, "sandbox not found")
			return
		}
		principal = auth.Principal{
			TenantID:  sb.TenantID,
			SandboxID: sb.ID,
		}
	} else {
		writeE2BError(w, http.StatusUnauthorized, "sandbox traffic access token required")
		return
	}
	target, err := h.services.Dataplane.ForwardPort(r.Context(), principal, sandboxID, port)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	portStr := strconv.Itoa(port)
	proxy := &httputil.ReverseProxy{
		Transport: h.proxyTransport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(&url.URL{
				Scheme: "http",
				Host:   net.JoinHostPort(target.PoolHost, portStr),
			})
			pr.Out.Host = net.JoinHostPort("127.0.0.1", portStr)
			pr.Out.Header.Del("X-Access-Token")
			pr.Out.Header.Del("E2b-Traffic-Access-Token")
			pr.Out.Header.Del("E2b-Sandbox-Id")
			pr.Out.Header.Del("E2b-Sandbox-Port")
			pr.SetXForwarded()
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, _ error) {
			writeE2BError(rw, http.StatusBadGateway, "sandbox port upstream unavailable")
		},
	}
	proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), portTargetKey{}, target)))
}
