package egress

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

// tunnel is immutable and is attached only after the CONNECT TLS handshake.
type tunnel struct {
	host string
	port string
}

type (
	tunnelContextKey      struct{}
	resolvedIPsContextKey struct{}
)

type resolvedTarget struct {
	host string
	ips  []netip.Addr
}

func deniedResponse(r *http.Request, status int, message string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header: http.Header{
			"Content-Type": []string{"text/plain; charset=utf-8"},
			"Connection":   []string{"close"},
		},
		Body:          io.NopCloser(strings.NewReader(message)),
		ContentLength: int64(len(message)),
		Request:       r,
		Close:         true,
	}
}

func writeDenied(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Connection", "close")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, message)
}

func (b *activeBinding) startHTTP() {
	tr := &http.Transport{
		Proxy:       nil,
		DialContext: b.dial,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    b.manager.opts.RootCAs,
		},
		TLSHandshakeTimeout:    b.manager.opts.DialTimeout,
		ResponseHeaderTimeout:  30 * time.Second,
		ExpectContinueTimeout:  time.Second,
		MaxResponseHeaderBytes: 1 << 20,
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxConnsPerHost:        b.policy.max,
		// Fresh numeric dialing on every request prevents a pooled connection
		// from bypassing changed DNS answers or destination policy.
		ForceAttemptHTTP2: false,
	}
	b.transport = tr
	b.server = &http.Server{
		Handler:           http.HandlerFunc(b.handleProxy),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       b.manager.opts.IdleTimeout,
		MaxHeaderBytes:    1 << 20,
		ErrorLog:          discardLogger,
		BaseContext: func(net.Listener) context.Context {
			return b.ctx
		},
	}
	b.workers.Go(
		func() {
			_ = b.server.Serve(guardedListener{b.listeners[0], b})
		},
	)
}

func (b *activeBinding) handleProxy(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		b.handleConnect(w, r)
		return
	}
	if !r.URL.IsAbs() {
		http.Error(w, "egress: absolute proxy URL required", http.StatusBadRequest)
		return
	}
	b.serveHTTPRequest(w, r)
}

func (b *activeBinding) handleConnect(w http.ResponseWriter, r *http.Request) {
	host, port, err := authority(r.Host, "")
	if err != nil || r.URL == nil {
		_ = b.audit("", "CONNECT", "deny", "destination")
		writeDenied(w, http.StatusForbidden, "egress: CONNECT denied\n")
		return
	}
	urlHost, urlPort, uerr := authority(r.URL.Host, "")
	if uerr != nil || urlHost != host || urlPort != port {
		_ = b.audit("", "CONNECT", "deny", "destination")
		writeDenied(w, http.StatusForbidden, "egress: CONNECT denied\n")
		return
	}
	if _, err := b.resolveChecked(r.Context(), host); err != nil {
		_ = b.audit("", "CONNECT", "deny", "destination")
		writeDenied(w, http.StatusForbidden, "egress: CONNECT denied\n")
		return
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		writeDenied(w, http.StatusBadGateway, "egress: upstream unavailable\n")
		return
	}
	client, buf, err := hijacker.Hijack()
	if err != nil {
		return
	}
	b.serveTunnel(client, buf.Reader, r, tunnel{
		host: host,
		port: port,
	})
}

func (b *activeBinding) validateHTTPRequest(r *http.Request) (resolvedTarget, string) {
	if b.ctx.Err() != nil || r.URL == nil || r.URL.User != nil || r.URL.Fragment != "" {
		return resolvedTarget{}, "request"
	}
	if r.Method == http.MethodConnect || hasHeaderValue(r.Header, "Upgrade") ||
		len(r.Trailer) != 0 || hasHeaderValue(r.Header, "Trailer") {
		return resolvedTarget{}, "request"
	}
	if r.URL.Scheme != "http" && r.URL.Scheme != "https" {
		return resolvedTarget{}, "scheme"
	}
	defaultPort := "80"
	if r.URL.Scheme == "https" {
		defaultPort = "443"
	}
	host, port, err := authority(r.URL.Host, defaultPort)
	rh, rp, herr := authority(r.Host, defaultPort)
	if err != nil || herr != nil || rh != host || rp != port {
		return resolvedTarget{}, "host"
	}
	if t, ok := r.Context().Value(tunnelContextKey{}).(tunnel); ok {
		if r.URL.Scheme != "https" || t.host != host || t.port != port {
			return resolvedTarget{}, "tunnel_host"
		}
	} else if r.URL.Scheme != "http" {
		return resolvedTarget{}, "tls_required"
	}
	// Resolve and validate once per request; pin the validated IPs into the
	// dial context so RoundTrip dials those exact addresses without repeating DNS.
	ips, err := b.resolveChecked(r.Context(), host)
	if err != nil {
		return resolvedTarget{}, "destination"
	}
	// Inspect placeholders before removing proxy/hop-by-hop headers.
	if err := b.validatePlaceholders(r, host); err != nil {
		return resolvedTarget{}, "placeholder"
	}
	return resolvedTarget{
		host: host,
		ips:  ips,
	}, ""
}

func (b *activeBinding) serveHTTPRequest(w http.ResponseWriter, r *http.Request) {
	target, denyReason := b.validateHTTPRequest(r)
	if denyReason != "" {
		_ = b.audit("", safeMethod(r.Method), "deny", denyReason)
		writeDenied(w, http.StatusForbidden, "egress: request denied\n")
		return
	}

	requestCtx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(b.ctx, cancel)
	defer func() {
		stop()
		cancel()
	}()
	requestCtx = context.WithValue(requestCtx, resolvedIPsContextKey{}, target)
	out := r.Clone(requestCtx)
	out.RequestURI = ""
	stripHopHeaders(out.Header)
	if len(b.secrets) > 0 {
		out.Header.Set("Accept-Encoding", "identity")
	}
	if err := b.inject(out, target.host); err != nil {
		writeDenied(w, http.StatusServiceUnavailable, "egress: audit unavailable\n")
		return
	}

	resp, err := b.transport.RoundTrip(out)
	if err != nil {
		_ = b.audit(target.host, safeMethod(out.Method), "deny", "upstream")
		writeDenied(w, http.StatusBadGateway, "egress: upstream unavailable\n")
		return
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	_ = b.audit(target.host, safeMethod(out.Method), "allow", "")

	if resp.StatusCode == http.StatusSwitchingProtocols || hasHeaderValue(resp.Header, "Upgrade") {
		writeDenied(w, http.StatusBadGateway, "egress: upstream unavailable\n")
		return
	}
	resp = b.scrubResponse(resp)
	defer func() {
		_ = resp.Body.Close()
	}()
	stripHopHeaders(resp.Header)

	dst := w.Header()
	for k, vs := range resp.Header {
		for _, v := range vs {
			dst.Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func hasHeaderValue(h http.Header, key string) bool {
	for _, v := range h.Values(key) {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// Methods outside this set remain supported, but are not copied into audit.
func safeMethod(method string) string {
	switch method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CONNECT":
		return method
	}
	return "OTHER"
}

func stripHopHeaders(h http.Header) {
	for _, line := range h.Values("Connection") {
		for key := range strings.SplitSeq(line, ",") {
			h.Del(strings.TrimSpace(key))
		}
	}
	for _, key := range []string{
		"Connection",
		"Proxy-Connection",
		"Proxy-Authorization",
		"Proxy-Authenticate",
		"Keep-Alive",
		"TE",
		"Trailer",
		"Transfer-Encoding",
		"Upgrade",
	} {
		h.Del(key)
	}
}
