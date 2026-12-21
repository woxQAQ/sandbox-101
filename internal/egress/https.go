package egress

import (
	"bufio"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// The client can pipeline TLS records with CONNECT or the SOCKS request.
type bufferedClient struct {
	net.Conn

	reader *bufio.Reader
}

func (c bufferedClient) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (f *flow) intercept(reader *bufio.Reader, d destination) {
	s := f.binding.service
	server := tls.Server(bufferedClient{
		Conn:   f.client,
		reader: reader,
	}, &tls.Config{
		MinVersion:             tls.VersionTLS12,
		NextProtos:             []string{"http/1.1"},
		SessionTicketsDisabled: true,
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			name, err := NormalizeExactHost(hello.ServerName)
			if err != nil || name != d.host {
				return nil, errProxyRequest
			}
			return s.keys.CA.CertForHost(name)
		},
	})
	if err := server.HandshakeContext(f.ctx); err != nil {
		_ = f.audit(d, AuditDecisionDeny, "client_tls")
		return
	}
	defer func() {
		_ = server.SetWriteDeadline(time.Now().Add(time.Second))
		_ = server.Close()
	}()
	req, err := d.innerRequest(bufio.NewReaderSize(server, 64<<10))
	if err != nil {
		_ = f.audit(d, AuditDecisionDeny, "invalid_authority")
		reject(server, false)
		return
	}
	specs, err := f.requestRuleSpecs()
	if err != nil {
		return
	}
	stripHopHeaders(req.Header)
	plan, err := prepareInjection(req, specs, s.cfg.MaxPlaceholderBodyBytes)
	if err != nil {
		_ = f.audit(d, AuditDecisionDeny, "invalid_injection")
		reject(server, false)
		return
	}
	upstream, err := f.verifiedTLS(d, plan.injectedHeaders, plan.ruleCount)
	if err != nil {
		reject(server, false)
		return
	}
	rules, err := f.requestRules()
	if err != nil {
		return
	}
	defer clear(rules)
	if err := plan.apply(req, rules, s.cfg.MaxPlaceholderBodyBytes); err != nil {
		_ = f.audit(d, AuditDecisionDeny, "invalid_injection")
		reject(server, false)
		return
	}
	secrets := make([]string, len(rules))
	defer clear(secrets)
	for i, r := range rules {
		secrets[i] = r.Value
	}
	req.Header.Set("Accept-Encoding", "identity")
	_ = server.SetDeadline(time.Time{})
	_ = forwardHTTP(server, upstream, req, secrets)
}

func (f *flow) verifiedTLS(d destination, injectedHeaders []string, ruleCount int) (net.Conn, error) {
	raw, err := f.dial(d, dialAudit{
		decision:        AuditDecisionInject,
		injectedHeaders: injectedHeaders,
		ruleCount:       ruleCount,
	})
	if err != nil {
		return nil, err
	}
	cfg := f.binding.service.cfg.UpstreamTLSConfig.Clone()
	cfg.ServerName = d.host
	cfg.InsecureSkipVerify = false
	cfg.MinVersion = max(cfg.MinVersion, tls.VersionTLS12)
	cfg.NextProtos = []string{"http/1.1"}
	conn := tls.Client(raw, cfg)
	_ = conn.SetDeadline(time.Now().Add(DefaultDialTimeout))
	if err := conn.HandshakeContext(f.ctx); err != nil {
		_ = f.audit(d, AuditDecisionDeny, "upstream_tls")
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

func stripHopHeaders(h http.Header) {
	for _, line := range h.Values("Connection") {
		for part := range strings.SplitSeq(line, ",") {
			h.Del(strings.TrimSpace(part))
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
		"Expect",
	} {
		h.Del(key)
	}
}

// A single HTTP/1 exchange owns both connections. Redirects, retries and
// connection pooling would each require a separate policy decision.
func forwardHTTP(client, upstream net.Conn, req *http.Request, secrets []string) error {
	req.Close = true
	req.RequestURI = ""
	req.Trailer = nil
	if err := req.Write(upstream); err != nil {
		return err
	}
	// Bound unauthenticated response metadata without limiting streamed bodies.
	limited := &io.LimitedReader{
		R: upstream,
		N: 1 << 20,
	}
	reader := bufio.NewReader(limited)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		return err
	}
	limited.N = 1<<63 - 1
	if resp.StatusCode < 200 {
		return errors.New("unexpected interim response")
	}
	resp.Close = true
	resp.Trailer = nil
	if len(secrets) != 0 {
		for _, coding := range resp.Header.Values("Content-Encoding") {
			if !strings.EqualFold(coding, "identity") {
				return errors.New("unsupported response encoding")
			}
		}
		// Omit untrusted reason phrases and trailers. Scrubbing changes lengths.
		resp.Status = ""
		ScrubHeader(resp.Header, secrets)
		resp.Header.Del("Content-Length")
		resp.ContentLength = -1
		resp.TransferEncoding = nil
		resp.Body = io.NopCloser(NewScrubbingReader(resp.Body, secrets))
	}
	stripHopHeaders(resp.Header)
	return resp.Write(client)
}
