package egress

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

const (
	httpsHost      = "api.example.com"
	httpsNamespace = "team"
	httpsToken     = "private-header-token"
	httpsKey       = "private-query-key"
	httpsTimeout   = 5 * time.Second
)

// Keep the guest's destination at port 443 while the verified TLS server
// listens on an ephemeral loopback port. Both names resolve to the same IP.
type httpsOrigin struct {
	addr  string
	dials atomic.Int32
}

func (*httpsOrigin) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
}

func (o *httpsOrigin) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	o.dials.Add(1)
	if addr != "127.0.0.1:443" {
		return nil, fmt.Errorf("unexpected destination %s", addr)
	}
	return new(net.Dialer).DialContext(ctx, network, o.addr)
}

type httpsProxy struct {
	svc    *Service
	ping   protocol.EgressPingResponse
	roots  *x509.CertPool
	origin *httpsOrigin
	socket string
	audit  string
}

func httpsPolicy(t *testing.T, key types.EgressPublicKey, token string) types.EgressSpec {
	t.Helper()
	bundle := types.SecretBundle{
		Rules: []types.SecretRule{
			{
				Host:   httpsHost,
				Kind:   types.SecretInjectionHeader,
				Header: "Authorization",
				Value:  token,
			},
			{
				Host:        httpsHost,
				Kind:        types.SecretInjectionPlaceholder,
				Placeholder: "GUEST_KEY",
				Value:       httpsKey,
			},
		},
	}
	blob, err := types.SealSecretBundle(key, bundle, []byte(httpsNamespace))
	if err != nil {
		t.Fatal(err)
	}
	return types.EgressSpec{
		AllowedHosts: []string{httpsHost, "other.example.com"},
		SealedBlob:   blob,
	}
}

func httpsBind(t *testing.T, handler http.HandlerFunc) *httpsProxy {
	t.Helper()
	return httpsBindWithTrust(t, handler, true)
}

func httpsBindWithTrust(t *testing.T, handler http.HandlerFunc, trust bool) *httpsProxy {
	t.Helper()
	upstream := httptest.NewTLSServer(handler)
	t.Cleanup(upstream.Close)
	roots := x509.NewCertPool()
	if trust {
		roots.AddCert(upstream.Certificate())
	}
	upstreamTLS := &tls.Config{
		RootCAs: roots,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 {
				return errors.New("upstream certificate was not verified")
			}
			return nil
		},
	}
	dir := t.TempDir()
	p := &httpsProxy{
		origin: &httpsOrigin{
			addr: upstream.Listener.Addr().String(),
		},
		roots:  x509.NewCertPool(),
		socket: dir + "/vm",
		audit:  dir + "/audit",
	}
	svc, err := NewService(Config{
		ControlSocketPath:       dir + "/control",
		KeyDir:                  dir + "/keys",
		AuditLogPath:            p.audit,
		AllowRoot:               true,
		AllowLoopbackForTesting: true,
		Resolver:                p.origin,
		UpstreamDialer:          p.origin,
		UpstreamTLSConfig:       upstreamTLS,
	})
	if err != nil {
		t.Fatal(err)
	}
	p.svc = svc
	t.Cleanup(func() {
		_ = svc.Close()
	})
	p.ping, err = svc.Ping(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !p.roots.AppendCertsFromPEM([]byte(p.ping.CAPEM)) {
		t.Fatal("invalid MITM CA")
	}
	_, err = svc.BindEgress(t.Context(), protocol.BindEgressRequest{
		Namespace:  httpsNamespace,
		SandboxID:  "box",
		InstanceID: "vm",
		Endpoint: protocol.EgressVsockEndpoint{
			SocketPath: p.socket,
			HTTPPort:   protocol.EgressHTTPVsockPort,
			SOCKS5Port: protocol.EgressSOCKS5VsockPort,
		},
		Egress: httpsPolicy(t, p.ping.PublicKey, httpsToken),
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *httpsProxy) httpsDial(t *testing.T, port uint32) net.Conn {
	t.Helper()
	path, err := protocol.VsockListenerPath(p.socket, port)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("unix", path, httpsTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	if err := conn.SetDeadline(time.Now().Add(httpsTimeout)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func httpsSOCKS(t *testing.T, conn net.Conn) {
	t.Helper()
	if _, err := conn.Write([]byte{5, 1, 0}); err != nil {
		t.Fatal(err)
	}
	var method [2]byte
	if _, err := io.ReadFull(conn, method[:]); err != nil || method != [2]byte{5, 0} {
		t.Fatalf("SOCKS negotiation %v, %v", method, err)
	}
	req := append([]byte{5, 1, 0, 3, byte(len(httpsHost))}, httpsHost...)
	if _, err := conn.Write(binary.BigEndian.AppendUint16(req, 443)); err != nil {
		t.Fatal(err)
	}
	var reply [4]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil || reply[0] != 5 || reply[1] != 0 {
		t.Fatalf("SOCKS connect %v, %v", reply, err)
	}
	size := map[byte]int64{
		1: net.IPv4len,
		4: net.IPv6len,
	}[reply[3]]
	if reply[3] == 3 {
		if _, err := io.ReadFull(conn, reply[:1]); err != nil {
			t.Fatal(err)
		}
		size = int64(reply[0])
	}
	if size == 0 {
		t.Fatal("invalid SOCKS bound address")
	}
	if _, err := io.CopyN(io.Discard, conn, size+2); err != nil {
		t.Fatal(err)
	}
}

func (p *httpsProxy) httpsTunnel(t *testing.T, port uint32, sni string) *tls.Conn {
	t.Helper()
	conn := p.httpsDial(t, port)
	if port == protocol.EgressSOCKS5VsockPort {
		httpsSOCKS(t, conn)
	} else {
		if _, err := fmt.Fprintf(conn, "CONNECT %[1]s:443 HTTP/1.1\r\nHost: %[1]s:443\r\n\r\n", httpsHost); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{
			Method: http.MethodConnect,
		})
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("CONNECT returned %d", resp.StatusCode)
		}
	}
	return tls.Client(conn, &tls.Config{
		RootCAs:    p.roots,
		ServerName: sni,
	})
}

func httpsSend(t *testing.T, conn net.Conn, target, host string) {
	t.Helper()
	_, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nAuthorization: guest-auth\r\nCookie: id=guest-cookie\r\n\r\n", target, host)
	if err != nil {
		t.Fatal(err)
	}
}

func (p *httpsProxy) httpsCheckAudit(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(p.audit)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{
		httpsToken,
		httpsKey,
		"guest-auth",
		"guest-cookie",
		"private-path",
		"private-query",
	} {
		if bytes.Contains(data, []byte(value)) {
			t.Error("sensitive request data in audit log")
		}
	}
	var injected bool
	dec := json.NewDecoder(bytes.NewReader(data))
	for dec.More() {
		var rec AuditRecord
		if err := dec.Decode(&rec); err != nil {
			t.Fatal(err)
		}
		if rec.Decision == AuditDecisionInject && rec.Host == httpsHost && rec.InstanceID == "vm" {
			injected = true
		}
	}
	if !injected {
		t.Error("missing injection audit event")
	}
}

func TestHTTPSInjection(t *testing.T) {
	for name, port := range map[string]uint32{
		"CONNECT": protocol.EgressHTTPVsockPort,
		"SOCKS5":  protocol.EgressSOCKS5VsockPort,
	} {
		t.Run(name, func(t *testing.T) {
			p := httpsBind(t, func(w http.ResponseWriter, r *http.Request) {
				if r.TLS.ServerName != httpsHost || r.Host != httpsHost {
					t.Error("upstream authority changed")
				}
				if auth := r.Header.Values("Authorization"); len(auth) != 1 || auth[0] != httpsToken {
					t.Error("authorization was not overwritten")
				}
				if r.URL.Query().Get("key") != httpsKey {
					t.Error("query placeholder was not replaced")
				}
				w.Header().Set("X-Reflection", "prefix-"+httpsKey)
				_, _ = io.WriteString(w, "before "+httpsToken[:7])
				w.(http.Flusher).Flush()
				_, _ = io.WriteString(w, httpsToken[7:]+" after")
			})
			conn := p.httpsTunnel(t, port, httpsHost)
			httpsSend(t, conn, "/private-path?key=GUEST_KEY&tag=private-query", httpsHost)
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("reading upstream response (status %d): %v", resp.StatusCode, err)
			}
			if resp.Header.Get("X-Reflection") != "prefix-"+RedactedMarker || string(body) != "before "+RedactedMarker+" after" {
				t.Error("reflected credentials were not scrubbed intact")
			}
			p.httpsCheckAudit(t)
		})
	}
}

func httpsRejected(t *testing.T, conn net.Conn) {
	t.Helper()
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode < 400 || resp.StatusCode >= 500 {
			t.Fatalf("expected policy denial, got %d", resp.StatusCode)
		}
	} else if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("unexpected response to rejected request: %v", err)
	}
}

func TestHTTPSFronting(t *testing.T) {
	const other = "other.example.com"
	p := httpsBind(t, func(http.ResponseWriter, *http.Request) {
		t.Error("fronted request reached upstream")
	})
	t.Run("SNI", func(t *testing.T) {
		conn := p.httpsTunnel(t, protocol.EgressHTTPVsockPort, other)
		err := conn.Handshake()
		var certErr *tls.CertificateVerificationError
		if err == nil || errors.As(err, &certErr) || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("proxy did not reject mismatched SNI: %v", err)
		}
	})
	for _, tc := range []struct {
		name   string
		target string
		host   string
	}{
		{"host", "/", other},
		{"absolute URI", "https://" + other + "/", httpsHost},
		{"conflicting Host", "https://" + httpsHost + "/", other},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := p.httpsTunnel(t, protocol.EgressHTTPVsockPort, httpsHost)
			httpsSend(t, conn, tc.target, tc.host)
			httpsRejected(t, conn)
		})
	}
}

func TestHTTPSCredentialsRejectPlaintext(t *testing.T) {
	p := httpsBind(t, func(http.ResponseWriter, *http.Request) {
		t.Error("plaintext request reached upstream")
	})
	conn := p.httpsDial(t, protocol.EgressHTTPVsockPort)
	httpsSend(t, conn, "http://"+httpsHost+"/?key=GUEST_KEY", httpsHost)
	httpsRejected(t, conn)
	if p.origin.dials.Load() != 0 {
		t.Error("proxy dialed upstream for a plaintext credential request")
	}
}

func TestHTTPSInvalidInjectionFailsBeforeUpstreamDial(t *testing.T) {
	for _, tc := range []struct {
		name    string
		maxBody int64
		request string
	}{
		{
			name:    "oversized body",
			maxBody: 8,
			request: "POST /upload HTTP/1.1\r\nHost: " + httpsHost + "\r\nContent-Length: 10\r\n\r\n0123456789",
		},
		{
			name:    "expanded placeholder body exceeds limit",
			maxBody: 12,
			request: "POST /upload HTTP/1.1\r\nHost: " + httpsHost + "\r\nContent-Length: 9\r\n\r\nGUEST_KEY",
		},
		{
			name:    "invalid url escape",
			maxBody: DefaultMaxPlaceholderBodyBytes,
			request: "GET /upload?k=%ZZ HTTP/1.1\r\nHost: " + httpsHost + "\r\n\r\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := httpsBind(t, func(http.ResponseWriter, *http.Request) {
				t.Error("invalid injection request reached upstream")
			})
			p.svc.cfg.MaxPlaceholderBodyBytes = tc.maxBody
			conn := p.httpsTunnel(t, protocol.EgressHTTPVsockPort, httpsHost)
			if _, err := io.WriteString(conn, tc.request); err != nil {
				t.Fatal(err)
			}
			httpsRejected(t, conn)
			if p.origin.dials.Load() != 0 {
				t.Fatalf("proxy dialed upstream %d times despite invalid injection", p.origin.dials.Load())
			}
			data, err := os.ReadFile(p.audit)
			if err != nil {
				t.Fatal(err)
			}
			var sawDeny, sawInject bool
			dec := json.NewDecoder(bytes.NewReader(data))
			for dec.More() {
				var rec AuditRecord
				if err := dec.Decode(&rec); err != nil {
					t.Fatal(err)
				}
				if rec.Decision == AuditDecisionDeny && rec.Reason == "invalid_injection" {
					sawDeny = true
				}
				if rec.Decision == AuditDecisionInject {
					sawInject = true
				}
			}
			if !sawDeny || sawInject {
				t.Fatalf("expected only invalid_injection deny audit, sawDeny=%v sawInject=%v log=%s", sawDeny, sawInject, data)
			}
		})
	}
}

func TestHTTPSPlaceholderBodyAndUntrustedUpstream(t *testing.T) {
	t.Run("buffered placeholder body reaches upstream substituted", func(t *testing.T) {
		p := httpsBind(t, func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != "token="+httpsKey {
				t.Errorf("unexpected substituted body %q, %v", body, err)
			}
			_, _ = io.WriteString(w, "ok")
		})
		conn := p.httpsTunnel(t, protocol.EgressHTTPVsockPort, httpsHost)
		raw := "token=GUEST_KEY"
		if _, err := fmt.Fprintf(conn, "POST /submit HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\n\r\n%s", httpsHost, len(raw), raw); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("unexpected status %d", resp.StatusCode)
		}
	})

	t.Run("untrusted upstream TLS fails after inject audit", func(t *testing.T) {
		p := httpsBindWithTrust(t, func(http.ResponseWriter, *http.Request) {
			t.Error("untrusted upstream should not receive injected request")
		}, false)
		conn := p.httpsTunnel(t, protocol.EgressHTTPVsockPort, httpsHost)
		httpsSend(t, conn, "/secret", httpsHost)
		httpsRejected(t, conn)
		if p.origin.dials.Load() != 1 {
			t.Fatalf("expected 1 upstream dial attempt, got %d", p.origin.dials.Load())
		}
		data, err := os.ReadFile(p.audit)
		if err != nil {
			t.Fatal(err)
		}
		var decisions []string
		dec := json.NewDecoder(bytes.NewReader(data))
		for dec.More() {
			var rec AuditRecord
			if err := dec.Decode(&rec); err != nil {
				t.Fatal(err)
			}
			decisions = append(decisions, string(rec.Decision)+":"+rec.Reason)
		}
		want := []string{"inject:", "deny:upstream_tls"}
		if len(decisions) != len(want) || decisions[0] != want[0] || decisions[1] != want[1] {
			t.Fatalf("expected audit sequence %v, got %v", want, decisions)
		}
	})
}
