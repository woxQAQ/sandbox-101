package egress

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

const (
	flowTimeout = 3 * time.Second
	flowHost    = "api.example.org"
	flowNS      = "team"
)

type flowAudit struct {
	fail   atomic.Bool
	failed atomic.Int32
}

func (a *flowAudit) Healthy() bool {
	return true
}

func (a *flowAudit) Close() error {
	return nil
}

func (a *flowAudit) WriteSync(r AuditRecord) error {
	if r.Decision == AuditDecisionAllow && a.fail.Load() {
		a.failed.Add(1)
		return syscall.ENOSPC
	}
	return nil
}

type flowNetwork struct {
	dials   atomic.Int32
	pause   atomic.Bool
	pending chan context.Context
}

func (*flowNetwork) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	// Every name shares one IP so DNS cannot accidentally enforce host policy.
	return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
}

func (n *flowNetwork) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	n.dials.Add(1)
	if n.pause.Load() {
		select {
		case n.pending <- ctx:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * flowTimeout):
			return nil, errors.New("pending dial was never canceled")
		}
	}
	return (&net.Dialer{
		Timeout: flowTimeout,
	}).DialContext(ctx, network, addr)
}

type flowFixture struct {
	t        *testing.T
	svc      *Service
	key      types.EgressPublicKey
	socket   string
	upstream *net.TCPListener
	port     uint16
	audit    flowAudit
	network  flowNetwork
}

func flowCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func flowNew(t *testing.T) *flowFixture {
	t.Helper()
	dir := t.TempDir()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{
		IP: net.IPv4(127, 0, 0, 1),
	})
	flowCheck(t, err)
	t.Cleanup(func() {
		_ = ln.Close()
	})
	f := &flowFixture{
		t:        t,
		socket:   filepath.Join(dir, "v"),
		upstream: ln,
		port:     uint16(ln.Addr().(*net.TCPAddr).Port),
		network: flowNetwork{
			pending: make(chan context.Context, 1),
		},
	}
	f.svc, err = NewService(Config{
		ControlSocketPath:       filepath.Join(dir, "control"),
		KeyDir:                  filepath.Join(dir, "keys"),
		AllowRoot:               true,
		AllowLoopbackForTesting: true,
		Resolver:                &f.network,
		UpstreamDialer:          &f.network,
		AuditSink:               &f.audit,
	})
	flowCheck(t, err)
	t.Cleanup(func() {
		if err := f.svc.Close(); err != nil {
			t.Error(err)
		}
	})
	ping, err := f.svc.Ping(t.Context())
	flowCheck(t, err)
	f.key = ping.PublicKey
	return f
}

func (f *flowFixture) flowBind(spec types.EgressSpec) {
	f.t.Helper()
	_, err := f.svc.BindEgress(f.t.Context(), protocol.BindEgressRequest{
		Namespace:  flowNS,
		SandboxID:  "sandbox",
		InstanceID: "instance",
		Egress:     spec,
		Endpoint: protocol.EgressVsockEndpoint{
			SocketPath: f.socket,
			HTTPPort:   protocol.EgressHTTPVsockPort,
			SOCKS5Port: protocol.EgressSOCKS5VsockPort,
		},
	})
	flowCheck(f.t, err)
}

func (f *flowFixture) flowUpdate(spec types.EgressSpec) (protocol.UpdateEgressResponse, error) {
	return f.svc.UpdateEgress(f.t.Context(), protocol.UpdateEgressRequest{
		Namespace:  flowNS,
		SandboxID:  "sandbox",
		InstanceID: "instance",
		Egress:     spec,
	})
}

func (f *flowFixture) flowReplace(spec types.EgressSpec, severed uint64) {
	f.t.Helper()
	resp, err := f.flowUpdate(spec)
	flowCheck(f.t, err)
	if !resp.Updated || resp.SeveredFlows != severed {
		f.t.Fatalf("update returned %+v, want %d severed flows", resp, severed)
	}
}

func (f *flowFixture) flowRevoke(severed uint64) {
	f.t.Helper()
	resp, err := f.svc.RevokeEgress(f.t.Context(), protocol.RevokeEgressRequest{
		SandboxID:  "sandbox",
		InstanceID: "instance",
	})
	flowCheck(f.t, err)
	if resp.SeveredFlows != severed || (severed > 0 && !resp.Revoked) {
		f.t.Fatalf("revoke returned %+v, want %d severed flows", resp, severed)
	}
}

func (f *flowFixture) flowClient(port uint32) net.Conn {
	f.t.Helper()
	path, err := protocol.VsockListenerPath(f.socket, port)
	flowCheck(f.t, err)
	c, err := net.DialTimeout("unix", path, flowTimeout)
	flowCheck(f.t, err)
	f.t.Cleanup(func() {
		_ = c.Close()
	})
	flowCheck(f.t, c.SetDeadline(time.Now().Add(flowTimeout)))
	return c
}

func flowExpect(t *testing.T, r io.Reader, want string) {
	t.Helper()
	buf := make([]byte, len(want))
	_, err := io.ReadFull(r, buf)
	flowCheck(t, err)
	if string(buf) != want {
		t.Fatalf("received %q, want %q", buf, want)
	}
}

func flowDomain(host string) []byte {
	return append([]byte{3, byte(len(host))}, host...)
}

func (f *flowFixture) flowSOCKS(addr []byte) net.Conn {
	f.t.Helper()
	c := f.flowClient(protocol.EgressSOCKS5VsockPort)
	_, err := c.Write([]byte{5, 1, 0})
	flowCheck(f.t, err)
	flowExpect(f.t, c, "\x05\x00")
	req := append([]byte{5, 1, 0}, addr...)
	_, err = c.Write(binary.BigEndian.AppendUint16(req, f.port))
	flowCheck(f.t, err)
	return c
}

func (f *flowFixture) flowCONNECT(host string) net.Conn {
	f.t.Helper()
	c := f.flowClient(protocol.EgressHTTPVsockPort)
	authority := fmt.Sprintf("%s:%d", host, f.port)
	_, err := fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", authority, authority)
	flowCheck(f.t, err)
	return c
}

type flowTunnel struct {
	client   net.Conn
	upstream net.Conn
}

func (f *flowFixture) flowConnected(host string) net.Conn {
	f.t.Helper()
	c := f.flowCONNECT(host)
	resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{
		Method: http.MethodConnect,
	})
	flowCheck(f.t, err)
	if resp.StatusCode != http.StatusOK {
		f.t.Fatalf("CONNECT %s returned %s", host, resp.Status)
	}
	return c
}

func (f *flowFixture) flowSOCKSConnected(host string) net.Conn {
	f.t.Helper()
	c := f.flowSOCKS(flowDomain(host))
	flowExpect(f.t, c, "\x05\x00\x00")
	r := bufio.NewReader(c)
	atyp, err := r.ReadByte()
	flowCheck(f.t, err)
	size := map[byte]byte{
		1: 4,
		4: 16,
	}[atyp]
	if atyp == 3 {
		size, err = r.ReadByte()
		flowCheck(f.t, err)
	}
	if size == 0 {
		f.t.Fatalf("invalid SOCKS bound address type %d or length", atyp)
	}
	_, err = r.Discard(int(size) + 2)
	flowCheck(f.t, err)
	return c
}

func (f *flowFixture) flowOpen(host string, port uint32) flowTunnel {
	f.t.Helper()
	var c net.Conn
	if port == protocol.EgressHTTPVsockPort {
		c = f.flowConnected(host)
	} else {
		c = f.flowSOCKSConnected(host)
	}
	flowCheck(f.t, f.upstream.SetDeadline(time.Now().Add(flowTimeout)))
	peer, err := f.upstream.Accept()
	flowCheck(f.t, err)
	f.t.Cleanup(func() {
		_ = peer.Close()
	})
	flowCheck(f.t, peer.SetDeadline(time.Now().Add(flowTimeout)))
	tunnel := flowTunnel{
		client:   c,
		upstream: peer,
	}
	tunnel.flowExchange(f.t)
	return tunnel
}

func (p flowTunnel) flowExchange(t *testing.T) {
	t.Helper()
	const request, response = "\x00guest\xff\r\n", "\xffupstream\x00"
	_, err := io.WriteString(p.client, request)
	flowCheck(t, err)
	flowExpect(t, p.upstream, request)
	_, err = io.WriteString(p.upstream, response)
	flowCheck(t, err)
	flowExpect(t, p.client, response)
}

func flowClosed(t *testing.T, conns ...net.Conn) {
	t.Helper()
	for _, c := range conns {
		n, err := c.Read(make([]byte, 1))
		if n != 0 || !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("expected closed %v, read %d bytes, err %v", c.RemoteAddr(), n, err)
		}
	}
}

func (f *flowFixture) flowDenied(addr []byte) {
	f.t.Helper()
	before := f.network.dials.Load()
	c := f.flowSOCKS(addr)
	var reply [2]byte
	_, err := io.ReadFull(c, reply[:])
	if err == nil {
		if reply[0] != 5 || reply[1] == 0 {
			f.t.Fatalf("expected SOCKS rejection, got %x", reply)
		}
	} else if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		f.t.Fatal(err)
	}
	if f.network.dials.Load() != before {
		f.t.Fatalf("dialed upstream for rejected SOCKS address %x", addr)
	}
}

func (f *flowFixture) flowDeniedCONNECT(host string) {
	f.t.Helper()
	before := f.network.dials.Load()
	c := f.flowCONNECT(host)
	resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{
		Method: http.MethodConnect,
	})
	if err == nil {
		_ = resp.Body.Close()
		if resp.StatusCode < 400 {
			f.t.Fatalf("CONNECT %s returned %s", host, resp.Status)
		}
	} else if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, syscall.ECONNRESET) {
		f.t.Fatal(err)
	}
	if f.network.dials.Load() != before {
		f.t.Fatalf("dialed upstream for rejected CONNECT %s", host)
	}
}

func TestFlowAuditBeforeDial(t *testing.T) {
	f := flowNew(t)
	f.flowBind(types.EgressSpec{
		AllowedHosts: []string{flowHost},
	})
	f.audit.fail.Store(true)
	f.flowDenied(flowDomain(flowHost))
	if f.audit.failed.Load() == 0 {
		t.Fatal("SOCKS allow audit never attempted")
	}
	before := f.audit.failed.Load()
	f.flowDeniedCONNECT(flowHost)
	if f.audit.failed.Load() == before {
		t.Fatal("CONNECT allow audit never attempted")
	}
	ping, err := f.svc.Ping(t.Context())
	if err != nil || ping.AuditHealthy {
		t.Fatal("audit failure did not reach health probe")
	}
	f.audit.fail.Store(false)
	f.flowOpen(flowHost, protocol.EgressSOCKS5VsockPort)
}

func flowSeal(t *testing.T, key types.EgressPublicKey, ns, value string) []byte {
	t.Helper()
	bundle := types.SecretBundle{
		Rules: []types.SecretRule{
			{
				Host:   flowHost,
				Kind:   types.SecretInjectionHeader,
				Header: "Authorization",
				Value:  value,
			},
		},
	}
	blob, err := types.SealSecretBundle(key, bundle, []byte(ns))
	flowCheck(t, err)
	return blob
}

func TestFlowUpdateSelective(t *testing.T) {
	f := flowNew(t)
	const keep, deny = "keep.example.org", "deny.example.org"
	spec := types.EgressSpec{
		AllowedHosts: []string{flowHost, keep, deny},
		SealedBlob:   flowSeal(t, f.key, flowNS, "original"),
	}
	f.flowBind(spec)
	live := f.flowOpen(keep, protocol.EgressHTTPVsockPort)
	blocked := f.flowOpen(deny, protocol.EgressSOCKS5VsockPort)
	// Credentialed CONNECTs have selected their rules but have not sent TLS bytes.
	first := f.flowConnected(flowHost)
	second := f.flowConnected(flowHost)
	spec.AllowedHosts = []string{keep, flowHost}
	spec.SealedBlob = flowSeal(t, f.key, flowNS, "original")
	f.flowReplace(spec, 1)
	flowClosed(t, blocked.client, blocked.upstream)
	live.flowExchange(t)
	f.flowDenied(flowDomain(deny))

	spec.SealedBlob = flowSeal(t, f.key, flowNS, "rotated")
	f.flowReplace(spec, 2)
	flowClosed(t, first, second)
	live.flowExchange(t)

	rotated := f.flowConnected(flowHost)
	spec.SealedBlob = nil
	f.flowReplace(spec, 1)
	flowClosed(t, rotated)
	live.flowExchange(t)
	f.flowOpen(flowHost, protocol.EgressHTTPVsockPort)
}
