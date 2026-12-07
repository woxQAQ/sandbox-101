// Package egress owns per-sandbox, host-side Cloud Hypervisor egress portals.
package egress

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/woxQAQ/silo/internal/limiter"
	"github.com/woxQAQ/silo/types"
)

const (
	defaultDenyAuditRate  = 10.0
	defaultDenyAuditBurst = 100
	maxAuditHostLen       = 253
	maxAuditMethodLen     = 32
)

type closeWriter interface {
	// CloseWrite sends EOF to the peer while leaving the read side open.
	CloseWrite() error
}

var (
	errDenied  = errors.New("egress: destination denied")
	errRevoked = errors.New("egress: binding revoked")
	errClosed  = errors.New("egress: manager closed")
	errAudit   = errors.New("egress: audit persistence failed")
)

// Secret values are never serialized. Hosts are exact names, without wildcards.
// Value is the complete replacement, e.g. "Bearer sk-real".
type Secret struct {
	Value       string   `json:"-"`
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header"`
	Placeholder string   `json:"placeholder,omitempty"`
}

func (Secret) String() string {
	return "egress.Secret{redacted}"
}

func (Secret) GoString() string {
	return "egress.Secret{redacted}"
}

// Binding contains public activation metadata only, never secret material.
type Binding struct {
	SandboxID string `json:"sandbox_id"`
	TenantID  string `json:"tenant_id"`
	Mode      string `json:"mode"`
	VSockPath string `json:"vsock_path"`
	HTTPPath  string `json:"http_path,omitempty"`
	SOCKSPath string `json:"socks_path,omitempty"`
}

type AuditEvent struct {
	Time      time.Time `json:"time"`
	TenantID  string    `json:"tenant_id"`
	SandboxID string    `json:"sandbox_id"`
	Host      string    `json:"host,omitempty"`
	Method    string    `json:"method,omitempty"`
	Action    string    `json:"action"`
	Reason    string    `json:"reason,omitempty"`
}

// Resolver resolves hostnames before egress IP/CIDR filtering.
type Resolver interface {
	// LookupNetIP resolves a hostname for the specified address family before address filtering.
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type Options struct {
	// AuditRecord must synchronously persist the event before returning nil.
	// Errors deny credential injection before modifying headers or dialing.
	// Events contain no URLs, request headers, secret names, values or errors.
	// Callbacks must be concurrency-safe, prompt, and must not reenter Manager.
	AuditRecord func(AuditEvent) error
	Resolver    Resolver
	// DialContext is a trusted host integration hook. It only receives numeric
	// addresses that have passed the guard, and must honor cancellation.
	DialContext func(context.Context, string, string) (net.Conn, error)
	RootCAs     *x509.CertPool
	// AllowPrivateCIDRs permits explicit AllowedCIDRs exemptions for internal
	// unicast ranges. Transition, metadata and non-unicast ranges stay blocked.
	AllowPrivateCIDRs bool
	// BindVerifiedDirect verifies the policy already installed by activation.
	// Success returns teardown bound to that activation and VM instance.
	BindVerifiedDirect func(context.Context, Binding, types.Policy) (func() error, error)
	// RecoverStaleSocket must prove exclusive ownership of the VM runtime
	// directory and that the previous binding is dead. Only refused, unchanged
	// Unix sockets can be recovered; active sockets and regular files cannot.
	// Leave nil unless restart reconciliation can establish that proof.
	RecoverStaleSocket func(Binding, string, os.FileInfo) bool
	// PrepareSocket grants the verified VMM identity access to a new 0600 socket.
	// It must preserve the supplied inode and never follow replacement symlinks.
	// Nil keeps ownership with the process creating the manager.
	PrepareSocket func(Binding, string, os.FileInfo) error
	// Authority supplies a persistent Root + Intermediate CA for TLS MITM.
	// When nil, New generates an ephemeral in-memory Root + Intermediate CA.
	Authority   *SigningAuthority
	DialTimeout time.Duration
	IdleTimeout time.Duration
	// DenyAuditRate caps sustained deny audit events per second per sandbox
	// binding. Zero selects 10 events/second. Inject and allow events are never
	// rate-limited.
	DenyAuditRate float64
	// DenyAuditBurst sets the per-sandbox token bucket burst for deny audit
	// events. Zero selects 100 events.
	DenyAuditBurst int
}

type Manager struct {
	mu                sync.Mutex
	opts              Options
	readHeaderTimeout time.Duration
	authority         *SigningAuthority
	certs             *leafCertCache
	bindings          map[string]*binding
	closed            bool
}

type binding struct {
	info      Binding
	manager   *Manager
	policy    compiledPolicy
	secrets   []credential
	denyAudit *limiter.TokenBucket
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	closed    bool
	conns     map[*trackedConn]struct{}
	inbound   int
	listeners []net.Listener
	server    *http.Server
	transport *http.Transport
	cleanupMu sync.Mutex
	cleanup   func() error
	workers   sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func New(opts Options) (*Manager, error) {
	if opts.Resolver == nil {
		opts.Resolver = net.DefaultResolver
	}
	if opts.DialTimeout == 0 {
		opts.DialTimeout = 10 * time.Second
	}
	if opts.IdleTimeout == 0 {
		opts.IdleTimeout = 90 * time.Second
	}
	if opts.DialTimeout < 0 || opts.IdleTimeout < 0 {
		return nil, errors.New("egress: invalid timeout")
	}
	if opts.DenyAuditRate < 0 || opts.DenyAuditBurst < 0 {
		return nil, errors.New("egress: invalid deny audit rate limit")
	}
	if opts.DenyAuditRate == 0 {
		opts.DenyAuditRate = defaultDenyAuditRate
	}
	if opts.DenyAuditBurst == 0 {
		opts.DenyAuditBurst = defaultDenyAuditBurst
	}
	if opts.DialContext == nil {
		d := &net.Dialer{
			Timeout:   opts.DialTimeout,
			KeepAlive: 30 * time.Second,
		}
		opts.DialContext = d.DialContext
	}
	if opts.RootCAs != nil {
		opts.RootCAs = opts.RootCAs.Clone()
	}
	authority := opts.Authority
	if authority == nil {
		var err error
		authority, err = newEphemeralAuthority()
		if err != nil {
			return nil, err
		}
	} else if authority.rootCert == nil || authority.intermediate.Leaf == nil || authority.intermediate.PrivateKey == nil {
		return nil, errors.New("egress: invalid signing authority")
	}
	return &Manager{
		opts:      opts,
		authority: authority,
		certs:     newLeafCertCache(authority.intermediate),
		bindings:  make(map[string]*binding),
	}, nil
}

// CACertPEM returns only the public Root CA certificate. Install it in the guest
// trust store (or pre-bake it into the base image) before exposing the proxy.
// Private keys never leave Manager.
func (m *Manager) CACertPEM() []byte {
	m.mu.Lock()
	authority := m.authority
	m.mu.Unlock()
	return authority.RootCertPEM()
}

// RotateAuthority replaces the active node Intermediate CA without changing the
// trusted Root CA. Subsequent TLS handshakes mint leaf certificates under the new
// Intermediate CA while live VMs and existing snapshots continue trusting Root CA.
func (m *Manager) RotateAuthority(next *SigningAuthority) error {
	if next == nil || next.rootCert == nil || next.intermediate.Leaf == nil || next.intermediate.PrivateKey == nil {
		return errors.New("egress: invalid signing authority")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errClosed
	}
	if !m.authority.SameRoot(next) {
		return errors.New("egress: intermediate CA rotation requires matching root CA")
	}
	m.authority = next
	m.certs.setCA(next.intermediate)
	return nil
}

// BindingTarget identifies the sandbox, tenant and verified vsock endpoint to
// which one policy and its ephemeral credentials will be bound.
type BindingTarget struct {
	SandboxID string
	TenantID  string
	VSockPath string
}

// Bind opens both relay sockets for proxy mode or verifies the active policy and
// retains its teardown for direct mode. ctx covers binding setup. Call Revoke
// before changing the policy of an existing binding.
func (m *Manager) Bind(ctx context.Context, target BindingTarget, policy types.Policy, secrets map[string]Secret) error {
	sandboxID, tenantID, vsockPath := target.SandboxID, target.TenantID, target.VSockPath
	if sandboxID == "" || tenantID == "" {
		return errors.New("egress: missing identity")
	}
	p, err := compilePolicy(policy, m.opts.AllowPrivateCIDRs)
	if err != nil {
		return err
	}
	creds, err := compileSecrets(secrets)
	if err != nil {
		return err
	}
	if p.mode != "proxy" && len(creds) != 0 {
		return errors.New("egress: credentials require proxy mode")
	}
	if len(creds) != 0 && m.opts.AuditRecord == nil {
		return errors.New("egress: credentials require a host audit sink")
	}
	if p.mode == "direct" && m.opts.BindVerifiedDirect == nil {
		return errors.New("egress: direct policy binding callback required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errClosed
	}
	if _, exists := m.bindings[sandboxID]; exists {
		return errors.New("egress: sandbox already bound")
	}
	bctx, cancel := context.WithCancel(context.Background())
	b := &binding{
		info: Binding{
			SandboxID: sandboxID,
			TenantID:  tenantID,
			Mode:      p.mode,
			VSockPath: vsockPath,
		},
		manager:   m,
		policy:    p,
		secrets:   creds,
		denyAudit: limiter.NewTokenBucket(m.opts.DenyAuditRate, m.opts.DenyAuditBurst),
		ctx:       bctx,
		cancel:    cancel,
		conns:     make(map[*trackedConn]struct{}),
	}
	switch p.mode {
	case "proxy":
		if !filepath.IsAbs(vsockPath) || filepath.Clean(vsockPath) != vsockPath {
			cancel()
			return errors.New("egress: absolute clean vsock path required")
		}
		b.info.HTTPPath, b.info.SOCKSPath = vsockPath+"_2049", vsockPath+"_2050"
		for _, path := range []string{b.info.HTTPPath, b.info.SOCKSPath} {
			ln, err := b.listenUnix(path)
			if err != nil {
				_ = b.close()
				return err
			}
			b.listeners = append(b.listeners, ln)
		}
		b.startHTTP()
		b.startSOCKS()
	case "direct":
		b.cleanup, err = m.opts.BindVerifiedDirect(ctx, b.info, copyPolicy(policy))
		if err != nil {
			_ = b.close()
			return errors.New("egress: direct policy binding failed")
		}
		if b.cleanup == nil {
			_ = b.close()
			return errors.New("egress: direct policy binding requires teardown")
		}
	}
	if err := ctx.Err(); err != nil {
		_ = b.close()
		return err
	}
	m.bindings[sandboxID] = b
	return nil
}

func copyPolicy(p types.Policy) types.Policy {
	p.AllowedHosts = append([]string(nil), p.AllowedHosts...)
	p.AllowedCIDRs = append([]string(nil), p.AllowedCIDRs...)
	return p
}

func (m *Manager) Binding(sandboxID string) (Binding, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.bindings[sandboxID]
	if !ok {
		return Binding{}, false
	}
	return b.info, true
}

// Revoke is idempotent and closes accepted, hijacked and upstream connections.
// Blocking worker drain runs outside Manager.mu so one slow sandbox cannot
// stall concurrent binds or revocations across the node.
func (m *Manager) Revoke(sandboxID string) error {
	m.mu.Lock()
	b := m.bindings[sandboxID]
	if b == nil {
		m.mu.Unlock()
		return nil
	}
	m.mu.Unlock()

	err := b.close()

	m.mu.Lock()
	defer m.mu.Unlock()
	b.cleanupMu.Lock()
	remaining := b.cleanup != nil
	b.cleanupMu.Unlock()
	if m.bindings[sandboxID] == b && !remaining {
		delete(m.bindings, sandboxID)
	}
	return err
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	var errs []error
	for id, b := range m.bindings {
		errs = append(errs, b.close())
		delete(m.bindings, id)
	}
	return errors.Join(errs...)
}

func (b *binding) close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		b.cancel()
		conns := make([]*trackedConn, 0, len(b.conns))
		for c := range b.conns {
			conns = append(conns, c)
		}
		b.mu.Unlock()
		for _, ln := range b.listeners {
			if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				b.closeErr = errors.Join(b.closeErr, errors.New("egress: proxy socket teardown failed"))
			}
		}
		if b.server != nil {
			_ = b.server.Close()
		}
		for _, c := range conns {
			_ = c.Close()
		}
		if b.transport != nil {
			b.transport.CloseIdleConnections()
		}
		b.workers.Wait()
	})
	// Keep a failed direct cleanup available for another Revoke; closing streams
	// is once-only while removing host rules is serialized and retryable.
	b.cleanupMu.Lock()
	defer b.cleanupMu.Unlock()
	if b.cleanup != nil {
		if err := b.cleanup(); err != nil {
			return errors.Join(b.closeErr, errors.New("egress: direct host policy teardown failed"))
		}
		b.cleanup = nil
	}
	return b.closeErr
}

func (b *binding) audit(host, method, action, reason string) error {
	opts := b.manager.opts
	if opts.AuditRecord == nil {
		return nil
	}
	if action == "deny" && b.denyAudit != nil && !b.denyAudit.Allow() {
		return nil
	}
	scrub := func(s string) string {
		for _, c := range b.secrets {
			s = strings.ReplaceAll(s, c.value, "[redacted]")
		}
		return s
	}
	event := AuditEvent{
		Time:      time.Now().UTC(),
		SandboxID: scrub(b.info.SandboxID),
		TenantID:  scrub(b.info.TenantID),
		Host:      clipAuditField(scrub(host), maxAuditHostLen),
		Method:    clipAuditField(scrub(method), maxAuditMethodLen),
		Action:    action,
		Reason:    reason,
	}
	if err := opts.AuditRecord(event); err != nil {
		return errAudit
	}
	return nil
}

func clipAuditField(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// Every accepted and upstream socket remains tracked after HTTP hijacking.
type trackedConn struct {
	net.Conn

	b       *binding
	inbound bool
	once    sync.Once
}

func (c *trackedConn) CloseWrite() error {
	if half, ok := c.Conn.(closeWriter); ok {
		return half.CloseWrite()
	}
	return c.Close()
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.b.mu.Lock()
		delete(c.b.conns, c)
		if c.inbound {
			c.b.inbound--
		}
		c.b.mu.Unlock()
	})
	return err
}

func (b *binding) track(c net.Conn, inbound bool) (*trackedConn, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		_ = c.Close()
		return nil, errRevoked
	}
	if inbound && b.inbound >= b.policy.max {
		_ = c.Close()
		return nil, errors.New("egress: connection limit")
	}
	t := &trackedConn{
		Conn:    c,
		b:       b,
		inbound: inbound,
	}
	b.conns[t] = struct{}{}
	if inbound {
		b.inbound++
	}
	return t, nil
}

// Deadlines are refreshed per I/O, including hijacked MITM and SOCKS streams.
type idleConn struct {
	net.Conn

	timeout       time.Duration
	mu            sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
}

func earlierDeadline(explicit time.Time, timeout time.Duration) time.Time {
	idle := time.Now().Add(timeout)
	if !explicit.IsZero() && explicit.Before(idle) {
		return explicit
	}
	return idle
}

func (c *idleConn) CloseWrite() error {
	if half, ok := c.Conn.(closeWriter); ok {
		return half.CloseWrite()
	}
	return c.Close()
}

func (c *idleConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	_ = c.Conn.SetReadDeadline(earlierDeadline(c.readDeadline, c.timeout))
	c.mu.Unlock()
	return c.Conn.Read(p)
}

func (c *idleConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	_ = c.Conn.SetWriteDeadline(earlierDeadline(c.writeDeadline, c.timeout))
	c.mu.Unlock()
	return c.Conn.Write(p)
}

// Preserve explicit deadlines used by net/http to interrupt background reads
// during Hijack; an idle refresh must never undo that interruption.
func (c *idleConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readDeadline = t
	return c.Conn.SetReadDeadline(earlierDeadline(t, c.timeout))
}

func (c *idleConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeDeadline = t
	return c.Conn.SetWriteDeadline(earlierDeadline(t, c.timeout))
}

func (c *idleConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readDeadline, c.writeDeadline = t, t
	return c.Conn.SetDeadline(earlierDeadline(t, c.timeout))
}

type guardedListener struct {
	net.Listener

	b *binding
}

func (l guardedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		t, err := l.b.track(&idleConn{
			Conn:    c,
			timeout: l.b.manager.opts.IdleTimeout,
		}, true)
		if err == nil {
			return t, nil
		}
		if errors.Is(err, errRevoked) {
			return nil, net.ErrClosed
		}
	}
}

var discardLogger = log.New(io.Discard, "", 0)
