package egress

import (
	"bytes"
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

// Registry mutations are serialized with routing and upstream attachment. No
// DNS, audit, TLS or forwarding work holds the registry lock.
type Service struct {
	cfg         Config
	keys        *KeyMaterial
	audit       AuditSink
	auditFailed atomic.Bool
	mu          sync.Mutex
	bindings    map[string]*binding
	closed      bool
	workers     sync.WaitGroup
	shutdown    sync.Once
	closeErr    error
}

type binding struct {
	service   *Service
	id        protocol.EgressBindingSummary
	endpoint  protocol.EgressVsockEndpoint
	listeners [2]*net.UnixListener
	policy    policy
	flows     map[*flow]struct{}
}

// Credentials live in mutable storage while bound. Only the request currently
// being sent needs the string representation used by the HTTP library.
type credential struct {
	rule  types.SecretRule
	value []byte
}

type policy map[string][]credential

func (p policy) wipe() {
	for _, rules := range p {
		for _, c := range rules {
			ZeroBytes(c.value)
		}
		clear(rules)
	}
	clear(p)
}

func (p policy) count() int {
	n := 0
	for _, rules := range p {
		n += len(rules)
	}
	return n
}

func (s *Service) openPolicy(ns string, spec types.EgressSpec) (policy, error) {
	p := make(policy, len(spec.AllowedHosts))
	for _, host := range spec.AllowedHosts {
		p[host] = nil
	}
	if len(spec.SealedBlob) == 0 {
		return p, nil
	}
	bundle, err := types.OpenSecretBundle(s.keys.SealPrivate, spec.SealedBlob, []byte(ns))
	if err != nil {
		return nil, invalidPolicy()
	}
	defer clear(bundle.Rules)
	for _, rule := range bundle.Rules {
		if rule.Kind == types.SecretInjectionHeader && !injectable(rule.Header) {
			p.wipe()
			return nil, invalidPolicy()
		}
		if _, ok := p[rule.Host]; !ok {
			continue
		}
		value := []byte(rule.Value)
		rule.Value = ""
		p[rule.Host] = append(p[rule.Host], credential{
			rule:  rule,
			value: value,
		})
	}
	return p, nil
}

func invalidPolicy() error {
	return types.NewError(types.ErrCodeInvalidInput, "egress", "invalid egress request", nil)
}

func unavailable() error {
	return types.NewError(types.ErrCodeUnavailable, "egress", "egress unavailable", nil)
}

// NewService opens private keys and a synchronous local audit sink before
// accepting any binding.
func NewService(cfg Config) (*Service, error) {
	cfg = cfg.defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	keys, err := LoadOrCreateKeyMaterial(cfg.KeyDir, cfg.LeafCertCacheCap, cfg.LeafCertTTL)
	if err != nil {
		return nil, err
	}
	sink := cfg.AuditSink
	if sink == nil {
		sink, err = OpenFileAuditSink(cfg.AuditLogPath)
		if err != nil {
			return nil, err
		}
	}
	return &Service{
		cfg:      cfg,
		keys:     keys,
		audit:    sink,
		bindings: make(map[string]*binding),
	}, nil
}

func (s *Service) Ping(ctx context.Context) (protocol.EgressPingResponse, error) {
	if err := ctx.Err(); err != nil {
		return protocol.EgressPingResponse{}, err
	}
	health := s.audit.Healthy() && !s.auditFailed.Load()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return protocol.EgressPingResponse{}, unavailable()
	}
	pub := s.keys.SealPublic
	pub.Key = bytes.Clone(pub.Key)
	resp := protocol.EgressPingResponse{
		Ready:        true,
		PublicKey:    pub,
		CAPEM:        s.keys.CA.CAPEM(),
		AuditHealthy: health,
	}
	for _, b := range s.bindings {
		resp.Bindings = append(resp.Bindings, b.id)
	}
	slices.SortFunc(resp.Bindings, func(a, b protocol.EgressBindingSummary) int {
		return strings.Compare(a.InstanceID, b.InstanceID)
	})
	return resp, nil
}

func (s *Service) BindEgress(ctx context.Context, req protocol.BindEgressRequest) (protocol.BindEgressResponse, error) {
	var resp protocol.BindEgressResponse
	ep := req.Endpoint
	if req.Validate() != nil || ep.HTTPPort != protocol.EgressHTTPVsockPort || ep.SOCKS5Port != protocol.EgressSOCKS5VsockPort {
		return resp, invalidPolicy()
	}
	p, err := s.openPolicy(req.Namespace, req.Egress)
	if err != nil {
		return resp, err
	}
	defer func() {
		if !resp.Bound {
			p.wipe()
		}
	}()
	if !s.audit.Healthy() || s.auditFailed.Load() {
		return resp, unavailable()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return resp, err
	}
	if s.closed {
		return resp, unavailable()
	}
	id := protocol.EgressBindingSummary{
		Namespace:  req.Namespace,
		SandboxID:  req.SandboxID,
		InstanceID: req.InstanceID,
	}
	old := s.bindings[id.InstanceID]
	if old != nil && old.id != id {
		return resp, types.NewError(types.ErrCodeConflict, "bind_egress", "instance already bound", nil)
	}
	if old != nil && old.endpoint == ep {
		old.replace(p)
	} else {
		b := &binding{
			service:  s,
			id:       id,
			endpoint: ep,
			policy:   p,
			flows:    make(map[*flow]struct{}),
		}
		if err := b.listen(); err != nil {
			return resp, err
		}
		if old != nil {
			old.stop()
		}
		s.bindings[id.InstanceID] = b
		for i, ln := range b.listeners {
			s.workers.Go(func() {
				b.accept(ln, i == 1)
			})
		}
	}
	resp.Bound = true
	resp.ActiveRules = p.count()
	return resp, nil
}

func (b *binding) listen() error {
	ep := b.endpoint
	for _, other := range b.service.bindings {
		if other.endpoint.SocketPath == ep.SocketPath {
			return types.NewError(types.ErrCodeConflict, "bind_egress", "endpoint already bound", nil)
		}
	}
	for i, port := range []uint32{ep.HTTPPort, ep.SOCKS5Port} {
		path, err := protocol.VsockListenerPath(ep.SocketPath, port)
		if err != nil {
			return invalidPolicy()
		}
		ln, err := listenUnix(path, b.service.cfg.SocketMode)
		if err != nil {
			for _, opened := range b.listeners[:i] {
				_ = opened.Close()
			}
			return unavailable()
		}
		b.listeners[i] = ln
	}
	return nil
}

func (s *Service) UpdateEgress(ctx context.Context, req protocol.UpdateEgressRequest) (protocol.UpdateEgressResponse, error) {
	var resp protocol.UpdateEgressResponse
	if req.Validate() != nil {
		return resp, invalidPolicy()
	}
	p, err := s.openPolicy(req.Namespace, req.Egress)
	if err != nil {
		return resp, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		p.wipe()
		return resp, err
	}
	b := s.bindings[req.InstanceID]
	if b == nil || b.id.Namespace != req.Namespace || b.id.SandboxID != req.SandboxID {
		p.wipe()
		return resp, types.NewError(types.ErrCodeNotFound, "update_egress", "binding not found", nil)
	}
	resp.SeveredFlows = b.replace(p)
	resp.ActiveRules = p.count()
	resp.Updated = true
	return resp, nil
}

// A half-open request without a destination will consult the new policy when
// its header arrives. Dials already in flight have a host and are cancellable.
func (b *binding) replace(next policy) uint64 {
	old := b.policy
	b.policy = next
	var count uint64
	for f := range b.flows {
		if f.host == "" && next != nil {
			continue
		}
		rules, allowed := next[f.host]
		if allowed && slices.EqualFunc(old[f.host], rules, func(a, b credential) bool {
			return a.rule == b.rule && bytes.Equal(a.value, b.value)
		}) {
			continue
		}
		f.stop()
		count++
	}
	old.wipe()
	return count
}

func (b *binding) stop() uint64 {
	delete(b.service.bindings, b.id.InstanceID)
	for _, ln := range b.listeners {
		_ = ln.Close()
	}
	return b.replace(nil)
}

func (s *Service) RevokeEgress(ctx context.Context, req protocol.RevokeEgressRequest) (protocol.RevokeEgressResponse, error) {
	var resp protocol.RevokeEgressResponse
	if req.Validate() != nil {
		return resp, invalidPolicy()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return resp, err
	}
	if b := s.bindings[req.InstanceID]; b != nil && b.id.SandboxID == req.SandboxID {
		resp.SeveredFlows = b.stop()
		resp.Revoked = true
	}
	return resp, nil
}

func (s *Service) Close() error {
	s.shutdown.Do(func() {
		s.mu.Lock()
		s.closed = true
		for _, b := range s.bindings {
			b.stop()
		}
		s.mu.Unlock()
		s.workers.Wait()
		s.closeErr = s.audit.Close()
	})
	return s.closeErr
}
