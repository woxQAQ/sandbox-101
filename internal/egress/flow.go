package egress

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/woxQAQ/silo/internal/netguard"
	"github.com/woxQAQ/silo/types"
)

// Both raw sockets belong to the registry until the last forwarding goroutine
// exits. Closing them interrupts TLS handshakes, stalled reads and blocked writes.
type flow struct {
	binding  *binding
	ctx      context.Context
	cancel   context.CancelFunc
	client   *net.UnixConn
	upstream net.Conn
	host     string
}

type destination struct {
	host     string
	port     uint16
	protocol AuditProtocol
}

func (b *binding) accept(ln *net.UnixListener, socks bool) {
	s := b.service
	for {
		client, err := ln.AcceptUnix()
		if err != nil {
			return
		}
		s.mu.Lock()
		if b.policy == nil {
			s.mu.Unlock()
			_ = client.Close()
			return
		}
		ctx, cancel := context.WithCancel(context.Background())
		f := &flow{
			binding: b,
			ctx:     ctx,
			cancel:  cancel,
			client:  client,
		}
		b.flows[f] = struct{}{}
		s.workers.Go(func() {
			defer func() {
				s.mu.Lock()
				f.stop()
				s.mu.Unlock()
			}()
			f.serve(socks)
		})
		s.mu.Unlock()
	}
}

// Called only under Service.mu. Remove before counting so a later update
// cannot count this stream again while its goroutine is returning.
func (f *flow) stop() {
	if f.ctx.Err() != nil {
		return
	}
	delete(f.binding.flows, f)
	f.cancel()
	_ = f.client.Close()
	if f.upstream != nil {
		_ = f.upstream.Close()
	}
}

func (f *flow) route(host string) (allowed, inject bool) {
	s := f.binding.service
	s.mu.Lock()
	defer s.mu.Unlock()
	rules, ok := f.binding.policy[host]
	if !ok || f.ctx.Err() != nil {
		return false, false
	}
	f.host = host
	return true, len(rules) > 0
}

type dialAudit struct {
	decision        AuditDecision
	injectedHeaders []string
	ruleCount       int
}

func (f *flow) writeAudit(rec AuditRecord) error {
	b := f.binding
	rec.Timestamp = time.Now().UTC()
	rec.Namespace = b.id.Namespace
	rec.SandboxID = b.id.SandboxID
	rec.InstanceID = b.id.InstanceID
	if err := f.ctx.Err(); err != nil {
		return err
	}
	err := b.service.audit.WriteSync(rec)
	b.service.auditFailed.Store(err != nil)
	return err
}

func (f *flow) audit(d destination, decision AuditDecision, reason string) error {
	return f.writeAudit(AuditRecord{
		Protocol: d.protocol,
		Host:     d.host,
		Port:     d.port,
		Decision: decision,
		Reason:   reason,
	})
}

func (f *flow) dial(d destination, meta dialAudit) (net.Conn, error) {
	s := f.binding.service
	ctx, cancel := context.WithTimeout(f.ctx, DefaultDialTimeout)
	defer cancel()
	audited := false
	var policy netguard.Policy
	if s.cfg.AllowLoopbackForTesting {
		policy = testingLoopbackPolicy
	}
	guard := netguard.Guard{
		Resolver: s.cfg.Resolver,
		Dialer:   s.cfg.UpstreamDialer,
		Policy:   policy,
		BeforeDial: func() error {
			audited = true
			return f.writeAudit(AuditRecord{
				Protocol:        d.protocol,
				Host:            d.host,
				Port:            d.port,
				Decision:        meta.decision,
				InjectedHeaders: meta.injectedHeaders,
				RuleCount:       meta.ruleCount,
			})
		},
	}
	conn, err := dialVerified(ctx, guard, d.host, d.port)
	if err != nil {
		if !audited {
			_ = f.audit(d, AuditDecisionDeny, "destination_rejected")
		}
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	f.upstream = conn
	return conn, nil
}

func (f *flow) serve(socks bool) {
	_ = f.client.SetDeadline(time.Now().Add(30 * time.Second))
	reader := bufio.NewReaderSize(f.client, 64<<10)
	var d destination
	var req *http.Request
	var err error
	if socks {
		d, err = readSOCKS(reader, f.client)
	} else {
		d, req, err = readProxyRequest(reader)
	}
	if err != nil {
		_ = f.audit(d, AuditDecisionDeny, "invalid_request")
		reject(f.client, socks)
		return
	}
	allowed, inject := f.route(d.host)
	if !allowed || inject && d.protocol == AuditProtocolHTTP {
		_ = f.audit(d, AuditDecisionDeny, "policy_denied")
		reject(f.client, socks)
		return
	}
	if inject {
		if acceptTunnel(f.client, socks) != nil {
			return
		}
		f.intercept(reader, d)
		return
	}
	upstream, err := f.dial(d, dialAudit{
		decision: AuditDecisionAllow,
	})
	if err != nil {
		reject(f.client, socks)
		return
	}
	_ = f.client.SetDeadline(time.Time{})
	if d.protocol == AuditProtocolHTTP {
		stripHopHeaders(req.Header)
		_ = forwardHTTP(f.client, upstream, req, nil)
		return
	}
	if acceptTunnel(f.client, socks) != nil {
		return
	}
	f.relay(reader, upstream)
}

func (f *flow) relay(reader *bufio.Reader, upstream net.Conn) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, err := io.Copy(upstream, reader)
		if c, ok := upstream.(interface{ CloseWrite() error }); ok && err == nil {
			_ = c.CloseWrite()
		} else {
			_ = upstream.Close()
		}
	}()
	_, err := io.Copy(f.client, upstream)
	if err != nil {
		_ = f.client.Close()
		_ = upstream.Close()
	} else {
		_ = f.client.CloseWrite()
	}
	<-done
}

func (f *flow) requestRuleSpecs() ([]ruleSpec, error) {
	b := f.binding
	b.service.mu.Lock()
	defer b.service.mu.Unlock()
	creds := b.policy[f.host]
	if f.ctx.Err() != nil || len(creds) == 0 {
		return nil, errors.New("credentials revoked")
	}
	specs := make([]ruleSpec, len(creds))
	for i, c := range creds {
		specs[i] = ruleSpec{
			host:        c.rule.Host,
			kind:        c.rule.Kind,
			header:      c.rule.Header,
			placeholder: c.rule.Placeholder,
			valueLen:    len(c.value),
		}
	}
	return specs, nil
}

func (f *flow) requestRules() ([]types.SecretRule, error) {
	b := f.binding
	b.service.mu.Lock()
	defer b.service.mu.Unlock()
	creds := b.policy[f.host]
	if f.ctx.Err() != nil || len(creds) == 0 {
		return nil, errors.New("credentials revoked")
	}
	rules := make([]types.SecretRule, len(creds))
	for i, c := range creds {
		rules[i] = c.rule
		rules[i].Value = string(c.value)
	}
	return rules, nil
}
