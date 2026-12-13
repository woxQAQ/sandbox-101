package fake

import (
	"context"
	"sync"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/types"
)

// Egress captures active sandbox egress bindings and host-only secret maps in memory.
type Egress struct {
	Mu       sync.Mutex
	Binds    map[string]map[string]egress.Secret
	Bindings map[string]egress.Binding
	OnEffect func(op string)
	Before   func(op string) error
}

// NewEgress creates a fresh in-memory egress manager double.
func NewEgress() *Egress {
	return &Egress{
		Binds:    map[string]map[string]egress.Secret{},
		Bindings: map[string]egress.Binding{},
	}
}

func (m *Egress) Bind(_ context.Context, target egress.BindingTarget, policy types.Policy, secrets map[string]egress.Secret) error {
	if m.OnEffect != nil {
		m.OnEffect("egress.bind")
	}
	if m.Before != nil {
		if err := m.Before("bind"); err != nil {
			return err
		}
	}
	m.Mu.Lock()
	if m.Binds == nil {
		m.Binds = map[string]map[string]egress.Secret{}
	}
	if m.Bindings == nil {
		m.Bindings = map[string]egress.Binding{}
	}
	m.Binds[target.SandboxID] = secrets
	m.Bindings[target.SandboxID] = egress.Binding{
		SandboxID: target.SandboxID,
		TenantID:  target.TenantID,
		Mode:      policy.Mode,
		VSockPath: target.VSockPath,
		Revision:  target.Revision,
	}
	m.Mu.Unlock()
	return nil
}

func (m *Egress) Binding(id string) (egress.Binding, bool) {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	b, ok := m.Bindings[id]
	return b, ok
}

func (m *Egress) Revoke(id string) error {
	if m.OnEffect != nil {
		m.OnEffect("egress.revoke")
	}
	if m.Before != nil {
		if err := m.Before("revoke"); err != nil {
			return err
		}
	}
	m.Mu.Lock()
	delete(m.Binds, id)
	delete(m.Bindings, id)
	m.Mu.Unlock()
	return nil
}

func (m *Egress) Close() error {
	m.Mu.Lock()
	m.Binds = map[string]map[string]egress.Secret{}
	m.Bindings = map[string]egress.Binding{}
	m.Mu.Unlock()
	return nil
}
