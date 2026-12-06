package fake

import (
	"context"
	"sync"

	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/types"
)

// Egress captures active sandbox egress bindings and host-only secret maps in memory.
type Egress struct {
	Mu     sync.Mutex
	Binds  map[string]map[string]egress.Secret
	Before func(op string) error
}

// NewEgress creates a fresh in-memory egress manager double.
func NewEgress() *Egress {
	return &Egress{
		Binds: map[string]map[string]egress.Secret{},
	}
}

func (m *Egress) Bind(_ context.Context, target egress.BindingTarget, _ types.Policy, secrets map[string]egress.Secret) error {
	if m.Before != nil {
		if err := m.Before("bind"); err != nil {
			return err
		}
	}
	m.Mu.Lock()
	if m.Binds == nil {
		m.Binds = map[string]map[string]egress.Secret{}
	}
	m.Binds[target.SandboxID] = secrets
	m.Mu.Unlock()
	return nil
}

func (m *Egress) Revoke(id string) error {
	if m.Before != nil {
		if err := m.Before("revoke"); err != nil {
			return err
		}
	}
	m.Mu.Lock()
	delete(m.Binds, id)
	m.Mu.Unlock()
	return nil
}

func (m *Egress) Close() error {
	m.Mu.Lock()
	m.Binds = map[string]map[string]egress.Secret{}
	m.Mu.Unlock()
	return nil
}
