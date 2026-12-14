package fake

import (
	"context"
	"net"
	"sync"

	"github.com/woxQAQ/silo/internal/host"
)

// Guest simulates the in-guest sandbox-agent over in-memory pipes and records
// activations and exec calls for behavioral assertions.
type Guest struct {
	Mu          sync.Mutex
	Activations []host.GuestActivation
	Execs       []string
	OnEffect    func(op string)
	Before      func(op string, resource host.Resource) error
	OnConnect   func(ctx context.Context, resource host.Resource) (net.Conn, error)
	OnForward   func(ctx context.Context, resource host.Resource, port int) (net.Conn, error)
	Peers       []net.Conn
}

func (g *Guest) effect(name string, resource host.Resource) error {
	if g.OnEffect != nil {
		g.OnEffect("guest." + name)
	}
	if g.Before != nil {
		return g.Before(name, resource)
	}
	return nil
}

func (g *Guest) Info(_ context.Context, resource host.Resource) error {
	return g.effect("info", resource)
}

func (g *Guest) Activate(_ context.Context, resource host.Resource, activation host.GuestActivation) error {
	if err := g.effect("activate", resource); err != nil {
		return err
	}
	g.Mu.Lock()
	g.Activations = append(g.Activations, activation)
	g.Mu.Unlock()
	return nil
}

func (g *Guest) PrepareTemplate(_ context.Context, resource host.Resource) error {
	return g.effect("prepare", resource)
}

func (g *Guest) Exec(_ context.Context, resource host.Resource, command string) error {
	if err := g.effect("exec", resource); err != nil {
		return err
	}
	g.Mu.Lock()
	g.Execs = append(g.Execs, command)
	g.Mu.Unlock()
	return nil
}

func (g *Guest) Connect(ctx context.Context, resource host.Resource) (net.Conn, error) {
	if err := g.effect("connect", resource); err != nil {
		return nil, err
	}
	if g.OnConnect != nil {
		return g.OnConnect(ctx, resource)
	}
	one, two := net.Pipe()
	g.Mu.Lock()
	g.Peers = append(g.Peers, two)
	g.Mu.Unlock()
	return one, nil
}

func (g *Guest) Forward(ctx context.Context, resource host.Resource, port int) (net.Conn, error) {
	if g.OnEffect != nil {
		g.OnEffect("guest.forward")
	}
	if g.OnForward != nil {
		return g.OnForward(ctx, resource, port)
	}
	return g.Connect(ctx, resource)
}

func (g *Guest) Close() {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	for _, conn := range g.Peers {
		_ = conn.Close()
	}
}
