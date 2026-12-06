package dataplane

import (
	"context"

	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
)

// ProxySockets verifies the live sandbox authority behind egress socket handoffs.
// It borrows metadata and inspection; inode mutation stays on the anchored socket.
type ProxySockets struct {
	ctx     context.Context
	catalog *sandbox.Catalog
	backend InstanceInspector
}

func NewProxySockets(ctx context.Context, state *store.State, backend InstanceInspector) *ProxySockets {
	return &ProxySockets{
		ctx:     ctx,
		catalog: sandbox.NewCatalog(state.Database(), state.Directory()),
		backend: backend,
	}
}
