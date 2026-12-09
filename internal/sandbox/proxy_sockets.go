package sandbox

import (
	"context"

	hosttypes "github.com/woxQAQ/silo/internal/host/types"
	"github.com/woxQAQ/silo/internal/store"
)

// ProxySockets verifies the live sandbox authority behind egress socket handoffs.
// It borrows metadata and inspection; inode mutation stays on the anchored socket.
type ProxySockets struct {
	ctx     context.Context
	catalog *Catalog
	backend hosttypes.Backend
}

func NewProxySockets(ctx context.Context, state *store.State, backend hosttypes.Backend) *ProxySockets {
	return &ProxySockets{
		ctx:     ctx,
		catalog: NewCatalog(state.Database(), state.Directory()),
		backend: backend,
	}
}
