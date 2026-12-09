package egress

import (
	"fmt"
	"net"
	"os"
	"time"

	"github.com/woxQAQ/silo/internal/unixsock"
)

func (b *activeBinding) listenUnix(path string) (net.Listener, error) {
	opts := unixsock.OwnedOptions{
		ProbeTimeout: 100 * time.Millisecond,
	}
	if recoverStale := b.manager.opts.RecoverStaleSocket; recoverStale != nil {
		opts.RecoverStale = func(p string, info os.FileInfo) bool {
			return recoverStale(b.info, p, info)
		}
	}
	if prepare := b.manager.opts.PrepareSocket; prepare != nil {
		opts.Prepare = func(p string, info os.FileInfo) error {
			return prepare(b.info, p, info)
		}
	}
	ln, err := unixsock.ListenOwned(b.ctx, path, opts)
	if err != nil {
		return nil, fmt.Errorf("egress: cannot bind proxy socket: %w", err)
	}
	return ln, nil
}
