//go:build linux

package application

import (
	"errors"

	"github.com/woxQAQ/silo/internal/host/ch"
	"github.com/woxQAQ/silo/internal/host/guest"
)

func openHost(opts HostOptions) (*App, error) {
	backend := ch.NewCloudHypervisor(ch.CloudHypervisorOptions{
		Binary:       opts.CloudHypervisor,
		BuildReceipt: opts.BuildReceipt,
		CgroupRoot:   opts.CgroupRoot,
		UID:          opts.VMMUID,
		GID:          opts.VMMGID,
		IOMax:        opts.IOMax,
	})
	appOpts := opts.App
	appOpts.Backend = backend
	appOpts.Guest = guest.Client{}
	app, err := Open(appOpts)
	if err != nil {
		return nil, errors.Join(err, backend.Close())
	}
	return app, nil
}
