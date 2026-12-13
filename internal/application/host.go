package application

import "errors"

// ErrHostUnsupported reports that the local hypervisor backend is unavailable
// on this operating system.
var ErrHostUnsupported = errors.New("host backend unsupported on this platform")

// HostOptions combines the Cloud Hypervisor host runtime parameters with
// standard application options for the production daemon composition root.
type HostOptions struct {
	CloudHypervisor string
	BuildReceipt    string
	CgroupRoot      string
	VMMUID          uint32
	VMMGID          uint32
	IOMax           string
	App             Options
}

// OpenHost wires the production Linux host backend (Cloud Hypervisor + guest
// vsock agent) and opens the application control plane.
func OpenHost(opts HostOptions) (*App, error) {
	return openHost(opts)
}
