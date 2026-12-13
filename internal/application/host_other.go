//go:build !linux

package application

func openHost(_ HostOptions) (*App, error) {
	return nil, ErrHostUnsupported
}
