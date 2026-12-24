package egress

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"

	"github.com/woxQAQ/silo/internal/netguard"
	"github.com/woxQAQ/silo/types"
)

var testingLoopbackPolicy = netguard.Policy{
	AllowedPrivateCIDRs: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")},
}

// NormalizeExactHost accepts one optional root dot and ASCII case folding.
func NormalizeExactHost(host string) (string, error) {
	// Unicode case folding can turn non-ASCII input into an allowed host.
	for _, r := range host {
		if r > 127 {
			return "", errors.New("non-ASCII destination host")
		}
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if err := types.ValidateExactHost(host); err != nil {
		return "", err
	}
	return host, nil
}

func dialVerified(ctx context.Context, guard netguard.Guard, host string, port uint16) (net.Conn, error) {
	host, err := NormalizeExactHost(host)
	if err != nil || port == 0 {
		return nil, netguard.ErrInvalidDestination
	}
	return guard.DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(int(port))))
}
