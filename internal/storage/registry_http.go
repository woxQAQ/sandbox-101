package storage

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/woxQAQ/silo/types"
)

const hubRegistry = "registry-1.docker.io"

func registryScheme(c RegistryConfig, host string) string {
	if slices.Contains(c.AllowInsecureHTTPRegistries, host) {
		return "http"
	}
	return "https"
}

func registryEndpoint(ref types.ImageRef) string {
	if ref.Registry == types.DefaultOCIRegistry {
		return hubRegistry
	}
	return ref.Registry
}

func (c RegistryConfig) client(ref types.ImageRef) (*http.Client, error) {
	host := registryEndpoint(ref)
	basic, err := registryBasic(c.AuthFile, host)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Transport: &registryTransport{
			config:     c,
			host:       host,
			basic:      basic,
			repository: ref.Repository,
			public:     registryNetwork(nil),
			private:    registryNetwork(c.AllowedPrivateCIDRs),
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			prev := via[len(via)-1].URL
			if len(via) >= 10 || (prev.Scheme == "https" && req.URL.Scheme != "https") {
				return types.NewError(types.ErrCodeInvalidInput, "registry.redirect", "", nil)
			}
			req.Header.Del("Referer")
			if req.URL.Host != via[0].URL.Host || req.URL.Host != prev.Host {
				req.Header.Del("Authorization")
				req.Header.Del("Cookie")
			}
			return nil
		},
	}, nil
}

func registryBasic(path, host string) (string, error) {
	if path == "" {
		return "", nil
	}
	var config struct {
		Auths map[string]struct {
			Auth string `json:"auth"`
		} `json:"auths"`
	}
	file, err := regular(path)
	if err != nil {
		return "", types.NewError(types.ErrCodeUnavailable, "registry.auth", "", nil)
	}
	defer func() {
		_ = file.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(file, metadataLimit+1))
	if err != nil {
		return "", types.NewError(types.ErrCodeUnavailable, "registry.auth", "", nil)
	}
	if len(data) > metadataLimit || json.Unmarshal(data, &config) != nil {
		return "", types.NewError(types.ErrCodeInvalidInput, "registry.auth", "", nil)
	}
	auth := config.Auths[host].Auth
	if auth == "" {
		return "", nil
	}
	raw, err := base64.StdEncoding.DecodeString(auth)
	if err != nil || !strings.Contains(string(raw), ":") {
		return "", types.NewError(types.ErrCodeInvalidInput, "registry.auth", "", nil)
	}
	return "Basic " + base64.StdEncoding.EncodeToString(raw), nil
}

// Keep separate connection pools because net/http collapses implicit and
// explicit default ports into the same dial address and connection key.
type registryTransport struct {
	config     RegistryConfig
	host       string
	basic      string
	repository string
	public     *http.Transport
	private    *http.Transport
}

func (t *registryTransport) CloseIdleConnections() {
	t.public.CloseIdleConnections()
	t.private.CloseIdleConnections()
}

func (t *registryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	if u.User != nil || u.Hostname() == "" || u.Opaque != "" {
		return nil, invalidRegistry("request")
	}
	if (req.Host != "" && req.Host != u.Host) || (u.Scheme != "https" && u.Scheme != registryScheme(t.config, u.Host)) {
		return nil, types.NewError(types.ErrCodeInvalidInput, "registry.request", "", nil)
	}
	network := t.public
	if slices.Contains(t.config.AllowedPrivateRegistries, u.Host) {
		network = t.private
	}
	// Inject into a clone so net/http cannot copy credentials onto redirects.
	origin := u.Host == t.host
	if origin && t.basic != "" {
		req = req.Clone(req.Context())
		req.Header.Set("Authorization", t.basic)
	}
	resp, err := registryExchange(network, req)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		return resp, err
	}
	if !origin || u.Host != hubRegistry || u.Scheme != "https" || !strings.HasPrefix(strings.ToLower(resp.Header.Get("WWW-Authenticate")), "bearer ") {
		return resp, nil
	}
	_ = resp.Body.Close()
	token, err := t.hubToken(req.Context())
	if err != nil {
		return nil, err
	}
	retry := req.Clone(req.Context())
	retry.Header.Set("Authorization", "Bearer "+token)
	return registryExchange(network, retry)
}

func registryExchange(network http.RoundTripper, req *http.Request) (*http.Response, error) {
	resp, err := network.RoundTrip(req)
	if err == nil {
		return resp, nil
	}
	if domain, ok := types.AsDomainError(err); ok {
		return nil, domain
	}
	return nil, types.NewError(types.ErrCodeUnavailable, "registry.request", "", nil)
}

// The challenge only triggers anonymous authentication. Pin realm, service and
// pull scope locally, without following token redirects or forwarding headers.
func (t *registryTransport) hubToken(ctx context.Context) (string, error) {
	endpoint := "https://auth.docker.io/token?service=registry.docker.io&scope=" + url.QueryEscape("repository:"+t.repository+":pull")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", types.NewError(types.ErrCodeInvalidInput, "registry.token", "", nil)
	}
	resp, err := registryExchange(t.public, req)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return "", types.NewError(types.ErrCodeForbidden, "registry.token", "", nil)
	}
	var result struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&result) != nil {
		return "", types.NewError(types.ErrCodeUnavailable, "registry.token", "", nil)
	}
	if result.Token == "" {
		result.Token = result.AccessToken
	}
	if result.Token == "" {
		return "", types.NewError(types.ErrCodeUnavailable, "registry.token", "", nil)
	}
	return result.Token, nil
}

func registryNetwork(private []netip.Prefix) *http.Transport {
	resolver := &net.Resolver{
		PreferGo:     true,
		StrictErrors: true,
	}
	dialer := &net.Dialer{
		Timeout: 10 * time.Second,
	}
	return &http.Transport{
		MaxResponseHeaderBytes: metadataLimit,
		DisableCompression:     true,
		IdleConnTimeout:        30 * time.Second,
		TLSHandshakeTimeout:    10 * time.Second,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, types.NewError(types.ErrCodeInvalidInput, "registry.dial", "", nil)
			}
			ips, err := resolver.LookupNetIP(ctx, "ip", host)
			if err != nil || len(ips) == 0 {
				return nil, types.NewError(types.ErrCodeUnavailable, "registry.resolve", "", nil)
			}
			// Reject mixed answers before opening any socket. Never resolve again.
			for _, ip := range ips {
				if !registryIPAllowed(ip.Unmap(), private) {
					return nil, types.NewError(types.ErrCodeInvalidInput, "registry.dial", "", nil)
				}
			}
			for _, ip := range ips {
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
				if err == nil {
					return conn, nil
				}
			}
			return nil, types.NewError(types.ErrCodeUnavailable, "registry.dial", "", nil)
		},
	}
}

var registryReserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("168.63.129.16/32"),
	netip.MustParsePrefix("fd00:ec2::254/128"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

var registryGlobalIPv6 = netip.MustParsePrefix("2000::/3")

func registryIPAllowed(ip netip.Addr, private []netip.Prefix) bool {
	if ip.Zone() != "" || slices.ContainsFunc(registryReserved, func(p netip.Prefix) bool {
		return p.Contains(ip)
	}) {
		return false
	}
	if ip.IsPrivate() || ip.IsLoopback() {
		return slices.ContainsFunc(private, func(p netip.Prefix) bool {
			return p.Contains(ip) && (!ip.IsLoopback() || p.Masked().Addr().IsLoopback())
		})
	}
	return ip.IsGlobalUnicast() && (ip.Is4() || registryGlobalIPv6.Contains(ip))
}
