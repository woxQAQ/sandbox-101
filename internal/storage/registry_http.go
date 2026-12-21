package storage

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/netguard"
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
	file, err := openRegistryAuth(path)
	if err != nil {
		return "", err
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
	guard := netguard.Guard{
		Policy: netguard.Policy{
			AllowedPrivateCIDRs: private,
		},
	}
	return &http.Transport{
		MaxResponseHeaderBytes: metadataLimit,
		DisableCompression:     true,
		IdleConnTimeout:        30 * time.Second,
		TLSHandshakeTimeout:    10 * time.Second,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := guard.DialContext(ctx, network, address)
			if err == nil {
				return conn, nil
			}
			switch {
			case errors.Is(err, netguard.ErrInvalidDestination), errors.Is(err, netguard.ErrForbiddenAddress):
				return nil, types.NewError(types.ErrCodeInvalidInput, "registry.dial", "", nil)
			case errors.Is(err, netguard.ErrResolveFailed):
				return nil, types.NewError(types.ErrCodeUnavailable, "registry.resolve", "", nil)
			default:
				return nil, types.NewError(types.ErrCodeUnavailable, "registry.dial", "", nil)
			}
		},
	}
}
