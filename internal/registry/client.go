// Package registry isolates the external OCI registry pull driver (ORAS),
// public-HTTPS + netguard dial enforcement, and slow-drip transfer monitoring
// behind a narrow per-pull repository client.
package registry

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"syscall"
	"time"

	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"

	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/netguard"
)

// DefaultMaxMetadataBytes bounds OCI manifest and index metadata fetched from a remote registry.
const DefaultMaxMetadataBytes int64 = 16 << 20

// ErrDenied reports that a registry destination violated the public-HTTPS policy.
// net/http wraps policy refusals and connection failures alike in *url.Error.
var ErrDenied = errors.New("registry destination requires public HTTPS")

// Options configures a remote OCI registry Client.
type Options struct {
	// Transport overrides the HTTP round-tripper used for registry requests.
	// When nil, Client enforces public HTTPS via PublicHTTPS(nil).
	Transport http.RoundTripper
	// BodyWindow sets the sliding-window interval for minimum transfer progress.
	// Nonpositive values default to DefaultBodyWindow.
	BodyWindow time.Duration
	// MaxMetadataBytes caps manifest and index response sizes.
	// Nonpositive values default to DefaultMaxMetadataBytes.
	MaxMetadataBytes int64
}

// Client opens isolated per-pull OCI repository sessions backed by ORAS.
type Client struct {
	transport        http.RoundTripper
	bodyWindow       time.Duration
	maxMetadataBytes int64
}

// NewClient builds a registry driver with public-HTTPS and slow-drip defaults.
func NewClient(opts Options) *Client {
	transport := opts.Transport
	if transport == nil {
		transport = PublicHTTPS(nil)
	}
	bodyWindow := opts.BodyWindow
	if bodyWindow <= 0 {
		bodyWindow = DefaultBodyWindow
	}
	maxMeta := opts.MaxMetadataBytes
	if maxMeta <= 0 {
		maxMeta = DefaultMaxMetadataBytes
	}
	return &Client{
		transport:        transport,
		bodyWindow:       bodyWindow,
		maxMetadataBytes: maxMeta,
	}
}

// Repository fetches OCI manifests and blobs from one remote repository using
// an isolated anonymous auth token cache.
type Repository struct {
	repo *remote.Repository
}

// Open prepares an isolated repository handle for a single pull operation.
func (c *Client) Open(name string) (*Repository, error) {
	repo, err := remote.NewRepository(name)
	if err != nil {
		return nil, err
	}
	repo.Client = &auth.Client{
		Client: &http.Client{
			Transport: progressTransport{
				base:   c.transport,
				window: c.bodyWindow,
			},
		},
		Cache: auth.NewCache(),
	}
	repo.MaxMetadataBytes = c.maxMetadataBytes
	return &Repository{
		repo: repo,
	}, nil
}

// FetchReference resolves and opens a manifest or index by full reference string.
func (r *Repository) FetchReference(ctx context.Context, reference string) (v1.Descriptor, io.ReadCloser, error) {
	desc, body, err := r.repo.FetchReference(ctx, reference)
	if err != nil {
		return v1.Descriptor{}, nil, classifyError(err)
	}
	return desc, body, nil
}

// FetchManifest opens a nested manifest or index descriptor from the repository.
func (r *Repository) FetchManifest(ctx context.Context, desc v1.Descriptor) (io.ReadCloser, error) {
	body, err := r.repo.Fetch(ctx, desc)
	if err != nil {
		return nil, classifyError(err)
	}
	return body, nil
}

// FetchBlob opens a content-addressed config or layer blob from the repository.
func (r *Repository) FetchBlob(ctx context.Context, desc v1.Descriptor) (io.ReadCloser, error) {
	body, err := r.repo.Blobs().Fetch(ctx, desc)
	if err != nil {
		return nil, classifyError(err)
	}
	return body, nil
}

func classifyError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrDenied) {
		return err
	}
	if errors.Is(err, errdef.ErrNotFound) {
		return errs.Mark(err, os.ErrNotExist, "registry.not_found")
	}
	var network *url.Error
	var response *errcode.ErrorResponse
	interrupted := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	remoteBusy := errors.As(err, &response) && (response.StatusCode == 429 || response.StatusCode >= 500)
	if interrupted || remoteBusy || errors.Is(err, ErrStalled) || errors.As(err, &network) {
		return errs.Temporary(err, "registry.fetch")
	}
	return err
}

// Check each numeric target after DNS resolution and before connect, including
// token realms and redirects.
func dialRegistry(ctx context.Context, network, address string) (net.Conn, error) {
	dialer := net.Dialer{
		Timeout: 15 * time.Second,
	}
	dialer.Control = func(_, resolved string, _ syscall.RawConn) error {
		addr, err := netip.ParseAddrPort(resolved)
		if err != nil {
			return err
		}
		if err := (netguard.Policy{}).CheckIP(addr.Addr()); err != nil {
			return errors.Join(ErrDenied, err)
		}
		return nil
	}
	return dialer.DialContext(ctx, network, address)
}

var defaultTransport = &http.Transport{
	DialContext:           dialRegistry,
	TLSHandshakeTimeout:   15 * time.Second,
	ResponseHeaderTimeout: 30 * time.Second,
	IdleConnTimeout:       90 * time.Second,
	DisableCompression:    true,
}

// PublicHTTPS wraps base (or the default netguard-enforced transport when base
// is nil) and rejects non-HTTPS schemes or URLs carrying userinfo.
func PublicHTTPS(base *http.Transport) http.RoundTripper {
	if base == nil {
		base = defaultTransport
	}
	return publicHTTPS{
		transport: base,
	}
}

type publicHTTPS struct {
	transport *http.Transport
}

func (t publicHTTPS) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" || req.URL.User != nil {
		return nil, ErrDenied
	}
	return t.transport.RoundTrip(req)
}
