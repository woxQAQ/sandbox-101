package storage

import (
	"cmp"
	"context"
	"errors"
	"math"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/woxQAQ/silo/types"
)

const (
	DefaultMaxMetadataBytes       int64 = metadataLimit
	DefaultMaxCompressedPullBytes int64 = DefaultMaxArchiveBytes
	DefaultRegistryPullTimeout          = 10 * time.Minute
	DefaultRegistryStallWindow          = 30 * time.Second
	DefaultRegistryStallMinBytes  int64 = 64 << 10
)

// RegistryConfig limits remote byte transfers. Only the offline worker decodes layers.
type RegistryConfig struct {
	AllowedRegistries           []string       `json:"allowed_registries,omitempty"`
	AllowedPrivateRegistries    []string       `json:"allowed_private_registries,omitempty"`
	AllowedPrivateCIDRs         []netip.Prefix `json:"allowed_private_cidrs,omitempty"`
	AllowInsecureHTTPRegistries []string       `json:"allow_insecure_http_registries,omitempty"`
	AuthFile                    string         `json:"auth_file,omitempty"`
	MaxMetadataBytes            int64          `json:"max_metadata_bytes,omitempty"`
	MaxCompressedPullBytes      int64          `json:"max_compressed_pull_bytes,omitempty"`
	PullTimeout                 time.Duration  `json:"pull_timeout,omitempty"`
	StallWindow                 time.Duration  `json:"stall_window,omitempty"`
	StallMinBytes               int64          `json:"stall_min_bytes,omitempty"`
}

// ApplyDefaults fills unset transport limits with host defaults.
func (c *RegistryConfig) ApplyDefaults() {
	c.MaxMetadataBytes = cmp.Or(c.MaxMetadataBytes, DefaultMaxMetadataBytes)
	c.MaxCompressedPullBytes = cmp.Or(c.MaxCompressedPullBytes, DefaultMaxCompressedPullBytes)
	c.PullTimeout = cmp.Or(c.PullTimeout, DefaultRegistryPullTimeout)
	c.StallWindow = cmp.Or(c.StallWindow, DefaultRegistryStallWindow)
	c.StallMinBytes = cmp.Or(c.StallMinBytes, DefaultRegistryStallMinBytes)
}

// Validate checks the effective transport bounds and canonical policy entries.
func (c RegistryConfig) Validate() error {
	c.ApplyDefaults()
	if min(c.MaxMetadataBytes, c.MaxCompressedPullBytes, c.StallMinBytes) <= 0 || min(c.PullTimeout, c.StallWindow) <= 0 || max(c.MaxMetadataBytes, c.MaxCompressedPullBytes, c.StallMinBytes) == math.MaxInt64 {
		return errors.New("invalid registry pull bounds")
	}
	if p := c.AuthFile; p != "" {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p || p == "/" || strings.ContainsRune(p, 0) {
			return errors.New("invalid registry auth file path")
		}
	}
	for _, entry := range c.AllowedRegistries {
		if err := types.ValidateRegistryPrefix(entry); err != nil {
			return err
		}
	}
	for _, hosts := range [][]string{c.AllowedPrivateRegistries, c.AllowInsecureHTTPRegistries} {
		for _, host := range hosts {
			if strings.Contains(host, "/") || types.ValidateRegistryPrefix(host) != nil {
				return errors.New("invalid registry host")
			}
		}
	}
	for _, prefix := range c.AllowedPrivateCIDRs {
		if !prefix.IsValid() || prefix.Bits() == 0 || prefix.Masked() != prefix || prefix.Addr().Is4In6() {
			return errors.New("invalid private registry network prefix")
		}
	}
	return nil
}

func (c *RegistryConfig) defaults() error {
	c.ApplyDefaults()
	return c.Validate()
}

func (c RegistryConfig) allows(ref types.ImageRef) bool {
	name := ref.Registry + "/" + ref.Repository
	for _, prefix := range c.AllowedRegistries {
		if name == prefix || strings.HasPrefix(name, prefix+"/") {
			return true
		}
	}
	return len(c.AllowedRegistries) == 0
}

// StagedRegistryLayout carries the selected single-platform manifest and local
// devices to the offline worker. No registry URLs or credentials cross over.
type StagedRegistryLayout struct {
	LayoutDir       string
	ManifestDigest  string
	Arch            string
	PreseededLayers []string
}

type registryPull struct {
	client    *http.Client
	policy    RegistryConfig
	base      string
	dir       string
	remaining int64
}

func invalidRegistry(op string) error {
	return types.NewError(types.ErrCodeInvalidInput, "registry."+op, "", nil)
}

func (m *HostManager) newPull(ref types.ImageRef) (*registryPull, error) {
	policy := m.cfg.Registry
	if !policy.allows(ref) {
		return nil, invalidRegistry("policy")
	}
	client, err := policy.client(ref)
	if err != nil {
		return nil, err
	}
	host := registryEndpoint(ref)
	return &registryPull{
		client:    client,
		policy:    policy,
		base:      registryScheme(policy, host) + "://" + host + "/v2/" + ref.Repository + "/",
		remaining: min(policy.MaxCompressedPullBytes, m.cfg.Unpack.MaxArchiveBytes),
	}, nil
}

func (m *HostManager) ResolveRemoteDigest(ctx context.Context, req ImportImageRequest) (RemoteDigestResolution, error) {
	if req.Kind != ImageSourceRegistry || req.Validate() != nil {
		return RemoteDigestResolution{}, invalidRegistry("source")
	}
	pull, err := m.newPull(req.Ref)
	if err != nil {
		return RemoteDigestResolution{}, err
	}
	defer pull.client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, pull.policy.PullTimeout)
	defer cancel()
	return pull.describe(ctx, req, m)
}

func (m *HostManager) stageRegistryImage(ctx context.Context, req ImportImageRequest, scratch string) (StagedRegistryLayout, error) {
	var result StagedRegistryLayout
	pull, err := m.newPull(req.Ref)
	if err != nil {
		return result, err
	}
	defer pull.client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, pull.policy.PullTimeout)
	defer cancel()
	resolved := req.Resolved
	if resolved == nil {
		r, err := pull.describe(ctx, req, m)
		if err != nil {
			return result, err
		}
		resolved = &r
	}
	v := resolved.verified
	if v == nil || v.manager != m || v.ref != req.Ref.Canonical() {
		return result, invalidRegistry("resolution")
	}
	if resolved.Arch != m.cfg.HostArch || resolved.Digest != v.desc.Digest ||
		(req.ExpectedDigest != "" && req.ExpectedDigest != v.desc.Digest) {
		return result, invalidRegistry("pin")
	}
	pull.remaining = v.remaining
	pull.dir = filepath.Join(scratch, "oci")
	if err := os.MkdirAll(filepath.Join(pull.dir, "blobs/sha256"), 0o700); err != nil {
		return result, err
	}
	if err := pull.writeLayout(v.desc, v.body, v.configDesc, v.config); err != nil {
		return result, err
	}
	result.LayoutDir = pull.dir
	result.ManifestDigest = v.desc.Digest
	result.Arch = resolved.Arch
	for i, layer := range v.layers {
		diff := v.diffIDs[i]
		cached, err := m.preseed(ctx, scratch, diff)
		if err != nil {
			return result, err
		}
		if cached {
			result.PreseededLayers = append(result.PreseededLayers, diff)
		} else if err := pull.layer(ctx, layer); err != nil {
			return result, err
		}
	}
	return result, m.cfg.Unpack.sealLayout(pull.dir)
}

func (m *HostManager) preseed(ctx context.Context, scratch, diff string) (bool, error) {
	path, err := m.layout.LayerPath(diff)
	if err != nil {
		return false, err
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o400 || info.Size() == 0 || info.Size()%layerBlockSize != 0 {
		return false, errors.New("invalid sealed layer")
	}
	// Collection can unlink the source. Once opened, cloneFile holds the inode
	// until the independent device is complete, without locking the image catalog.
	dest := filepath.Join(scratch, filepath.Base(path))
	if _, err = cloneFile(ctx, path, dest); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return true, m.cfg.Unpack.readOnlyInput(dest, 0o440)
}
