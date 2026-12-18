package storage

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/woxQAQ/silo/types"
)

// A tag has no trusted size or digest. Every descendant must carry both,
// even when a registry also sends a Docker-Content-Digest response header.
func (p *registryPull) metadata(ctx context.Context, path string, expected descriptor) (descriptor, []byte, error) {
	var buf bytes.Buffer
	if expected.Size > min(p.policy.MaxMetadataBytes, metadataLimit) {
		return descriptor{}, nil, invalidRegistry("metadata")
	}
	d, err := p.transfer(ctx, path, expected, &buf)
	return d, buf.Bytes(), err
}

func (p *registryPull) resolve(ctx context.Context, req ImportImageRequest, arch string) (descriptor, []byte, error) {
	key := cmp.Or(req.Ref.Digest, req.Ref.Tag)
	root, data, err := p.metadata(ctx, "manifests/"+key, descriptor{
		Digest: req.Ref.Digest,
	})
	if err != nil {
		return descriptor{}, nil, err
	}
	var index ociIndex
	if json.Unmarshal(data, &index) != nil || index.SchemaVersion != 2 {
		return descriptor{}, nil, invalidRegistry("schema")
	}
	if index.Manifests == nil && !isIndexMediaType(index.MediaType) {
		root.MediaType = cmp.Or(index.MediaType, MediaTypeOCIManifest)
		return root, data, nil
	}
	if index.MediaType != "" && !isIndexMediaType(index.MediaType) {
		return descriptor{}, nil, invalidRegistry("index")
	}
	selected, err := selectPlatformManifest(index.Manifests, arch, req.ExpectedDigest, func(d descriptor) (ociIndex, error) {
		var nested ociIndex
		if _, err := blobPath(d); err != nil {
			return nested, invalidRegistry("index")
		}
		_, data, err := p.metadata(ctx, "manifests/"+d.Digest, d)
		if err != nil {
			return nested, err
		}
		if json.Unmarshal(data, &nested) != nil {
			return nested, invalidRegistry("index")
		}
		return nested, nil
	})
	if err != nil {
		if _, ok := types.AsDomainError(err); ok {
			return descriptor{}, nil, err
		}
		return descriptor{}, nil, invalidRegistry("index")
	}
	if _, err := blobPath(selected); err != nil {
		return descriptor{}, nil, invalidRegistry("manifest")
	}
	return p.metadata(ctx, "manifests/"+selected.Digest, selected)
}

type verifiedManifest struct {
	manager    *HostManager
	ref        string
	desc       descriptor
	configDesc descriptor
	body       []byte
	config     []byte
	layers     []descriptor
	diffIDs    []string
	remaining  int64
}

func (p *registryPull) describe(ctx context.Context, req ImportImageRequest, manager *HostManager) (RemoteDigestResolution, error) {
	arch := manager.cfg.HostArch
	var m manifest
	var c imageConfig
	d, body, err := p.resolve(ctx, req, arch)
	if err != nil {
		return RemoteDigestResolution{}, err
	}
	if req.ExpectedDigest != "" && req.ExpectedDigest != d.Digest {
		return RemoteDigestResolution{}, invalidRegistry("pin")
	}
	if d.MediaType != MediaTypeOCIManifest && d.MediaType != MediaTypeDockerManifestV2 {
		return RemoteDigestResolution{}, invalidRegistry("media")
	}
	if json.Unmarshal(body, &m) != nil || m.validate() != nil {
		return RemoteDigestResolution{}, invalidRegistry("manifest")
	}
	_, config, err := p.metadata(ctx, "blobs/"+m.Config.Digest, m.Config)
	if err != nil {
		return RemoteDigestResolution{}, err
	}
	if json.Unmarshal(config, &c) != nil {
		return RemoteDigestResolution{}, invalidRegistry("config")
	}
	if err := c.validate(arch, m); err != nil {
		if e, ok := types.AsDomainError(err); ok && e.Code == types.ErrCodeIncompatible {
			return RemoteDigestResolution{}, e
		}
		return RemoteDigestResolution{}, invalidRegistry("config")
	}
	if _, err := c.guest(); err != nil {
		return RemoteDigestResolution{}, invalidRegistry("guest")
	}
	return RemoteDigestResolution{
		Digest: d.Digest,
		Arch:   arch,
		verified: &verifiedManifest{
			manager:    manager,
			ref:        req.Ref.Canonical(),
			desc:       d,
			body:       body,
			config:     config,
			configDesc: m.Config,
			layers:     m.Layers,
			diffIDs:    c.RootFS.DiffIDs,
			remaining:  p.remaining,
		},
	}, nil
}

func (p *registryPull) writeLayout(d descriptor, body []byte, config descriptor, data []byte) error {
	index, err := json.Marshal(ociIndex{
		SchemaVersion: 2,
		Manifests:     []descriptor{d},
	})
	if err != nil {
		return err
	}
	for _, item := range []struct {
		desc  descriptor
		bytes []byte
	}{
		{d, body},
		{config, data},
	} {
		name, err := blobPath(item.desc)
		if err != nil {
			return invalidRegistry("descriptor")
		}
		if err := os.WriteFile(filepath.Join(p.dir, name), item.bytes, 0o600); err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(p.dir, "index.json"), index, 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(p.dir, "oci-layout"), []byte(`{"imageLayoutVersion":"1.0.0"}`), 0o600)
}
