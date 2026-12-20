package storage

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/types"
)

const metadataLimit = 4 << 20

type descriptor struct {
	MediaType   string            `json:"mediaType,omitempty"`
	Digest      string            `json:"digest"`
	Size        int64             `json:"size"`
	Platform    *ociPlatform      `json:"platform,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}
type manifest struct {
	MediaType     string
	SchemaVersion int
	Config        descriptor
	Layers        []descriptor
}
type imageConfig struct {
	Architecture string
	OS           string
	Config       struct {
		Env        []string
		WorkingDir string
		User       string
	}
	RootFS struct {
		Type    string
		DiffIDs []string `json:"diff_ids"`
	}
}

type unpacker struct {
	ctx        context.Context
	req        UnpackRequest
	source     *os.File
	entries    int
	compressed int64
	expanded   int64
}

// Archive entries are spooled as ordinary files with flat, generated names.
// No archive pathname or link is resolved against the host filesystem.
func archiveName(name string) (string, error) {
	switch name {
	case "oci-layout", "index.json", "manifest.json":
		return name, nil
	}
	id, ok := strings.CutPrefix(name, "blobs/sha256/")
	if !ok || !digestOK("sha256:"+id) {
		return "", errors.New("invalid OCI member")
	}
	return "blob-" + id, nil
}

func (u *unpacker) spool() error {
	info, err := u.source.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > u.req.MaxArchiveBytes {
		return errors.New("invalid archive size")
	}
	input := bufio.NewReader(contextReader{u.ctx, u.source})
	var r io.Reader = input
	if sig, _ := input.Peek(4); len(sig) >= 2 && string(sig[:2]) == "\x1f\x8b" {
		gz, err := gzip.NewReader(input)
		if err != nil {
			return err
		}
		defer func() {
			_ = gz.Close()
		}()
		r = gz
	} else if string(sig) == zstdMagic {
		zs, err := newBoundedZstdDecoder(input, u.req.MaxZstdWindowBytes)
		if err != nil {
			return err
		}
		defer zs.Close()
		r = zs
	}
	limit := &io.LimitedReader{
		R: r,
		N: u.req.MaxArchiveBytes + 1,
	}
	tr := tar.NewReader(limit)
	remaining := u.req.MaxArchiveBytes
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		u.entries--
		if u.entries < 0 || h.Size > remaining {
			return errors.New("OCI archive limit exceeded")
		}
		name := strings.TrimPrefix(strings.TrimSuffix(h.Name, "/"), "./")
		if h.Typeflag == tar.TypeDir && fs.ValidPath(name) {
			continue
		}
		if h.Typeflag != tar.TypeReg {
			return errors.New("invalid OCI member type")
		}
		dest, err := archiveName(name)
		if err != nil {
			return err
		}
		remaining -= h.Size
		if err := spoolFile(dest, tr); err != nil {
			return err
		}
	}
	if _, err = io.Copy(io.Discard, limit); err != nil {
		return err
	}
	if limit.N == 0 {
		return errors.New("OCI archive exceeds byte limit")
	}
	return nil
}

func spoolFile(dest string, r io.Reader) error {
	f, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	return errors.Join(err, f.Close())
}

func (u *unpacker) open(name string) (*os.File, error) {
	if u.req.Kind == ImageSourceArchive {
		flat, err := archiveName(name)
		if err != nil {
			return nil, err
		}
		return regular(flat)
	}
	return openBeneath(u.source, name, unix.O_RDONLY|unix.O_NONBLOCK)
}

func (u *unpacker) input(name string) (*os.File, int64, error) {
	f, err := u.open(name)
	if err != nil {
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > u.compressed {
		_ = f.Close()
		return nil, 0, errors.New("invalid OCI input or byte limit exceeded")
	}
	u.compressed -= info.Size()
	return f, info.Size(), nil
}

func blobPath(d descriptor) (string, error) {
	if !digestOK(d.Digest) || d.Size <= 0 {
		return "", errors.New("invalid blob descriptor")
	}
	return "blobs/sha256/" + strings.TrimPrefix(d.Digest, "sha256:"), nil
}

func (u *unpacker) metadata(name string, d *descriptor, dst any) error {
	var err error
	if d != nil {
		name, err = blobPath(*d)
		if err != nil {
			return err
		}
	}
	f, n, err := u.input(name)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	if n > metadataLimit {
		return errors.New("oversize OCI metadata")
	}
	b, err := io.ReadAll(io.LimitReader(f, n+1))
	if err != nil {
		return err
	}
	if int64(len(b)) != n {
		return errors.New("OCI metadata size changed")
	}
	if d != nil && (d.Size != n || d.Digest != fmt.Sprintf("sha256:%x", sha256.Sum256(b))) {
		return errors.New("OCI metadata digest mismatch")
	}
	return json.Unmarshal(b, dst)
}

func (u *unpacker) describe() (descriptor, manifest, imageConfig, error) {
	var layout struct {
		ImageLayoutVersion string
	}
	var index ociIndex
	var d descriptor
	var m manifest
	var c imageConfig
	if err := u.metadata("oci-layout", nil, &layout); err != nil {
		return d, m, c, err
	}
	if err := u.metadata("index.json", nil, &index); err != nil {
		return d, m, c, err
	}
	if layout.ImageLayoutVersion != "1.0.0" || index.SchemaVersion != 2 {
		return d, m, c, errors.New("unsupported OCI layout")
	}
	d, err := selectPlatformManifest(index.Manifests, u.req.TargetArch, u.req.ExpectedDigest, func(sub descriptor) (ociIndex, error) {
		var nested ociIndex
		err := u.metadata("", &sub, &nested)
		return nested, err
	})
	if err != nil {
		return d, m, c, err
	}
	if err := u.metadata("", &d, &m); err != nil {
		return d, m, c, err
	}
	if err := m.validate(); err != nil {
		return d, m, c, err
	}
	if err := u.metadata("", &m.Config, &c); err != nil {
		return d, m, c, err
	}
	return d, m, c, c.validate(u.req.TargetArch, m)
}

func (m manifest) validate() error {
	if m.SchemaVersion != 2 || len(m.Layers) == 0 || len(m.Layers) > MaxDataLayerDevices {
		return errors.New("invalid OCI layer count or schema")
	}
	if m.MediaType != "" && m.MediaType != MediaTypeOCIManifest && m.MediaType != MediaTypeDockerManifestV2 {
		return errors.New("invalid OCI manifest type")
	}
	if _, err := blobPath(m.Config); err != nil {
		return err
	}
	for _, layer := range m.Layers {
		if _, err := blobPath(layer); err != nil {
			return err
		}
		if layer.encoding() == "" {
			return errors.New("unsupported OCI layer encoding")
		}
	}
	return nil
}

func (d descriptor) encoding() string {
	switch d.MediaType {
	case "application/vnd.oci.image.layer.v1.tar", "application/vnd.docker.image.rootfs.diff.tar":
		return "tar"
	case "application/vnd.oci.image.layer.v1.tar+gzip", "application/vnd.docker.image.rootfs.diff.tar.gzip":
		return "gzip"
	case mediaTypeOCILayerTarZstd, mediaTypeDockerLayerTarZstd:
		return "zstd"
	default:
		return ""
	}
}

func (c imageConfig) validate(targetArch string, m manifest) error {
	if c.OS != "linux" || c.Architecture == "" || (targetArch != "" && c.Architecture != targetArch) {
		return types.NewError(types.ErrCodeIncompatible, "import.platform", "", nil)
	}
	if c.RootFS.Type != "layers" || len(c.RootFS.DiffIDs) != len(m.Layers) {
		return errors.New("invalid image configuration")
	}
	for _, diff := range c.RootFS.DiffIDs {
		if !digestOK(diff) {
			return errors.New("invalid diff ID")
		}
	}
	return nil
}

func (c imageConfig) guest() (types.GuestConfig, error) {
	g := types.GuestConfig{
		Workdir: c.Config.WorkingDir,
		User:    c.Config.User,
		Env:     make(map[string]string),
	}
	for _, pair := range c.Config.Env {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			return g, errors.New("invalid OCI environment")
		}
		g.Env[k] = v
	}
	return g, g.Validate()
}

func (u *unpacker) layer(d descriptor, diff, dest string) error {
	name, err := blobPath(d)
	if err != nil {
		return err
	}
	f, n, err := u.input(name)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	if n != d.Size {
		return errors.New("layer size mismatch")
	}
	raw, plain := sha256.New(), sha256.New()
	src := io.TeeReader(io.LimitReader(contextReader{u.ctx, f}, n+1), raw)
	switch d.encoding() {
	case "tar":
	case "gzip":
		gz, err := gzip.NewReader(src)
		if err != nil {
			return err
		}
		defer func() {
			_ = gz.Close()
		}()
		src = gz
	case "zstd":
		zs, err := newBoundedZstdDecoder(src, u.req.MaxZstdWindowBytes)
		if err != nil {
			return err
		}
		defer zs.Close()
		src = zs
	default:
		return errors.New("unsupported OCI layer encoding")
	}
	limited := &io.LimitedReader{
		R: io.TeeReader(src, plain),
		N: u.expanded + 1,
	}
	if err := writeLayer(limited, dest, &u.entries); err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, limited); err != nil {
		return err
	}
	u.expanded = limited.N - 1
	if u.expanded < 0 || d.Digest != fmt.Sprintf("sha256:%x", raw.Sum(nil)) || diff != fmt.Sprintf("sha256:%x", plain.Sum(nil)) {
		return errors.New("layer limit or checksum mismatch")
	}
	return nil
}

func (u *unpacker) build() (UnpackResponse, error) {
	var out UnpackResponse
	if u.req.Kind == ImageSourceArchive {
		if err := u.spool(); err != nil {
			return out, err
		}
	}
	d, m, c, err := u.describe()
	if err != nil {
		return out, err
	}
	out.Digest = d.Digest
	out.Arch = c.Architecture
	out.DefaultGuest, err = c.guest()
	if err != nil {
		return out, err
	}
	for i, layer := range m.Layers {
		diff := c.RootFS.DiffIDs[i]
		file := diff + ".erofs"
		preseeded := slices.Contains(u.req.PreseededLayers, diff)
		if !preseeded {
			if err := u.layer(layer, diff, file); err != nil {
				return out, err
			}
		}
		out.Layers = append(out.Layers, UnpackLayerOutput{
			Preseeded: preseeded,
			DiffID:    diff,
			TempPath:  file,
		})
	}
	if err := mergeLayers(".", out.Layers); err != nil {
		return out, err
	}
	return out, nil
}
