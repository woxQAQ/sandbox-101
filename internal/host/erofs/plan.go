package erofs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	specs "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/storage"
	"github.com/woxQAQ/silo/types"
)

type ImageImportOptions = types.ImageImport
type (
	ImageImportLayer struct {
		Digest    string      `json:"digest"`
		DiffID    string      `json:"diff_id"`
		MediaType string      `json:"media_type"`
		Size      int64       `json:"size"`
		Cached    *LayerCache `json:"cached,omitempty"`
	}
	ImageImportPlan struct {
		Options      ImageImportOptions `json:"options"`
		ConfigDigest string             `json:"config_digest"`
		ConfigSize   int64              `json:"config_size"`
		Tools        map[string]string  `json:"tools"`
		Builder      string             `json:"builder"`
		Layers       []ImageImportLayer `json:"layers"`
	}
)

func NormalizeImageImportOptions(options ImageImportOptions) (ImageImportOptions, error) {
	if options.Materialization == "" {
		options.Materialization = LayeredEROFSLayout
	}
	if options.Materialization != LayeredEROFSLayout && options.Materialization != MergedOCIEROFSLayout {
		return options, errors.New("unknown image materialization")
	}
	if _, err := SHAName(options.Digest); err != nil {
		return options, err
	}
	if options.MaxBytes == 0 {
		options.MaxBytes = 8 << 30
	}
	if options.MaxFiles == 0 {
		options.MaxFiles = 1000000
	}
	if options.MaxBytes <= 0 || options.MaxBytes > 1<<40 || options.MaxFiles <= 0 || options.MaxFiles > 1<<30 {
		return options, errors.New("invalid import bounds")
	}
	source, err := filepath.Abs(options.Layout)
	if err != nil {
		return options, err
	}
	options.Layout = source
	return options, nil
}

func ReadImageImportPlan(ctx context.Context, state string, options ImageImportOptions) (ImageImportPlan, error) {
	var plan ImageImportPlan
	options, err := NormalizeImageImportOptions(options)
	if err != nil {
		return plan, err
	}
	manifest, config, err := readImportManifestAndConfig(options.Layout, options.Digest, 2*options.MaxBytes)
	if err != nil {
		return plan, err
	}
	tools, err := ImageTools(ctx)
	if err != nil {
		return plan, err
	}
	builder := ImageBuilder(tools)
	if options.Materialization == MergedOCIEROFSLayout {
		tools, err = MergedOCITools(ctx, tools)
		if err != nil {
			return plan, err
		}
		builder = MergedOCIBuilder(tools)
	}
	plan = ImageImportPlan{
		Options:      options,
		ConfigDigest: manifest.Config.Digest.String(),
		ConfigSize:   manifest.Config.Size,
		Tools:        tools,
		Builder:      builder,
	}
	layers, err := planImportLayers(state, plan, manifest, config)
	if err != nil {
		return plan, err
	}
	plan.Layers = layers
	return plan, ctx.Err()
}

// ErrLayerBudget indicates that compressed layers exceed the caller's byte budget.
var ErrLayerBudget = errors.New("OCI compressed staging bound exceeded")

// ValidateImageManifest checks every descriptor before fetching any blob or
// opening the materialization toolchain. Subtracting from a bounded budget
// keeps the combined size check safe from integer overflow.
func ValidateImageManifest(manifest specs.Manifest, layerBudget int64) error {
	if manifest.SchemaVersion != 2 || len(manifest.Layers) == 0 || len(manifest.Layers) > MaxImageDataDevices {
		return fmt.Errorf("OCI image requires 1..%d layers", MaxImageDataDevices)
	}
	if manifest.Config.Size <= 0 || manifest.Config.Size > 16<<20 {
		return errors.New("invalid OCI config descriptor size")
	}
	if _, err := SHAName(manifest.Config.Digest.String()); err != nil {
		return err
	}
	for _, layer := range manifest.Layers {
		if layer.Size < 0 || !supportedLayerMedia(layer.MediaType) {
			return errors.New("unsupported OCI layer media or size")
		}
		if layer.Size > layerBudget {
			return ErrLayerBudget
		}
		layerBudget -= layer.Size
		if _, err := SHAName(layer.Digest.String()); err != nil {
			return err
		}
	}
	return nil
}

// ValidateImageConfig checks the platform and layer identities before layer I/O.
func ValidateImageConfig(manifest specs.Manifest, config specs.Image) error {
	if config.OS != "linux" || config.Architecture != runtime.GOARCH || config.RootFS.Type != "layers" || len(config.RootFS.DiffIDs) != len(manifest.Layers) {
		return errors.New("OCI platform/rootfs mismatch")
	}
	for _, diff := range config.RootFS.DiffIDs {
		if _, err := SHAName(diff.String()); err != nil {
			return err
		}
	}
	return nil
}

func readImportManifestAndConfig(source, digest string, layerBudget int64) (specs.Manifest, specs.Image, error) {
	var manifest specs.Manifest
	var config specs.Image
	manifestPath, err := Blob(source, digest)
	if err != nil {
		return manifest, config, err
	}
	info, err := os.Stat(manifestPath)
	if err != nil {
		return manifest, config, err
	}
	if info.Size() > 16<<20 {
		return manifest, config, errors.New("OCI manifest exceeds metadata bound")
	}
	if err = ReadBlobJSON(manifestPath, digest, &manifest); err != nil {
		return manifest, config, err
	}
	if err := ValidateImageManifest(manifest, layerBudget); err != nil {
		return manifest, config, err
	}
	configPath, err := Blob(source, manifest.Config.Digest.String())
	if err != nil {
		return manifest, config, err
	}
	info, err = os.Stat(configPath)
	if err != nil {
		return manifest, config, err
	}
	if info.Size() != manifest.Config.Size {
		return manifest, config, errors.New("OCI config descriptor size mismatch or metadata bound")
	}
	if err = ReadBlobJSON(configPath, manifest.Config.Digest.String(), &config); err != nil {
		return manifest, config, err
	}
	return manifest, config, ValidateImageConfig(manifest, config)
}

func planImportLayers(state string, plan ImageImportPlan, manifest specs.Manifest, config specs.Image) ([]ImageImportLayer, error) {
	var layers []ImageImportLayer
	for index, layer := range manifest.Layers {
		diff := config.RootFS.DiffIDs[index].String()
		entry := ImageImportLayer{
			Digest:    layer.Digest.String(),
			DiffID:    diff,
			MediaType: layer.MediaType,
			Size:      layer.Size,
		}
		if plan.Options.Materialization == LayeredEROFSLayout {
			cache, err := loadLayerCache(state, plan.Builder, diff)
			if err == nil {
				entry.Cached = &cache
			} else if !os.IsNotExist(err) {
				return nil, err
			}
		}
		layers = append(layers, entry)
	}
	return layers, nil
}

type (
	ImageImportBoundary struct {
		Path   string              `json:"path"`
		Work   fsutil.FileIdentity `json:"work"`
		Output fsutil.FileIdentity `json:"output"`
	}
	ImageCacheWitness struct {
		PhysicalBytes int64               `json:"physical_bytes"`
		Path          string              `json:"path"`
		Directory     fsutil.FileIdentity `json:"directory"`
		Data          fsutil.FileIdentity `json:"data"`
		Receipt       fsutil.FileIdentity `json:"receipt"`
		Cache         LayerCache          `json:"cache"`
		ReceiptSHA256 string              `json:"receipt_sha256"`
	}
)

func PrepareImageImport(state, operation string) (ImageImportBoundary, error) {
	var boundary ImageImportBoundary
	if !storage.ValidResourceID(operation, "op-") {
		return boundary, errors.New("invalid import operation")
	}
	parent := filepath.Join(state, "imports")
	if err := os.Mkdir(parent, 0o700); err != nil && !os.IsExist(err) {
		return boundary, err
	}
	directory, err := storage.OpenCaptureDir(parent)
	if err != nil {
		return boundary, err
	}
	_ = directory.Close()
	work := filepath.Join(parent, operation)
	if err = os.Mkdir(work, 0o700); err != nil {
		return boundary, fmt.Errorf("import work cannot be adopted without preparation receipt: %v", err)
	}
	boundary.Path = work
	info, err := os.Lstat(work)
	if err != nil {
		return boundary, err
	}
	boundary.Work = fsutil.IdentityOf(info)
	for _, relative := range []string{"input", "input/blobs", "input/blobs/sha256", "output"} {
		if err = os.Mkdir(filepath.Join(work, relative), 0o700); err != nil {
			return boundary, err
		}
	}
	info, err = os.Lstat(filepath.Join(work, "output"))
	if err != nil {
		return boundary, err
	}
	boundary.Output = fsutil.IdentityOf(info)
	if err = fsutil.SyncDir(work); err != nil {
		return boundary, err
	}
	return boundary, fsutil.SyncDir(parent)
}

func verifyImageImportBoundary(state, operation string, boundary ImageImportBoundary, output bool) error {
	if boundary.Path != filepath.Join(state, "imports", operation) || !storage.ValidResourceID(operation, "op-") {
		return errors.New("import boundary path changed")
	}
	for path, want := range map[string]fsutil.FileIdentity{
		boundary.Path: boundary.Work,
	} {
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || fsutil.IdentityOf(info) != want {
			return fmt.Errorf("import work identity changed")
		}
	}
	if output {
		info, err := os.Lstat(filepath.Join(boundary.Path, "output"))
		if err != nil {
			return err
		}
		if !info.IsDir() || fsutil.IdentityOf(info) != boundary.Output {
			return fmt.Errorf("import output identity changed")
		}
	}
	return nil
}
