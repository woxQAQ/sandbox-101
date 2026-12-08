package erofs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"

	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/host/storage"
)

// ImportWork carries one import plan and its prepared directory identities
// through explicit staging and materialization effects.
type ImportWork struct {
	StateRoot   string
	OperationID string
	Plan        ImageImportPlan
	Boundary    ImageImportBoundary
}

type (
	ImageLayerProof struct {
		Bytes    int64              `json:"bytes"`
		Entries  int64              `json:"entries"`
		Cache    *ImageCacheWitness `json:"cache,omitempty"`
		Artifact *ImageArtifact     `json:"artifact,omitempty"`
	}
	ImageImportProof struct {
		Manifest       ImageManifest `json:"manifest"`
		ManifestSHA256 string        `json:"manifest_sha256"`
		Synced         bool          `json:"synced"`
	}
)

func (work ImportWork) Stage(ctx context.Context) error {
	state, operation, plan, boundary := work.StateRoot, work.OperationID, work.Plan, work.Boundary
	if err := verifyImageImportBoundary(state, operation, boundary, true); err != nil {
		return err
	}
	stage := func(digest string, limit, exact int64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		source, err := Blob(plan.Options.Layout, digest)
		if err != nil {
			return err
		}
		info, err := os.Lstat(source)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() > limit || (exact >= 0 && info.Size() != exact) {
			return errors.New("OCI blob size or type changed")
		}
		name, err := SHAName(digest)
		if err != nil {
			return err
		}
		target := filepath.Join(boundary.Path, "input", "blobs", "sha256", name)
		if _, err = os.Lstat(target); os.IsNotExist(err) {
			if err = fsutil.CopyFile(source, target, 0o400); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		actual, err := fsutil.DigestFileContext(ctx, target)
		if err != nil {
			return err
		}
		if actual != digest {
			return errors.New("staged OCI digest mismatch")
		}
		return nil
	}
	if err := stage(plan.Options.Digest, 16<<20, -1); err != nil {
		return err
	}
	if err := stage(plan.ConfigDigest, 16<<20, plan.ConfigSize); err != nil {
		return err
	}
	for _, layer := range plan.Layers {
		if plan.Options.Materialization == MergedOCIEROFSLayout || layer.Cached == nil {
			if err := stage(layer.Digest, plan.Options.MaxBytes*2, layer.Size); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (work ImportWork) MaterializeLayer(ctx context.Context, index int, limits LayerLimits) (ImageLayerProof, error) {
	state, operation, plan, boundary := work.StateRoot, work.OperationID, work.Plan, work.Boundary
	var proof ImageLayerProof
	if err := verifyImageImportBoundary(state, operation, boundary, true); err != nil {
		return proof, err
	}
	if index < 0 || index >= len(plan.Layers) {
		return proof, errors.New("invalid layer index")
	}
	layer := plan.Layers[index]
	if plan.Options.Materialization == MergedOCIEROFSLayout {
		n, c, err := ValidateLayer(work.stagedLayerInput(layer), limits)
		if err != nil {
			return proof, err
		}
		return ImageLayerProof{
			Bytes:   n,
			Entries: c,
		}, nil
	}
	cache, err := work.resolveSharedLayerCache(ctx, index, limits)
	if err != nil {
		return proof, err
	}
	if cache.Bytes > limits.MaxBytes || cache.Entries > limits.MaxFiles {
		return proof, errors.New("cached OCI layer exceeds import bounds")
	}
	artifact, err := cache.Artifact(state, index)
	if err != nil {
		return proof, err
	}
	directory := filepath.Join(state, filepath.Dir(artifact.Path))
	witness, err := buildLayerCacheWitness(ctx, directory, cache)
	if err != nil {
		return proof, err
	}
	return ImageLayerProof{
		Bytes:    cache.Bytes,
		Entries:  cache.Entries,
		Cache:    &witness,
		Artifact: &artifact,
	}, nil
}

func (work ImportWork) stagedLayerInput(layer ImageImportLayer) LayerInput {
	return LayerInput{
		Path:      filepath.Join(work.Boundary.Path, "input", "blobs", "sha256", layer.Digest[7:]),
		MediaType: layer.MediaType,
		DiffID:    layer.DiffID,
	}
}

func (work ImportWork) resolveSharedLayerCache(ctx context.Context, index int, limits LayerLimits) (LayerCache, error) {
	state, plan := work.StateRoot, work.Plan
	layer := plan.Layers[index]
	if layer.Cached != nil {
		current, err := loadLayerCache(state, plan.Builder, layer.DiffID)
		if err != nil {
			return LayerCache{}, err
		}
		if !reflect.DeepEqual(current, *layer.Cached) {
			return LayerCache{}, errors.New("frozen cache receipt changed")
		}
		return current, nil
	}
	if prev, repeated := findEarlierDiffID(plan.Layers[:index], layer.DiffID); repeated {
		if prev.Digest != layer.Digest {
			n, c, err := ValidateLayer(work.stagedLayerInput(layer), limits)
			if err != nil {
				return LayerCache{}, err
			}
			current, err := loadLayerCache(state, plan.Builder, layer.DiffID)
			if err != nil {
				return LayerCache{}, err
			}
			if n != current.Bytes || c != current.Entries {
				return LayerCache{}, errors.New("repeated layer cache stats mismatch")
			}
			return current, nil
		}
		return loadLayerCache(state, plan.Builder, layer.DiffID)
	}
	input := work.stagedLayerInput(layer)
	n, c, err := ValidateLayer(input, limits)
	if err != nil {
		return LayerCache{}, err
	}
	return buildSharedLayerCache(ctx, state, LayerCacheRequest{
		Input:   input,
		Builder: plan.Builder,
		Bytes:   n,
		Entries: c,
	})
}

func buildLayerCacheWitness(ctx context.Context, directory string, cache LayerCache) (ImageCacheWitness, error) {
	info, err := os.Lstat(directory)
	if err != nil {
		return ImageCacheWitness{}, err
	}
	witness := ImageCacheWitness{
		Path:      directory,
		Directory: fsutil.IdentityOf(info),
		Cache:     cache,
	}
	info, err = os.Lstat(filepath.Join(directory, "layer.erofs"))
	if err != nil {
		return ImageCacheWitness{}, err
	}
	witness.Data = fsutil.IdentityOf(info)
	witness.PhysicalBytes = info.Size()
	info, err = os.Lstat(filepath.Join(directory, "layer.json"))
	if err != nil {
		return ImageCacheWitness{}, err
	}
	witness.Receipt = fsutil.IdentityOf(info)
	witness.PhysicalBytes += info.Size()
	witness.ReceiptSHA256, err = fsutil.DigestFileContext(ctx, filepath.Join(directory, "layer.json"))
	if err != nil {
		return ImageCacheWitness{}, err
	}
	return witness, nil
}

func (work ImportWork) BuildOutput(ctx context.Context, layers []ImageLayerProof) (ImageImportProof, error) {
	state, operation, plan, boundary := work.StateRoot, work.OperationID, work.Plan, work.Boundary
	var proof ImageImportProof
	if err := verifyImageImportBoundary(state, operation, boundary, true); err != nil {
		return proof, err
	}
	if len(layers) != len(plan.Layers) {
		return proof, errors.New("image layer proof set incomplete")
	}
	output := filepath.Join(boundary.Path, "output")
	var artifacts []ImageArtifact
	for _, layer := range layers {
		if layer.Artifact != nil {
			artifacts = append(artifacts, *layer.Artifact)
		}
	}
	var err error
	if plan.Options.Materialization == MergedOCIEROFSLayout {
		err = materializeMergedOCI(ctx, filepath.Join(boundary.Path, "input"), output, plan.Options.Digest)
	} else {
		err = materializeSharedFsmeta(ctx, FsmetaLayers{
			StateRoot: state,
			Output:    output,
			Artifacts: artifacts,
		}, plan.Builder)
	}
	if err != nil {
		return proof, err
	}
	hashes, err := storage.HashTree(output)
	if err != nil {
		return proof, err
	}
	manifest, err := buildImportManifest(plan, hashes, artifacts)
	if err != nil {
		return proof, err
	}
	if err = fsutil.WriteJSON(filepath.Join(output, "image.json"), manifest); err != nil {
		return proof, err
	}
	if err = storage.SealTree(output); err != nil {
		return proof, err
	}
	if manifest.Layout == MergedOCIEROFSLayout {
		err = manifest.VerifyMergedOCIArtifacts(output)
	} else {
		err = manifest.VerifyLayeredArtifacts(state, output)
	}
	if err != nil {
		return proof, err
	}
	if err = storage.SyncTree(output); err != nil {
		return proof, err
	}
	hash, err := fsutil.DigestFileContext(ctx, filepath.Join(output, "image.json"))
	if err != nil {
		return proof, err
	}
	return ImageImportProof{
		Manifest:       manifest,
		ManifestSHA256: hash,
		Synced:         true,
	}, ctx.Err()
}

func buildImportManifest(plan ImageImportPlan, hashes map[string]string, artifacts []ImageArtifact) (ImageManifest, error) {
	name, err := SHAName(plan.Options.Digest)
	if err != nil {
		return ImageManifest{}, err
	}
	manifest := ImageManifest{
		Format:       2,
		Layout:       LayeredEROFSLayout,
		Digest:       plan.Options.Digest,
		Architecture: runtime.GOARCH,
		Tools:        plan.Tools,
		Builder:      plan.Builder,
		Files:        hashes,
	}
	for _, layer := range plan.Layers {
		manifest.Layers = append(manifest.Layers, layer.Digest)
		manifest.DiffIDs = append(manifest.DiffIDs, layer.DiffID)
	}
	manifest.Artifacts = append([]ImageArtifact{
		{
			Role:      "fsmeta",
			Path:      filepath.Join("images", name, "fsmeta.erofs"),
			SHA256:    hashes["fsmeta.erofs"],
			GuestPath: "/sandbox/ro/fsmeta.erofs",
			Serial:    "sandbox-root",
		},
	}, artifacts...)
	if plan.Options.Materialization == MergedOCIEROFSLayout {
		manifest.Format = 3
		manifest.Layout = MergedOCIEROFSLayout
		manifest.Artifacts = nil
	}
	return manifest, nil
}

func (proof ImageImportProof) Verify(ctx context.Context, state, path string, boundary ImageImportBoundary) error {
	if !proof.Synced || proof.ManifestSHA256 == "" || boundary.Output.Inode == 0 {
		return errors.New("image publication lacks fixed synced proof")
	}
	directory, err := storage.OpenCaptureDir(path)
	if err != nil {
		return err
	}
	info, err := directory.Stat()
	_ = directory.Close()
	if err != nil {
		return err
	}
	if fsutil.IdentityOf(info) != boundary.Output {
		return errors.New("image publication directory replaced")
	}
	hash, err := fsutil.DigestFileContext(ctx, filepath.Join(path, "image.json"))
	if err != nil {
		return err
	}
	if hash != proof.ManifestSHA256 {
		return errors.New("image publication manifest bytes changed")
	}
	if proof.Manifest.Layout == MergedOCIEROFSLayout {
		return proof.Manifest.VerifyMergedOCIArtifacts(path)
	}
	return proof.Manifest.VerifyLayeredArtifacts(state, path)
}

func (proof ImageImportProof) Publish(ctx context.Context, state, operation string, boundary ImageImportBoundary) error {
	if err := verifyImageImportBoundary(state, operation, boundary, false); err != nil {
		return err
	}
	name, err := SHAName(proof.Manifest.Digest)
	if err != nil {
		return err
	}
	parent := filepath.Join(state, "images")
	if err = os.Mkdir(parent, 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	directory, err := storage.OpenCaptureDir(parent)
	if err != nil {
		return err
	}
	_ = directory.Close()
	target := filepath.Join(parent, name)
	if _, err = os.Lstat(target); err == nil {
		if err = proof.Verify(ctx, state, target, boundary); err != nil {
			return err
		}
		return errors.Join(fsutil.SyncDir(parent), fsutil.SyncDir(boundary.Path), ctx.Err())
	} else if !os.IsNotExist(err) {
		return err
	}
	output := filepath.Join(boundary.Path, "output")
	if err = proof.Verify(ctx, state, output, boundary); err != nil {
		return err
	}
	if err = os.Rename(output, target); err != nil {
		return err
	}
	return errors.Join(fsutil.SyncDir(parent), fsutil.SyncDir(boundary.Path), ctx.Err())
}

func findEarlierDiffID(layers []ImageImportLayer, diffID string) (ImageImportLayer, bool) {
	for _, prev := range layers {
		if prev.DiffID == diffID {
			return prev, true
		}
	}
	return ImageImportLayer{}, false
}

// VerifyCacheWitness checks that the landed cache directory and receipt files
// on disk still match the recorded witness metadata.
func VerifyCacheWitness(ctx context.Context, state string, witness ImageCacheWitness) error {
	cache, err := loadLayerCache(state, witness.Cache.Builder, witness.Cache.DiffID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(cache, witness.Cache) {
		return fmt.Errorf("cache receipt changed")
	}
	expected := filepath.Join(state, "layer-cache", cache.Builder[7:], cache.DiffID[7:])
	if witness.Path != expected || witness.PhysicalBytes <= 0 {
		return fmt.Errorf("cache ownership path or charge changed")
	}
	var bytes int64
	for path, identity := range map[string]fsutil.FileIdentity{
		expected:                               witness.Directory,
		filepath.Join(expected, "layer.erofs"): witness.Data,
		filepath.Join(expected, "layer.json"):  witness.Receipt,
	} {
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if fsutil.IdentityOf(info) != identity {
			return fmt.Errorf("cache ownership inode changed")
		}
		if info.Mode().IsRegular() {
			bytes += info.Size()
		}
	}
	if bytes != witness.PhysicalBytes {
		return fmt.Errorf("cache physical size changed")
	}
	hash, err := fsutil.DigestFileContext(ctx, filepath.Join(expected, "layer.json"))
	if err != nil {
		return err
	}
	if hash != witness.ReceiptSHA256 {
		return fmt.Errorf("cache receipt bytes changed")
	}
	return nil
}
