package e2e

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

type imageDescriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

const layerMediaType = "application/vnd.oci.image.layer.v1.tar"

func guestImage(t *testing.T, dir string) string {
	t.Helper()
	parent, err := filepath.Abs(dir)
	must(t, err)
	layout, err := os.MkdirTemp(parent, "oci-")
	must(t, err)
	blobs := filepath.Join(layout, "blobs", "sha256")
	must(t, os.MkdirAll(blobs, 0o700))

	base := imageBlob(t, blobs, layerMediaType, func(w io.Writer) {
		writeDebianRoot(t, w)
	})
	boot := imageBlob(t, blobs, layerMediaType, func(w io.Writer) {
		writeGuestBoot(t, w)
	})
	config := guestConfig(t, blobs, []string{base.Digest, boot.Digest}, "local")
	const manifestType = "application/vnd.oci.image.manifest.v1+json"
	manifest := imageBlob(t, blobs, manifestType, func(w io.Writer) {
		must(t, json.NewEncoder(w).Encode(map[string]any{
			"schemaVersion": 2,
			"mediaType":     manifestType,
			"config":        config,
			"layers":        []imageDescriptor{base, boot},
		}))
	})
	index, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"manifests":     []imageDescriptor{manifest},
	})
	must(t, err)
	must(t, os.WriteFile(filepath.Join(layout, "index.json"), index, 0o600))
	must(t, os.WriteFile(filepath.Join(layout, "oci-layout"), []byte(`{"imageLayoutVersion":"1.0.0"}`), 0o600))
	return layout
}

func guestConfig(t *testing.T, blobs string, diffIDs []string, revision string) imageDescriptor {
	t.Helper()
	return imageBlob(t, blobs, "application/vnd.oci.image.config.v1+json", func(w io.Writer) {
		must(t, json.NewEncoder(w).Encode(map[string]any{
			"architecture": runtime.GOARCH,
			"os":           "linux",
			"config": map[string]any{
				"User":       "1000",
				"WorkingDir": "/workspace",
				"Env": []string{
					"HOME=/home/sandbox",
					"PATH=/usr/local/bin:/usr/bin:/bin",
					"IMAGE_REVISION=" + revision,
				},
			},
			"rootfs": map[string]any{
				"type":     "layers",
				"diff_ids": diffIDs,
			},
		}))
	})
}

func imageBlob(t *testing.T, dir, mediaType string, write func(io.Writer)) imageDescriptor {
	t.Helper()
	f, err := os.CreateTemp(dir, "blob-")
	must(t, err)
	defer f.Close()
	h := sha256.New()
	write(io.MultiWriter(f, h))
	info, err := f.Stat()
	must(t, err)
	digest := fmt.Sprintf("%x", h.Sum(nil))
	must(t, os.Rename(f.Name(), filepath.Join(dir, digest)))
	return imageDescriptor{
		MediaType: mediaType,
		Digest:    "sha256:" + digest,
		Size:      info.Size(),
	}
}

// The local layout packs Debian and an older guest into the first tar.
// Later layers exercise /fixture whiteouts and cross-layer hard links only.
func writeDebianRoot(t *testing.T, w io.Writer) {
	t.Helper()
	base := imageInput(t, "SILO_E2E_BASE")
	var index struct {
		Manifests []imageDescriptor
	}
	must(t, json.Unmarshal(imageRead(t, filepath.Join(base, "index.json")), &index))
	if len(index.Manifests) != 1 {
		t.Fatalf("expected one Debian manifest in %s", base)
	}
	blob := func(d imageDescriptor) string {
		return filepath.Join(base, "blobs", "sha256", strings.TrimPrefix(d.Digest, "sha256:"))
	}
	var manifest struct {
		Layers []imageDescriptor
	}
	must(t, json.Unmarshal(imageRead(t, blob(index.Manifests[0])), &manifest))
	if len(manifest.Layers) == 0 || manifest.Layers[0].MediaType != layerMediaType {
		t.Fatal("expected an uncompressed Debian rootfs as the first layer")
	}
	f, err := os.Open(blob(manifest.Layers[0]))
	must(t, err)
	defer f.Close()
	tr, tw := tar.NewReader(f), tar.NewWriter(w)
	seen := make(map[string]bool)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		must(t, err)
		name := path.Clean(h.Name)
		// Keep the original Debian entries ahead of the duplicate fixture
		// overrides. Storage rejects backslashes in escaped systemd unit names.
		if seen[name] || strings.Contains(name, `\`) || strings.HasPrefix(name, agentUnit+".d/") {
			continue
		}
		seen[name] = true
		var extra string
		switch name {
		case "boot/vmlinux", "boot/initramfs", "usr/local/libexec/sandbox-agent", "usr/local/libexec/fixture-raw-protection",
			"home/sandbox", "workspace", agentUnit, agentWants:
			continue
		case "etc/passwd":
			extra = "sandbox:x:1000:1000:sandbox:/home/sandbox:/bin/bash\n"
		case "etc/group":
			extra = "sandbox:x:1000:\n"
		}
		h.Size += int64(len(extra))
		must(t, tw.WriteHeader(h))
		_, err = io.Copy(tw, tr)
		must(t, err)
		_, err = io.WriteString(tw, extra)
		must(t, err)
	}
	must(t, tw.Close())
}

const (
	agentUnit  = "etc/systemd/system/sandbox-agent.service"
	agentWants = "etc/systemd/system/sysinit.target.wants/sandbox-agent.service"
)

func writeGuestBoot(t *testing.T, w io.Writer) {
	t.Helper()
	tw := tar.NewWriter(w)
	for _, name := range []string{"home/sandbox", "workspace"} {
		must(t, tw.WriteHeader(&tar.Header{
			Name:     name,
			Typeflag: tar.TypeDir,
			Mode:     0o755,
			Uid:      1000,
			Gid:      1000,
		}))
	}
	file := func(name string, mode int64, data []byte) {
		must(t, tw.WriteHeader(&tar.Header{
			Name: name,
			Mode: mode,
			Size: int64(len(data)),
		}))
		_, err := tw.Write(data)
		must(t, err)
	}
	guest := imageInput(t, "SILO_E2E_GUEST")
	file("boot/vmlinux", 0o755, imageRead(t, filepath.Join(imageInput(t, "SILO_E2E_MATERIALS"), "bzImage")))
	file("boot/initramfs", 0o644, imageRead(t, filepath.Join(guest, "initramfs")))
	file("usr/local/libexec/sandbox-agent", 0o755, imageRead(t, filepath.Join(guest, "sandbox-agent")))
	file("usr/bin/fixture", 0o755, imageRead(t, imageInput(t, "SILO_E2E_TOOL")))
	unit := imageRead(t, "../guest/systemd/sandbox-agent.service")
	file(agentUnit, 0o644, unit)
	file(agentUnit+".d/output.conf", 0o644, []byte("[Service]\nStandardOutput=null\nStandardError=null\n"))
	must(t, tw.WriteHeader(&tar.Header{
		Name:     agentWants,
		Typeflag: tar.TypeSymlink,
		Mode:     0o777,
		Linkname: "../sandbox-agent.service",
	}))
	must(t, tw.Close())
}

func imageInput(t *testing.T, key string) string {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		t.Fatalf("%s is required to build the guest image", key)
	}
	return value
}

func imageRead(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(name)
	must(t, err)
	return data
}
