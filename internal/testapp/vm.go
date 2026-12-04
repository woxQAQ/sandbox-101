package testapp

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/loom/erofs"
	"github.com/woxQAQ/haven/internal/loom/storage"
	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
	"github.com/woxQAQ/haven/internal/testfixture"
)

func ColdServiceWithOptions(t *testing.T, options application.Options, factory func(*testfixture.ColdRuntime) loomtypes.Backend) (*application.App, *testfixture.ColdRuntime) {
	t.Helper()
	fault := options.Fault
	backend := testfixture.NewColdRuntime()
	var configured loomtypes.Backend = backend
	if factory != nil {
		configured = factory(backend)
	}
	options.StateDir = filepath.Join(t.TempDir(), "state")
	options.Initialize = true
	options.Backend = configured
	// Explicit capacity is honored so admission tests can exhaust the node
	// budget deterministically; the fixture otherwise keeps a wide default.
	if options.MaxMemoryMiB <= 0 {
		options.MaxMemoryMiB = 8192
	}
	if options.MaxVCPUs <= 0 {
		options.MaxVCPUs = 64
	}
	if options.SafetyBytes == 0 {
		options.SafetyBytes = 1
	}
	service, err := application.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := service.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	manifest := erofs.ImageManifest{
		Format:       1,
		Layout:       "merged-erofs-v1",
		Digest:       testfixture.ColdImage,
		Architecture: runtime.GOARCH,
		Files:        map[string]string{},
	}
	imageDir := filepath.Join(service.State.Directory(), "images", manifest.Digest[7:])
	if err = os.MkdirAll(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"kernel",
		"initramfs",
		"root.erofs",
	} {
		path := filepath.Join(imageDir, name)
		if err = os.WriteFile(path, []byte(name), 0o444); err != nil {
			t.Fatal(err)
		}
		manifest.Files[name], err = storage.DigestFile(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err = storage.WriteJSON(filepath.Join(imageDir, "image.json"), manifest); err != nil {
		t.Fatal(err)
	}
	if _, err = service.State.Database().Exec("INSERT INTO tenants(id,token_hash,max_sandboxes,max_storage_mib) VALUES(?,?,?,?)", "tenant", "fixture-hash", 10, 4096); err != nil {
		t.Fatal(err)
	}
	testfixture.PublishManifest(t, service.State.Database(), manifest)
	service.Options.Fault = fault
	return service, backend
}

// ColdService starts a private App on the cold runtime fixture.
func ColdService(t *testing.T, fault func(string) error) (*application.App, *testfixture.ColdRuntime) {
	t.Helper()
	return ColdServiceWithBackend(t, fault, nil)
}

// ColdServiceWithBackend starts a private App with an optional backend wrapper.
func ColdServiceWithBackend(t *testing.T, fault func(string) error, factory func(*testfixture.ColdRuntime) loomtypes.Backend) (*application.App, *testfixture.ColdRuntime) {
	t.Helper()
	return ColdServiceWithOptions(t, application.Options{
		Fault: fault,
	}, factory)
}
