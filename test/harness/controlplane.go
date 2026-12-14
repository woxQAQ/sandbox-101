package harness

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/woxQAQ/silo/internal/api"
	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/host/erofs"
	"github.com/woxQAQ/silo/internal/image"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store/sqlite"
	"github.com/woxQAQ/silo/test/fake"
	"github.com/woxQAQ/silo/test/oci"
	"github.com/woxQAQ/silo/types"
)

const (
	// RootToken is the administrator bearer token wired by OpenControlPlane.
	RootToken = "test-root-token-0123456789abcdef"
	// TenantToken is the bearer token for the seeded default "tenant" account.
	TenantToken = "test-tenant-token-0123456789abcdef"
)

// DefaultImage and DefaultShape are standard inputs seeded by OpenControlPlane.
var (
	DefaultImage = "sha256:" + strings.Repeat("a", 64)
	DefaultShape = types.Shape{
		VCPUs:     1,
		MemoryMiB: 128,
		DiskMiB:   64,
	}
)

// ShapePtr returns a pointer to a caller-owned copy of shape, for request
// literals whose shape is optional.
func ShapePtr(shape types.Shape) *types.Shape {
	return &shape
}

// ControlPlane drives an in-process Silo application over real SQLite with
// deterministic physical-boundary fakes (VMM, Guest, Egress).
type ControlPlane struct {
	App      *application.App
	Backend  *fake.Backend
	Guest    *fake.Guest
	Egress   *fake.Egress
	Root     auth.Principal
	Tenant   auth.Principal
	DB       *sqlite.Database
	StateDir string
	activeDB *atomic.Pointer[sqlite.Database]
}

// OpenControlPlane boots a fresh in-process Silo control plane with a seeded
// default "tenant" account and one pre-sealed DefaultImage.
func OpenControlPlane(t *testing.T, customize func(*application.Options)) *ControlPlane {
	t.Helper()
	cp := openControlPlane(t, filepath.Join(t.TempDir(), "state"), customize)
	if _, err := cp.App.Tenants.PutTenant(context.Background(), cp.Root, types.Tenant{
		ID:            "tenant",
		Token:         TenantToken,
		MaxSandboxes:  16,
		MaxStorageMiB: 8192,
	}); err != nil {
		t.Fatal(err)
	}
	oci.SeedReadyImage(t, cp.DB, cp.StateDir, DefaultImage)
	cp.Tenant = auth.Principal{
		TenantID: "tenant",
	}
	return cp
}

// OpenBareControlPlane boots an unseeded in-process Silo control plane at
// stateDir (or a fresh temp directory when stateDir is empty), ready for
// real OCI/EROFS imports without pre-seeded tenants or images.
func OpenBareControlPlane(t *testing.T, stateDir string) *ControlPlane {
	t.Helper()
	if stateDir == "" {
		stateDir = filepath.Join(t.TempDir(), "state")
	}
	cp := openControlPlane(t, stateDir, nil)
	if err := os.MkdirAll(filepath.Join(cp.StateDir, "images"), 0o700); err != nil {
		t.Fatal(err)
	}
	return cp
}

func openControlPlane(t *testing.T, stateDir string, customize func(*application.Options)) *ControlPlane {
	t.Helper()
	var activeDB atomic.Pointer[sqlite.Database]
	guardWriteLock := func(op string) {
		db := activeDB.Load()
		if db == nil || db.WriteLockFree() {
			return
		}
		if callerInWriteTx() {
			t.Errorf("external effect %q invoked while holding SQLite WriteTx lock on the same goroutine", op)
		}
	}
	backend := fake.NewBackend()
	backend.OnEffect = guardWriteLock
	guest := &fake.Guest{
		OnEffect: guardWriteLock,
	}
	backend.OnLaunch = guest.InitVM
	backend.OnAgent = func(_ context.Context, resource host.Resource, restore bool) error {
		if restore {
			return guest.VerifyRestoredFrozen(resource)
		}
		return nil
	}
	eg := fake.NewEgress()
	eg.OnEffect = guardWriteLock
	t.Cleanup(guest.Close)

	opts := application.Options{
		StateDir:              stateDir,
		DataDir:               stateDir,
		Initialize:            true,
		Backend:               backend,
		Guest:                 guest,
		Egress:                eg,
		AdminToken:            RootToken,
		MaxMemoryMiB:          8192,
		MaxVCPUs:              64,
		SafetyBytes:           1,
		CredentialGracePeriod: -1,
	}
	if customize != nil {
		customize(&opts)
	}
	app, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	activeDB.Store(app.State.Database())
	t.Cleanup(func() {
		activeDB.Store(nil)
		if err := app.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return &ControlPlane{
		App:     app,
		Backend: backend,
		Guest:   guest,
		Egress:  eg,
		Root: auth.Principal{
			Root:     true,
			TenantID: "root",
		},
		DB:       app.State.Database(),
		StateDir: app.State.Directory(),
		activeDB: &activeDB,
	}
}

// callerInWriteTx reports whether the current goroutine is executing inside a
// sqlite.Database.WriteTxIf callback, preventing false positives when another
// goroutine legitimately holds the write mutex concurrently.
func callerInWriteTx() bool {
	var pcs [48]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, "(*Database).WriteTxIf") {
			return true
		}
		if !more {
			break
		}
	}
	return false
}

// Reopen closes the current App and reopens the same StateDir with optional overrides.
func (cp *ControlPlane) Reopen(t *testing.T, customize func(*application.Options)) *application.App {
	t.Helper()
	if err := cp.App.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cp.activeDB != nil {
		cp.activeDB.Store(nil)
	}
	opts := cp.App.Options
	opts.Initialize = false
	if customize != nil {
		customize(&opts)
	}
	app, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if cp.activeDB != nil {
		cp.activeDB.Store(app.State.Database())
	}
	t.Cleanup(func() {
		if cp.activeDB != nil {
			cp.activeDB.Store(nil)
		}
		_ = app.Close(context.Background())
	})
	cp.App = app
	cp.DB = app.State.Database()
	return app
}

// ReopenWithWarmTargets reopens cp.App with a new WarmTargets list.
func (cp *ControlPlane) ReopenWithWarmTargets(t *testing.T, targets []sandbox.WarmTarget) *application.App {
	t.Helper()
	return cp.Reopen(t, func(opts *application.Options) {
		opts.WarmTargets = targets
	})
}

// HTTPHandler builds the Silo public REST http.Handler wired to cp.App.
func (cp *ControlPlane) HTTPHandler() http.Handler {
	return api.New(api.Services{
		Authentication: cp.App.Authentication,
		Catalog:        cp.App.Catalog,
		Sandbox:        cp.App.Sandbox,
		Tenants:        cp.App.Tenants,
		Dataplane:      cp.App.Dataplane,
		Node:           cp.App.Node,
		Credentials:    cp.App.Credentials,
	})
}

// HTTPServer exposes cp.App over a live httptest.Server wired through api.New.
func (cp *ControlPlane) HTTPServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(cp.HTTPHandler())
	t.Cleanup(srv.Close)
	return srv
}

// ImportOCI imports an OCI layout through Silo's image service and loads the
// resulting persisted manifest from SQLite.
func (cp *ControlPlane) ImportOCI(ctx context.Context, options erofs.ImageImportOptions) (erofs.ImageManifest, error) {
	if _, err := cp.App.Images.Import(ctx, cp.Root, types.ImageImport(options)); err != nil {
		return erofs.ImageManifest{}, err
	}
	return image.LoadManifest(ctx, cp.DB, options.Digest)
}

// ImportLayeredOCI opens a bare ControlPlane and imports a standard two-layer
// OCI image exercising overrides, whiteouts, opaque dirs, hardlinks, and xattrs.
func ImportLayeredOCI(t *testing.T) (*ControlPlane, string, []oci.Layer, erofs.ImageManifest) {
	t.Helper()
	oci.RequireEROFS(t)
	layout, layers, digest := oci.LayeredLayout(t)
	cp := OpenBareControlPlane(t, "")
	manifest, err := cp.ImportOCI(t.Context(), erofs.ImageImportOptions{
		Layout:   layout,
		Digest:   digest,
		MaxBytes: 4 << 20,
		MaxFiles: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	return cp, layout, layers, manifest
}
