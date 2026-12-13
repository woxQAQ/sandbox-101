package image

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

type stagingTransport func(*http.Request) (*http.Response, error)

func (f stagingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestPullStagingCleanupFailureAndRestart(t *testing.T) {
	svc := newPullService(t)
	parent := filepath.Join(svc.directory, "image-staging")
	outside := t.TempDir()
	marker := filepath.Join(outside, "keep")
	if err := os.WriteFile(marker, []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var first, second string
	setRegistryTransport(svc, stagingTransport(func(*http.Request) (*http.Response, error) {
		ops, err := filepath.Glob(filepath.Join(parent, "op-*"))
		if err != nil {
			return nil, err
		}
		if first == "" {
			if len(ops) != 1 {
				return nil, errors.New("expected one isolated operation")
			}
			first = ops[0]
			// Leave the original bytes behind and force cleanup to reject the replacement.
			if err := os.Rename(first, first+"-orphan"); err != nil {
				return nil, err
			}
			if err := os.Symlink(outside, first); err != nil {
				return nil, err
			}
		} else {
			for _, op := range ops {
				if op != first && op != first+"-orphan" {
					second = op
				}
			}
			cancel()
		}
		return nil, errors.New("registry offline")
	}), 0)
	if _, err := svc.Resolve(ctx, "a", "guest"); err == nil || first == "" {
		t.Fatalf("first pull did not reach the registry: %v", err)
	}
	if _, err := svc.Resolve(ctx, "a", "guest"); err == nil || second == "" {
		t.Fatalf("retained stage blocked the next pull: %v", err)
	}
	if _, err := os.Lstat(second); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled pull left its work directory: %v", err)
	}
	if err := svc.ReconcileStartup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(first + "-orphan"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("restart retained abandoned operation: %v", err)
	}
	if target, err := os.Readlink(first); err != nil || target != outside {
		t.Fatalf("cleanup did not refuse symlink: %q %v", target, err)
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "private" {
		t.Fatalf("outside file changed: %q %v", data, err)
	}
}

func TestStartupRetainsMountedStagingEntries(t *testing.T) {
	svc := newPullService(t)
	parent := filepath.Join(svc.directory, "image-staging")
	mounted := filepath.Join(parent, newWorkID())
	if err := os.MkdirAll(mounted, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	marker := filepath.Join(outside, newWorkID())
	if err := os.Mkdir(marker, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{mounted, parent} {
		t.Run(filepath.Base(target), func(t *testing.T) {
			if err := unix.Mount(outside, target, "", unix.MS_BIND, ""); err != nil {
				if errors.Is(err, unix.EPERM) {
					t.Skip("bind mount requires a delegated mount namespace")
				}
				t.Fatal(err)
			}
			defer func() {
				if err := unix.Unmount(target, 0); err != nil {
					t.Error(err)
				}
			}()
			if err := svc.ReconcileStartup(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(marker); err != nil {
				t.Fatalf("mounted contents damaged: %v", err)
			}
		})
	}
}

func TestPullCleanupRejectsReplacedStagingParent(t *testing.T) {
	svc := newPullService(t)
	parent := filepath.Join(svc.directory, stagingDir)
	outside := t.TempDir()
	var marker string
	setRegistryTransport(svc, stagingTransport(func(*http.Request) (*http.Response, error) {
		ops, err := os.ReadDir(parent)
		if err != nil || len(ops) != 1 {
			return nil, errors.New("missing active staging operation")
		}
		if err := os.Rename(parent, parent+"-saved"); err != nil {
			return nil, err
		}
		if err := os.Symlink(outside, parent); err != nil {
			return nil, err
		}
		marker = filepath.Join(outside, ops[0].Name())
		if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
			return nil, err
		}
		return nil, errors.New("registry offline")
	}), 0)
	if _, err := svc.Resolve(t.Context(), "a", "guest"); err == nil || marker == "" {
		t.Fatalf("failed to replace staging parent during transfer: %v", err)
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "keep" {
		t.Fatalf("cleanup escaped through replaced parent: %q %v", data, err)
	}
}

func TestStagingParentSymlinkIsNeverTraversed(t *testing.T) {
	svc := newPullService(t)
	outside := t.TempDir()
	orphan := filepath.Join(outside, newWorkID())
	if err := os.Mkdir(orphan, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(svc.directory, "image-staging")); err != nil {
		t.Fatal(err)
	}
	setRegistryTransport(svc, stagingTransport(func(*http.Request) (*http.Response, error) {
		t.Error("pull proceeded with unsafe staging parent")
		return nil, errors.New("unsafe staging parent")
	}), 0)
	if err := svc.ReconcileStartup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Resolve(t.Context(), "a", "guest"); err == nil {
		t.Fatal("accepted staging parent symlink")
	}
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(orphan) {
		t.Fatalf("outside directory changed: %v %v", entries, err)
	}
}
