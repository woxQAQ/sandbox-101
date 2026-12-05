package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/woxQAQ/haven/internal/fsutil"
)

// ArtifactTopology fixes producer-owned names, file kinds and historical inode
// identities. Inspection rejects any observed entry outside this declared tree.
type ArtifactTopology struct {
	Directories map[string]bool
	Files       map[string]os.FileMode
	Fixed       map[string]fsutil.FileIdentity
}

// InspectOwnedArtifactTopology freezes only an explicitly prepared directory and
// its declared producer topology. Absence cannot establish initial ownership.
func InspectOwnedArtifactTopology(ctx context.Context, stateRoot, path string, topology ArtifactTopology) (fsutil.DeletionIntent, error) {
	directories, fixed := topology.Directories, topology.Fixed
	var empty fsutil.DeletionIntent
	if !directories["."] || fixed["."].Inode == 0 {
		return empty, fmt.Errorf("artifact deletion lacks original root identity")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return empty, err
	}
	if !info.IsDir() || fsutil.IdentityOf(info) != fixed["."] {
		return empty, fmt.Errorf("artifact root identity changed")
	}
	intent, _, err := inspectArtifactTopology(ctx, stateRoot, path, topology)
	return intent, err
}

func inspectArtifactTopology(ctx context.Context, stateRoot, root string, topology ArtifactTopology) (fsutil.DeletionIntent, []string, error) {
	intent := fsutil.DeletionIntent{
		Format: 1,
		Path:   root,
		Dir:    true,
		Nodes:  map[string]fsutil.FileIdentity{},
	}
	if _, err := os.Lstat(root); os.IsNotExist(err) {
		return intent, nil, nil
	}
	if err := validatePath(ctx, stateRoot, root, true); err != nil {
		return intent, nil, err
	}
	var paths []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		relative, _ := filepath.Rel(root, path)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if expected, known := topology.Fixed[relative]; known && fsutil.IdentityOf(info) != expected {
			return fmt.Errorf("historical deletion inode changed: %s", path)
		}
		if entry.IsDir() {
			if !topology.Directories[relative] {
				return fmt.Errorf("unknown VM directory retained: %s", path)
			}
		} else {
			kind, known := topology.Files[relative]
			if !known || info.Mode()&os.ModeType != kind {
				return fmt.Errorf("unknown VM artifact retained: %s", path)
			}
			paths = append(paths, path)
		}
		intent.Nodes[relative] = fsutil.IdentityOf(info)
		return nil
	})
	if err != nil {
		return intent, nil, err
	}
	if err = rejectDeletionMounts(root); err != nil {
		return intent, nil, err
	}
	return intent, paths, nil
}
