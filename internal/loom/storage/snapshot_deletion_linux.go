package storage

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"

	"github.com/woxQAQ/haven/internal/fsutil"
)

// SnapshotDeletionTarget binds the published snapshot identity to its frozen
// directory inode and exact artifact digests.
type SnapshotDeletionTarget struct {
	ID                  string
	SnapshotDirIdentity fsutil.FileIdentity
	Files               map[string]string
}

// InspectSnapshotDeletion requires the original published directory and fixed
// artifact digests before recording the first precise deletion receipt.
func InspectSnapshotDeletion(ctx context.Context, stateRoot string, target SnapshotDeletionTarget) (fsutil.DeletionIntent, error) {
	id, dirIdentity, files := target.ID, target.SnapshotDirIdentity, target.Files
	var empty fsutil.DeletionIntent
	if !ValidResourceID(id, "snap-") || dirIdentity.Inode == 0 || !CompleteCaptureFiles(files) {
		return empty, fmt.Errorf("snapshot deletion target proof missing")
	}
	path := filepath.Join(stateRoot, "snapshots", id)
	if err := verifySnapshotDirectory(path, dirIdentity); err != nil {
		return empty, err
	}
	allowed := maps.Clone(files)
	allowed["manifest.json"] = ""
	paths, err := ownedDirectoryFiles(ctx, stateRoot, path, allowed)
	if err != nil {
		return empty, err
	}
	if len(paths) != len(allowed) {
		return empty, fmt.Errorf("snapshot published artifact set incomplete")
	}
	intent, err := inspectDeletion(ctx, path, paths, true)
	if err != nil {
		return empty, err
	}
	return intent, VerifySnapshotDeletion(intent, path, dirIdentity)
}

func VerifySnapshotDeletion(intent fsutil.DeletionIntent, path string, dirIdentity fsutil.FileIdentity) error {
	if dirIdentity.Inode == 0 || intent.Nodes["."] != dirIdentity {
		return fmt.Errorf("snapshot deletion receipt differs from snapshot directory identity")
	}
	if intent.Format != 1 || !intent.Dir || intent.Path != path {
		return fmt.Errorf("snapshot deletion receipt differs from snapshot directory")
	}
	// The receipt also pins the publication root, ch directory and manifest.
	if len(intent.Nodes) != len(restoreNames)+3 || intent.Nodes["ch"].Inode == 0 || intent.Nodes["manifest.json"].Inode == 0 {
		return fmt.Errorf("snapshot deletion receipt differs from published artifact set")
	}
	for _, name := range restoreNames {
		if intent.Nodes[captureFilePath(name)].Inode == 0 {
			return fmt.Errorf("snapshot deletion receipt lacks published artifact")
		}
	}
	return nil
}
