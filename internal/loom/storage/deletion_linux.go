package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/woxQAQ/haven/internal/fsutil"
)

// SafeRemoveTree removes target when it is strictly inside rootDir without
// crossing any symlink or mountpoint. Missing targets succeed idempotently.
func SafeRemoveTree(ctx context.Context, rootDir, target string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(rootDir) || !filepath.IsAbs(target) || filepath.Clean(rootDir) != rootDir || filepath.Clean(target) != target {
		return fmt.Errorf("unsafe deletion path: %s", target)
	}
	relative, err := filepath.Rel(rootDir, target)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, "../") {
		return fmt.Errorf("deletion target outside root: %s", target)
	}
	if _, err := os.Lstat(target); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	if err := validateNoSymlinks(ctx, rootDir, relative); err != nil {
		return err
	}
	if err := rejectDeletionMounts(target); err != nil {
		return err
	}
	// Ensure sealed read-only subdirectories remain removable.
	_ = filepath.WalkDir(target, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr == nil && entry.IsDir() {
			_ = os.Chmod(current, 0o700)
		}
		return nil
	})
	if err := os.RemoveAll(target); err != nil {
		return err
	}
	return fsutil.SyncDir(filepath.Dir(target))
}

func validateNoSymlinks(ctx context.Context, rootDir, relative string) error {
	current := rootDir
	if info, err := os.Lstat(current); err != nil {
		return err
	} else if !info.IsDir() {
		return fmt.Errorf("deletion root is not a directory: %s", current)
	}
	parts := strings.Split(relative, string(filepath.Separator))
	for i, part := range parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("deletion path crosses symlink: %s", current)
		}
		if i < len(parts)-1 && !info.IsDir() {
			return fmt.Errorf("deletion ancestor is not a directory: %s", current)
		}
	}
	return nil
}

func rejectDeletionMounts(path string) error {
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for line := range strings.SplitSeq(string(mounts), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 5 {
			mount := unescape.Replace(fields[4])
			if mount == path || strings.HasPrefix(mount, path+"/") {
				return fmt.Errorf("mounted artifact retained: %s", mount)
			}
		}
	}
	return nil
}
