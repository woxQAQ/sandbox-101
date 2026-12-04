package storage

import (
	"os"

	"github.com/woxQAQ/haven/internal/fsutil"
)

func SyncDir(path string) error {
	return fsutil.SyncDir(path)
}

func WriteJSON(path string, v any) error {
	return fsutil.WriteJSON(path, v)
}

func atomicWrite(path string, b []byte, mode os.FileMode) error {
	return fsutil.AtomicWrite(path, b, mode)
}

func ReadJSON(path string, v any) error {
	return fsutil.ReadJSON(path, v)
}

func DigestFile(path string) (string, error) {
	return fsutil.DigestFile(path)
}

func Regular(path string) error {
	return fsutil.Regular(path)
}

func CopyFile(src, dst string, mode os.FileMode) error {
	return fsutil.CopyFile(src, dst, mode)
}

func copySparseFD(out, in *os.File, size int64) error {
	return fsutil.CopySparseFD(out, in, size)
}

func SyncTree(root string) error {
	return fsutil.SyncTree(root)
}

func SealTree(root string) error {
	return fsutil.SealTree(root)
}

func HashTree(root string) (map[string]string, error) {
	return fsutil.HashTree(root)
}

func VerifyFiles(root string, files map[string]string) error {
	return fsutil.VerifyFiles(root, files)
}

func FreeBytes(path string) (int64, error) {
	return fsutil.FreeBytes(path)
}
