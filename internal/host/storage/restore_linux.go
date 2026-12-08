package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

// RestoreMaterials records delivery bytes, not the evolving writable disk.
// Complete is set and committed by the control plane after SyncMaterials.
type RestoreMaterials struct {
	Resource hosttypes.Resource          `json:"resource"`
	Version  fsutil.FileIdentity         `json:"version"`
	Restore  fsutil.FileIdentity         `json:"restore"`
	Files    map[string]RestoreFileProof `json:"files"`
	Complete bool                        `json:"complete"`
}

type RestoreFileProof struct {
	Source    string              `json:"source"`
	Candidate string              `json:"candidate"`
	Size      int64               `json:"size"`
	Identity  fsutil.FileIdentity `json:"identity"`
	Stat      fsutil.FileStat     `json:"stat"`
}

var restoreNames = []string{"config.json", "state.json", "disk.raw", "memory-ranges"}

func RestoreFileNames() []string {
	return slices.Clone(restoreNames)
}

func restorePath(resource hosttypes.Resource, name string) string {
	if name == "disk.raw" {
		return resource.Disk
	}
	return filepath.Join(resource.RestoreDir, name)
}

func captureFilePath(name string) string {
	if name == "disk.raw" {
		return name
	}
	return filepath.Join("ch", name)
}

// statRestoreFile verifies a regular file's descriptor identity and size
// without reading or hashing its bytes. When expected is non-nil, the file's
// (dev, ino, mode, size, mtime) must match exactly.
func statRestoreFile(path string, expected *fsutil.FileStat, size int64, synchronize bool) (fsutil.FileStat, error) {
	parent, err := OpenCaptureDir(filepath.Dir(path))
	if err != nil {
		return fsutil.FileStat{}, err
	}
	defer func() {
		_ = parent.Close()
	}()
	fd, err := unix.Openat(int(parent.Fd()), filepath.Base(path), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return fsutil.FileStat{}, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() {
		_ = file.Close()
	}()
	info, err := file.Stat()
	if err != nil {
		return fsutil.FileStat{}, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || size >= 0 && info.Size() != size {
		return fsutil.FileStat{}, fmt.Errorf("candidate regular-file/size mismatch: %s", path)
	}
	got := fsutil.StatOf(info)
	if expected != nil && got != *expected {
		return fsutil.FileStat{}, fmt.Errorf("restore file stat mismatch: %s", path)
	}
	if synchronize {
		if err = file.Sync(); err != nil {
			return fsutil.FileStat{}, err
		}
	}
	return got, nil
}

// All checks and syncing refer to the same no-follow descriptor.
func inspectRestoreFile(path, want string, size int64, synchronize bool) (RestoreFileProof, error) {
	parent, err := OpenCaptureDir(filepath.Dir(path))
	if err != nil {
		return RestoreFileProof{}, err
	}
	defer func() {
		_ = parent.Close()
	}()
	fd, err := unix.Openat(int(parent.Fd()), filepath.Base(path), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return RestoreFileProof{}, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() {
		_ = file.Close()
	}()
	info, err := file.Stat()
	if err != nil {
		return RestoreFileProof{}, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || size >= 0 && info.Size() != size {
		return RestoreFileProof{}, fmt.Errorf("candidate regular-file/size mismatch: %s", path)
	}
	got, err := fsutil.DigestFileBySchemeFD(file, want)
	if err != nil {
		return RestoreFileProof{}, err
	}
	if got != want {
		return RestoreFileProof{}, fmt.Errorf("candidate checksum mismatch: %s", path)
	}
	if synchronize {
		if err = file.Sync(); err != nil {
			return RestoreFileProof{}, err
		}
	}
	return RestoreFileProof{
		Source:    want,
		Candidate: got,
		Size:      info.Size(),
		Identity:  fsutil.IdentityOf(info),
		Stat:      fsutil.StatOf(info),
	}, nil
}

// RestoreBoundary keeps the candidate directory descriptors pinned for one
// preparation call. Closing it releases descriptors and never deletes materials.
type RestoreBoundary struct {
	Materials   *RestoreMaterials
	source      string
	directories []*os.File
}

func (boundary *RestoreBoundary) Close() error {
	var result error
	for _, directory := range boundary.directories {
		result = errors.Join(result, directory.Close())
	}
	boundary.directories = nil
	return result
}

// RestorePreparation binds an explicit version candidate to its fixed snapshot
// inputs. Clone and existing-VM restore choose distinct directory preparation.
type RestorePreparation struct {
	Resource    hosttypes.Resource
	OperationID string
	Source      string
	Digests     map[string]string
	FileStats   map[string]fsutil.FileStat
}

func (request RestorePreparation) validate() error {
	resource, operation := request.Resource, request.OperationID
	versionPath := filepath.Join(resource.Dir, "versions", operation)
	if !ValidResourceID(operation, "op-") || resource.Disk != filepath.Join(versionPath, "disk.raw") || resource.RestoreDir != filepath.Join(versionPath, "restore") {
		return errors.New("restore candidate ownership mismatch")
	}
	return nil
}

// PrepareClone may create the explicitly allocated logical VM directory.
func PrepareClone(request RestorePreparation) (*RestoreBoundary, error) {
	if err := request.validate(); err != nil {
		return nil, err
	}
	root, err := OpenCaptureDir(request.Resource.Dir)
	if os.IsNotExist(err) {
		if err = os.Mkdir(request.Resource.Dir, 0o700); err == nil {
			root, err = OpenCaptureDir(request.Resource.Dir)
		}
	}
	if err != nil {
		return nil, err
	}
	return request.prepare(root)
}

// PrepareRestore requires the original logical VM directory to remain present.
func PrepareRestore(request RestorePreparation) (*RestoreBoundary, error) {
	if err := request.validate(); err != nil {
		return nil, err
	}
	root, err := OpenCaptureDir(request.Resource.Dir)
	if err != nil {
		return nil, err
	}
	return request.prepare(root)
}

// prepare verifies sealed source inode identities (dev, ino, mode, size, mtime)
// and creates the candidate version directories without hashing file contents.
func (request RestorePreparation) prepare(root *os.File) (*RestoreBoundary, error) {
	resource, operation, source, digests, stats := request.Resource, request.OperationID, request.Source, request.Digests, request.FileStats
	if len(digests) > 0 && !CompleteCaptureFiles(digests) {
		return nil, errors.New("restore source payload digest set incomplete")
	}
	if !CompleteCaptureFileStats(stats) {
		return nil, errors.New("restore source payload stat set incomplete")
	}
	versionPath := filepath.Join(resource.Dir, "versions", operation)
	boundary := &RestoreBoundary{
		source: source,
		Materials: &RestoreMaterials{
			Resource: resource,
			Files:    map[string]RestoreFileProof{},
		},
	}
	complete := false
	defer func() {
		if !complete {
			_ = boundary.Close()
		}
	}()
	boundary.directories = append(boundary.directories, root)
	versions, err := captureChild(root, "versions", 0o700)
	if err != nil {
		return nil, err
	}
	boundary.directories = append(boundary.directories, versions)
	if err = unix.Mkdirat(int(versions.Fd()), operation, 0o700); err != nil {
		return nil, err
	}
	version, err := OpenCaptureDir(versionPath)
	if err != nil {
		return nil, err
	}
	boundary.directories = append(boundary.directories, version)
	restore, err := captureChild(version, "restore", 0o700)
	if err != nil {
		return nil, err
	}
	boundary.directories = append(boundary.directories, restore)
	for _, name := range restoreNames {
		key := captureFilePath(name)
		want := stats[key]
		got, err := statRestoreFile(filepath.Join(source, key), &want, want.Size, false)
		if err != nil {
			return nil, err
		}
		boundary.Materials.Files[name] = RestoreFileProof{
			Source: digests[key],
			Size:   got.Size,
			Identity: fsutil.FileIdentity{
				Device: got.Device,
				Inode:  got.Inode,
				Mode:   got.Mode,
			},
			Stat: got,
		}
	}
	versionInfo, err := version.Stat()
	if err != nil {
		return nil, err
	}
	restoreInfo, err := restore.Stat()
	if err != nil {
		return nil, err
	}
	boundary.Materials.Version = fsutil.IdentityOf(versionInfo)
	boundary.Materials.Restore = fsutil.IdentityOf(restoreInfo)
	if err = boundary.syncDirectories(); err != nil {
		return nil, err
	}
	if err = fsutil.SyncDir(filepath.Dir(resource.Dir)); err != nil {
		return nil, err
	}
	complete = true
	return boundary, nil
}

func (boundary *RestoreBoundary) syncDirectories() error {
	for _, v := range slices.Backward(boundary.directories) {
		if err := v.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// CopyFile creates a private pending copy, or the immutable RAM hardlink. Each
// call has a separate control-plane checkpoint before the next physical effect.
func (boundary *RestoreBoundary) CopyFile(name string) error {
	_, err := boundary.CopyFileReflink(name)
	return err
}

// CopyFileReflink behaves like CopyFile and reports whether a copied payload
// used FICLONE reflink (or POSIX hardlink for immutable memory-ranges).
func (boundary *RestoreBoundary) CopyFileReflink(name string) (bool, error) {
	if _, exists := boundary.Materials.Files[name]; !exists {
		return false, errors.New("unknown restore file")
	}
	destination := restorePath(boundary.Materials.Resource, name)
	source := filepath.Join(boundary.source, captureFilePath(name))
	if name == "memory-ranges" {
		if err := os.Link(source, destination); err != nil {
			return false, err
		}
		return true, nil
	}
	mode := os.FileMode(0o444)
	if name == "disk.raw" {
		mode = 0o600
	}
	return fsutil.CopyFileReflink(source, destination+".pending", mode)
}

func (boundary *RestoreBoundary) PublishFile(name string) error {
	proof, exists := boundary.Materials.Files[name]
	if !exists || name == "memory-ranges" {
		return errors.New("unknown or immutable restore file")
	}
	destination := restorePath(boundary.Materials.Resource, name)
	if _, err := statRestoreFile(destination+".pending", nil, proof.Size, true); err != nil {
		return err
	}
	return os.Rename(destination+".pending", destination)
}

// SyncMaterials verifies every delivered inode without hashing file contents and
// syncs the retained directory descriptors. For memory-ranges it proves the
// hardlink still points to the exact sealed source inode (dev, ino, mode, size, mtime).
func (boundary *RestoreBoundary) SyncMaterials() error {
	for _, name := range restoreNames {
		proof := boundary.Materials.Files[name]
		var expected *fsutil.FileStat
		if name == "memory-ranges" {
			expected = &proof.Stat
		}
		got, err := statRestoreFile(restorePath(boundary.Materials.Resource, name), expected, proof.Size, false)
		if err != nil {
			return err
		}
		id := fsutil.FileIdentity{
			Device: got.Device,
			Inode:  got.Inode,
			Mode:   got.Mode,
		}
		if name == "memory-ranges" && id != proof.Identity {
			return errors.New("candidate backing inode mismatch")
		}
		boundary.Materials.Files[name] = RestoreFileProof{
			Source:    proof.Source,
			Candidate: proof.Source,
			Size:      got.Size,
			Identity:  id,
			Stat:      got,
		}
	}
	return boundary.syncDirectories()
}

// VerifyRestoreMaterials checks the fixed completion proof. It never rehashes
// incomplete materials into new authority or verifies a live disk's old digest.
func VerifyRestoreMaterials(proof *RestoreMaterials, expected hosttypes.Resource, digests map[string]string, disk bool) error {
	if proof == nil || !proof.Complete || !reflect.DeepEqual(proof.Resource, expected) || len(proof.Files) != len(restoreNames) {
		return errors.New("restore completion proof missing or inconsistent; legacy handoff requires manual recovery")
	}
	for path, identity := range map[string]fsutil.FileIdentity{
		filepath.Dir(expected.RestoreDir): proof.Version,
		expected.RestoreDir:               proof.Restore,
	} {
		file, err := OpenCaptureDir(path)
		if err != nil {
			return err
		}
		info, err := file.Stat()
		err = errors.Join(err, file.Close())
		if err != nil {
			return err
		}
		if fsutil.IdentityOf(info) != identity {
			return errors.New("restore directory identity changed")
		}
	}
	for _, name := range restoreNames {
		file := proof.Files[name]
		if file.Source != digests[captureFilePath(name)] || file.Candidate != file.Source || file.Size <= 0 {
			return errors.New("restore fixed source proof mismatch")
		}
		if name == "disk.raw" && !disk {
			continue
		}
		got, err := inspectRestoreFile(restorePath(expected, name), file.Source, file.Size, false)
		if err != nil {
			return err
		}
		if got.Identity != file.Identity {
			return errors.New("restore artifact inode mismatch")
		}
	}
	return nil
}
