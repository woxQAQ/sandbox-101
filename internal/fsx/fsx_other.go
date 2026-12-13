//go:build !linux

package fsx

import "os"

func IdentityOf(info os.FileInfo) FileIdentity {
	return FileIdentity{
		Mode: uint32(info.Mode()),
	}
}

func StatOf(info os.FileInfo) FileStat {
	return FileStat{
		Mode:            uint32(info.Mode()),
		Size:            info.Size(),
		ModTimeUnixNano: info.ModTime().UnixNano(),
	}
}

func OpenDir(_ string) (*os.File, error) {
	return nil, ErrUnsupported
}

func SyncDir(_ string) error {
	return ErrUnsupported
}

func OpenPrivateFile(_ string, _ int) (*os.File, int64, error) {
	return nil, 0, ErrUnsupported
}

func VerifyPrivateRegularFile(_ string) error {
	return ErrUnsupported
}

func ReadBoundedRegularFile(_ string, _ int64, _ bool) ([]byte, error) {
	return nil, ErrUnsupported
}

func OpenRegularNonBlock(_ string) (*os.File, error) {
	return nil, ErrUnsupported
}

func OpenConfinedDir(_ *os.File, _ string, _ bool, _ os.FileMode) (*os.File, error) {
	return nil, ErrUnsupported
}

func MkdirAt(_ *os.File, _ string, _ os.FileMode) error {
	return ErrUnsupported
}

func IsTransientIOError(_ error) bool {
	return false
}

func DropPageCache(_ string) error {
	return ErrUnsupported
}

func CopyFileReflink(_, _ string, _ os.FileMode) (bool, error) {
	return false, ErrUnsupported
}

func CopySparseFD(_, _ *os.File, _ int64) error {
	return ErrUnsupported
}

func FreeBytes(_ string) (int64, error) {
	return 0, ErrUnsupported
}

func InspectFileExtents(_ string) (FileExtentStats, error) {
	return FileExtentStats{}, ErrUnsupported
}

func ProbeReflink(_, _ string) (ReflinkStatus, error) {
	return "", ErrUnsupported
}

func ProbeHardlink(_, _ string) error {
	return ErrUnsupported
}

func DigestFileSparseV1(_ string) (string, error) {
	return "", ErrUnsupported
}

func DigestFileSparseV1FD(_ *os.File) (string, error) {
	return "", ErrUnsupported
}

func DigestFileBySchemeFD(_ *os.File, _ string) (string, error) {
	return "", ErrUnsupported
}

func VerifyFileDigest(_, _ string) error {
	return ErrUnsupported
}
