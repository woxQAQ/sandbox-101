package runtime

import (
	"encoding/binary"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// GrantEgressTraversal verifies path is a root-owned directory without group or
// world write permission and, when gid is non-zero, grants 0710 traversal to it.
func GrantEgressTraversal(path string, gid uint32) error {
	dir, err := openInstanceFile(unix.AT_FDCWD, path, unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer func() {
		_ = dir.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &st); err != nil {
		return err
	}
	if st.Uid != 0 || st.Mode&0o022 != 0 {
		return fmt.Errorf("unsafe directory %s", path)
	}
	if gid == 0 {
		return nil
	}
	if err := dir.Chown(-1, int(gid)); err != nil {
		return err
	}
	return dir.Chmod(0o710)
}

// RunDir is the dedicated instance root. Its ancestors must already permit
// traversal by the configured proxy group.
func (m *CloudHypervisorManager) prepareRunRoot() error {
	if err := os.MkdirAll(m.cfg.RunDir, 0o700); err != nil {
		return err
	}
	return GrantEgressTraversal(m.cfg.RunDir, m.cfg.EgressGID)
}

// The sticky directory protects CH's private sockets from replacement. Setgid
// assigns the VMM group to proxy listeners (0660) without granting the proxy
// membership in that group, which can also carry /dev/kvm access.
func (m *CloudHypervisorManager) allowEgress(run, ioDir string) error {
	gid := m.cfg.EgressGID
	if gid == 0 {
		return nil
	}
	if err := os.Chown(ioDir, 0, int(m.cfg.VMMGID)); err != nil {
		return err
	}
	if err := os.Chmod(ioDir, os.ModeSticky|os.ModeSetgid|0o730); err != nil {
		return err
	}
	if gid != m.cfg.VMMGID {
		// Linux posix_acl_xattr_header and posix_acl_xattr_entry (uapi/linux/posix_acl*.h).
		const undefined = ^uint32(0)
		acl := binary.LittleEndian.AppendUint32(nil, 2)
		for _, entry := range []struct {
			tag  uint16
			perm uint16
			id   uint32
		}{
			{0x01, 7, undefined}, // owner
			{0x04, 3, undefined}, // owning group
			{0x08, 3, gid},       // named proxy group
			{0x10, 3, undefined}, // mask
			{0x20, 0, undefined}, // other
		} {
			acl = binary.LittleEndian.AppendUint16(acl, entry.tag)
			acl = binary.LittleEndian.AppendUint16(acl, entry.perm)
			acl = binary.LittleEndian.AppendUint32(acl, entry.id)
		}
		if err := unix.Setxattr(ioDir, "system.posix_acl_access", acl, 0); err != nil {
			return err
		}
	}
	if err := os.Chown(run, -1, int(gid)); err != nil {
		return err
	}
	return os.Chmod(run, 0o710)
}
