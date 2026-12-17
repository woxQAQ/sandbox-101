package storage

// Layout resolves and confines all host storage paths under a single DataDir
// root. Every path helper rejects relative traversal (".."), absolute escapes,
// and symlink escapes outside DataDir.
type Layout struct {
	DataDir string
}

// NewLayout validates and normalizes root as a controlled storage directory.
func NewLayout(dataDir string) (Layout, error) {
	panic("unimplemented")
}

// LayersDir returns the content-addressed read-only EROFS layers directory.
func (l Layout) LayersDir() string {
	panic("unimplemented")
}

// LayerPath returns the EROFS file path for a verified sha256 layer diff_id.
func (l Layout) LayerPath(diffID string) (string, error) {
	panic("unimplemented")
}

// ImagesDir returns the committed immutable image directories root.
func (l Layout) ImagesDir() string {
	panic("unimplemented")
}

// ImageDir returns the immutable image directory for a verified sha256 digest.
func (l Layout) ImageDir(digest string) (string, error) {
	panic("unimplemented")
}

// SnapshotsDir returns the committed immutable snapshot directories root.
func (l Layout) SnapshotsDir() string {
	panic("unimplemented")
}

// SnapshotDir returns the immutable snapshot directory for snapshotID.
func (l Layout) SnapshotDir(snapshotID string) (string, error) {
	panic("unimplemented")
}

// InstancesDir returns the per-instance writable volume root directory.
func (l Layout) InstancesDir() string {
	panic("unimplemented")
}

// InstanceDir returns the private host directory for instanceID.
func (l Layout) InstanceDir(instanceID string) (string, error) {
	panic("unimplemented")
}

// InstanceWritablePath returns the exclusive ext4 writable disk path for
// instanceID.
func (l Layout) InstanceWritablePath(instanceID string) (string, error) {
	panic("unimplemented")
}

// StagingDir returns the ephemeral staging root swept on daemon startup.
func (l Layout) StagingDir() string {
	panic("unimplemented")
}

// NewStagingDir allocates an empty private staging directory under StagingDir.
func (l Layout) NewStagingDir(prefix string) (string, error) {
	panic("unimplemented")
}

// ResolveSafe joins rel under DataDir and rejects any path escape or symlink
// pointing outside DataDir.
func (l Layout) ResolveSafe(rel string) (string, error) {
	panic("unimplemented")
}
