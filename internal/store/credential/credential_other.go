//go:build !linux

package credential

func (s *Store) readFileLocked(_, _ string) ([]byte, error) {
	return nil, ErrUnsupported
}

func (s *Store) writeFileLocked(_, _ string, _ []byte) error {
	return ErrUnsupported
}

func (s *Store) createFileLocked(_, _ string, _ []byte) error {
	return ErrUnsupported
}

func (s *Store) deleteFileLocked(_, _ string) error {
	return ErrUnsupported
}

func (s *Store) listFilesLocked(_ string) ([]string, error) {
	return nil, ErrUnsupported
}
