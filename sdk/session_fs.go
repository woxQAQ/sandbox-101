package sdk

import (
	"context"
	"errors"
	"io"
	"path"
	"time"

	"github.com/woxQAQ/silo/protocol"
)

// FileEntry describes a guest filesystem entry returned by FSStat or FSList.
type FileEntry struct {
	Name    string
	Path    string
	IsDir   bool
	Size    int64
	Mode    uint32
	ModTime time.Time
}

type guestFile struct {
	Path      string `json:"path"`
	Directory bool   `json:"directory"`
	Size      int64  `json:"size,string"`
	Mode      uint32 `json:"mode"`
	Mtime     int64  `json:"mtime_seconds"`
}

func (f guestFile) entry() FileEntry {
	return FileEntry{
		Name:    path.Base(f.Path),
		Path:    f.Path,
		IsDir:   f.Directory,
		Size:    f.Size,
		Mode:    f.Mode,
		ModTime: time.Unix(f.Mtime, 0).UTC(),
	}
}

// FSRead reads bytes from a guest file.
func (s *Session) FSRead(ctx context.Context, req protocol.FSReadRequest) ([]byte, error) {
	var data []byte
	c := &sessionCall{
		method: protocol.MethodWorkloadFSRead,
		event: func(f *protocol.Frame) error {
			data = append(data, f.Data...)
			return nil
		},
	}
	if err := s.start(ctx, c, req); err != nil {
		return nil, err
	}
	if err := s.await(ctx, c, false); err != nil {
		return nil, err
	}
	return data, nil
}

// FSWrite streams data to a temporary guest file. EOF commits the replacement,
// so an interrupted upload is left for the guest's idle timeout to discard.
// Cancellation cannot interrupt an arbitrary Reader already inside Read. The
// caller must unblock that read before reusing the source.
func (s *Session) FSWrite(ctx context.Context, req protocol.FSWriteRequest, data io.Reader) error {
	if data == nil {
		return errors.New("nil upload reader")
	}
	c := &sessionCall{
		method: protocol.MethodWorkloadFSWrite,
	}
	if err := s.start(ctx, c, req); err != nil {
		return err
	}
	go func() {
		if err := s.upload(ctx, c, data); err != nil {
			_ = s.abandon(c, err, false)
		}
	}()
	return s.await(ctx, c, false)
}

func (s *Session) upload(ctx context.Context, c *sessionCall, data io.Reader) error {
	buf := make([]byte, protocol.MaxChunkBytes)
	for empty := 0; empty < 100; {
		select {
		case <-c.done:
			return c.err
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		n, err := data.Read(buf)
		if err != nil && err != io.EOF {
			return err
		}
		if n == 0 && err == nil {
			empty++
			continue
		}
		empty = 0
		f := &protocol.Frame{
			ID:   c.id,
			Data: buf[:n],
			EOF:  err == io.EOF,
		}
		if err := s.send(ctx, c, f); err != nil {
			return err
		}
		if f.EOF {
			return nil
		}
	}
	return io.ErrNoProgress
}

// FSStat returns metadata for a guest filesystem path.
func (s *Session) FSStat(ctx context.Context, req protocol.FSPathRequest) (FileEntry, error) {
	var file guestFile
	if err := s.rpc(ctx, protocol.MethodWorkloadFSStat, req, &file); err != nil {
		return FileEntry{}, err
	}
	return file.entry(), nil
}

// FSList lists directory entries under a guest filesystem path.
func (s *Session) FSList(ctx context.Context, req protocol.FSPathRequest) ([]FileEntry, error) {
	var reply struct {
		Entries []guestFile `json:"entries"`
	}
	if err := s.rpc(ctx, protocol.MethodWorkloadFSList, req, &reply); err != nil {
		return nil, err
	}
	entries := make([]FileEntry, len(reply.Entries))
	for i, file := range reply.Entries {
		entries[i] = file.entry()
	}
	return entries, nil
}

// FSMkdir creates a directory inside the guest.
func (s *Session) FSMkdir(ctx context.Context, req protocol.FSPathRequest) error {
	return s.rpc(ctx, protocol.MethodWorkloadFSMkdir, req, nil)
}

// FSRm removes a file or directory inside the guest.
func (s *Session) FSRm(ctx context.Context, req protocol.FSRmRequest) error {
	return s.rpc(ctx, protocol.MethodWorkloadFSRm, req, nil)
}

// FSRename renames or moves a guest filesystem entry.
func (s *Session) FSRename(ctx context.Context, req protocol.FSRenameRequest) error {
	return s.rpc(ctx, protocol.MethodWorkloadFSRename, req, nil)
}
