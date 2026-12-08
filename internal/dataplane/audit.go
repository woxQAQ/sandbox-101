package dataplane

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/fsutil"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/syncutil"
)

const (
	// AuditActiveName is the segment receiving new egress audit records.
	AuditActiveName = "audit.jsonl"
	// DefaultAuditMaxBytes caps one active audit segment before rotation.
	DefaultAuditMaxBytes int64 = 16 << 20
	// DefaultAuditMaxArchives caps rotated audit archives retained on disk.
	DefaultAuditMaxArchives = 16
	// auditArchivePrefix marks rotated segments; the counter keeps restarts from
	// ever reusing a name.
	auditArchivePrefix = "audit-"
	// auditArchiveSuffix is the extension of rotated segments.
	auditArchiveSuffix = ".jsonl"
	// maxAuditRecordBytes bounds one record; larger payloads are rejected instead
	// of truncating audit truth or allowing unbounded startup memory reads.
	maxAuditRecordBytes = 1 << 20
)

// AuditOptions configures segment rotation and bounded archive retention.
// Zero MaxBytes defaults to DefaultAuditMaxBytes (16 MiB); zero MaxArchives
// defaults to DefaultAuditMaxArchives (16). Positive MaxAge additionally prunes
// rotated archives older than MaxAge while always retaining at least the newest
// archive so monotonic counter numbering survives daemon restarts.
type AuditOptions struct {
	MaxBytes    int64
	MaxArchives int
	MaxAge      time.Duration
}

type auditArchive struct {
	counter int
	name    string
	modTime time.Time
}

// AuditLog commits sanitized egress proxy events to the node-private append-only
// JSONL audit log before credential substitution. It owns serialization, size
// rotation, bounded archive retention, fsync, startup tail repair, and Lifetime
// custody so App.Close never closes the file while an append is in flight.
type AuditLog struct {
	mu          sync.Mutex
	dir         string
	maxBytes    int64
	maxArchives int
	maxAge      time.Duration
	file        *os.File
	size        int64
	counter     int
	archives    []auditArchive
	closed      bool
	lifetime    *syncutil.Lifetime
}

// Normalize validates audit options and populates default retention bounds.
func (o AuditOptions) Normalize() (AuditOptions, error) {
	if o.MaxBytes < 0 || o.MaxArchives < 0 || o.MaxAge < 0 {
		return AuditOptions{}, errs.Fail(ErrInvalid, "dataplane.audit.options")
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = DefaultAuditMaxBytes
	}
	if o.MaxArchives == 0 {
		o.MaxArchives = DefaultAuditMaxArchives
	}
	return o, nil
}

// OpenAuditLog repairs any interrupted trailing bytes in the active segment,
// enforces configured archive retention bounds, and opens the egress audit log.
// Corrupt complete records or unexpected entries in the audit directory fail
// closed with store.ErrRecovery.
func OpenAuditLog(dir string, opts AuditOptions, lifetime *syncutil.Lifetime) (*AuditLog, error) {
	opts, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	archives, err := scanAuditArchives(dir)
	if err != nil {
		return nil, err
	}
	maxCounter := 0
	if len(archives) > 0 {
		maxCounter = archives[len(archives)-1].counter
	}
	if err = repairAuditTail(filepath.Join(dir, AuditActiveName)); err != nil {
		return nil, err
	}
	file, size, err := openActiveAuditFile(dir)
	if err != nil {
		return nil, err
	}
	log := &AuditLog{
		dir:         dir,
		maxBytes:    opts.MaxBytes,
		maxArchives: opts.MaxArchives,
		maxAge:      opts.MaxAge,
		file:        file,
		size:        size,
		counter:     maxCounter,
		archives:    archives,
		lifetime:    lifetime,
	}
	removed, pruneErr := log.pruneArchivesLocked(time.Now())
	if pruneErr != nil {
		slog.Warn("audit archive prune deferred", "dir", dir, "error", pruneErr)
	}
	if removed > 0 {
		if err := fsutil.SyncDir(dir); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	return log, nil
}

func openActiveAuditFile(dir string) (*os.File, int64, error) {
	path := filepath.Join(dir, AuditActiveName)
	fd, err := unix.Open(path, unix.O_APPEND|unix.O_CREAT|unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, 0, err
	}
	file := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = file.Close()
		return nil, 0, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid()) {
		_ = file.Close()
		return nil, 0, fmt.Errorf("%w: active audit segment is not a private regular file", store.ErrRecovery)
	}
	return file, st.Size, nil
}

// Record synchronously persists one sanitized egress audit event as a single JSON
// line and returns only after fsync succeeds. Callers treat any failure as a fixed
// denial before mutating credential headers.
func (w *AuditLog) Record(event egress.AuditEvent) error {
	if w.lifetime != nil {
		if !w.lifetime.Begin() {
			return errs.Fail(syncutil.ErrClosing, "dataplane.audit.record")
		}
		defer w.lifetime.End()
	}
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if len(body) > maxAuditRecordBytes {
		return errs.Fail(ErrInvalid, "dataplane.audit.record_too_large")
	}
	line := append(body, '\n')
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errs.Fail(ErrConflict, "dataplane.audit.closed")
	}
	if w.file == nil {
		file, size, openErr := openActiveAuditFile(w.dir)
		if openErr != nil {
			return openErr
		}
		w.file = file
		w.size = size
	}
	if w.size+int64(len(line)) > w.maxBytes && w.size > 0 {
		if err = w.rotateLocked(); err != nil {
			return err
		}
	}
	if _, err = w.file.Write(line); err != nil {
		return err
	}
	if err = w.file.Sync(); err != nil {
		return err
	}
	w.size += int64(len(line))
	return nil
}

// Prune deletes rotated archives exceeding configured retention limits while
// preserving at least the newest archive for monotonic counter continuity.
func (w *AuditLog) Prune() error {
	return w.PruneAt(time.Now())
}

// PruneAt deletes rotated archives exceeding configured retention limits as of
// now while preserving at least the newest archive for monotonic continuity.
func (w *AuditLog) PruneAt(now time.Time) error {
	if w.lifetime != nil {
		if !w.lifetime.Begin() {
			return errs.Fail(syncutil.ErrClosing, "dataplane.audit.prune")
		}
		defer w.lifetime.End()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	removed, err := w.pruneArchivesLocked(now)
	if removed > 0 {
		err = errors.Join(err, fsutil.SyncDir(w.dir))
	}
	return err
}

// Close stops further appends. Callers using Lifetime wait for in-flight calls
// before closing.
func (w *AuditLog) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.file == nil {
		return nil
	}
	file := w.file
	w.file = nil
	return file.Close()
}

// rotateLocked publishes the active segment as the next read-only archive,
// prunes expired/excess archives before allocating a fresh active segment, and
// opens a new active file. If any step after closing fails, w.file remains nil
// so Close stays safe and a later Record attempts a clean reopen.
func (w *AuditLog) rotateLocked() error {
	if err := w.file.Sync(); err != nil {
		return err
	}
	file := w.file
	w.file = nil
	if err := file.Close(); err != nil {
		return err
	}
	nextCounter := w.counter + 1
	archive := fmt.Sprintf("%s%016d%s", auditArchivePrefix, nextCounter, auditArchiveSuffix)
	archivePath := filepath.Join(w.dir, archive)
	if err := os.Rename(filepath.Join(w.dir, AuditActiveName), archivePath); err != nil {
		return err
	}
	now := time.Now()
	w.counter = nextCounter
	w.size = 0
	w.archives = append(w.archives, auditArchive{
		counter: nextCounter,
		name:    archive,
		modTime: now,
	})
	if err := os.Chmod(archivePath, 0o400); err != nil {
		return err
	}
	if _, pruneErr := w.pruneArchivesLocked(now); pruneErr != nil {
		slog.Warn("audit archive prune deferred", "dir", w.dir, "error", pruneErr)
	}
	nextFile, size, err := openActiveAuditFile(w.dir)
	if err != nil {
		return err
	}
	w.file = nextFile
	w.size = size
	return fsutil.SyncDir(w.dir)
}

// pruneArchivesLocked deletes oldest rotated segments that exceed maxArchives
// or maxAge while always retaining at least the newest archive so restarts
// never reuse an earlier archive number.
func (w *AuditLog) pruneArchivesLocked(now time.Time) (int, error) {
	if len(w.archives) <= 1 {
		return 0, nil
	}
	var cutoff time.Time
	if w.maxAge > 0 {
		cutoff = now.Add(-w.maxAge)
	}
	kept := make([]auditArchive, 0, len(w.archives))
	remaining := len(w.archives)
	lastIdx := len(w.archives) - 1
	var removed int
	var pruneErr error
	for i, archive := range w.archives {
		if i == lastIdx {
			kept = append(kept, archive)
			continue
		}
		overCap := remaining > w.maxArchives
		expired := w.maxAge > 0 && archive.modTime.Before(cutoff)
		if !overCap && !expired {
			kept = append(kept, archive)
			continue
		}
		if err := os.Remove(filepath.Join(w.dir, archive.name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			kept = append(kept, archive)
			pruneErr = errors.Join(pruneErr, err)
			continue
		}
		remaining--
		removed++
	}
	w.archives = kept
	return removed, pruneErr
}

// repairAuditTail opens the active segment without following symlinks, validates
// every complete JSON line within a bounded buffer, and truncates only an
// interrupted final line lacking a trailing newline.
func repairAuditTail(path string) error {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() {
		_ = file.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: active audit segment is not a private regular file", store.ErrRecovery)
	}
	reader := bufio.NewReaderSize(file, 64<<10)
	var offset int64
	var lastComplete int64
	var lineBuf []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		offset += int64(len(chunk))
		if len(lineBuf)+len(chunk) > maxAuditRecordBytes+1 {
			return fmt.Errorf("%w: audit record exceeds the bounded size", store.ErrRecovery)
		}
		lineBuf = append(lineBuf, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err == nil {
			payload := bytes.TrimSuffix(lineBuf, []byte{'\n'})
			if len(payload) > maxAuditRecordBytes {
				return fmt.Errorf("%w: audit record exceeds the bounded size", store.ErrRecovery)
			}
			if !json.Valid(payload) {
				return fmt.Errorf("%w: audit log contains a corrupt complete record", store.ErrRecovery)
			}
			lastComplete = offset
			lineBuf = lineBuf[:0]
			continue
		}
		if errors.Is(err, io.EOF) {
			break
		}
		return err
	}
	if offset > lastComplete {
		if err = file.Truncate(lastComplete); err != nil {
			return err
		}
		if err = file.Sync(); err != nil {
			return err
		}
		return fsutil.SyncDir(filepath.Dir(path))
	}
	return nil
}

// scanAuditArchives validates every entry in the audit directory and returns
// all rotated archives sorted ascending by counter.
func scanAuditArchives(dir string) ([]auditArchive, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var archives []auditArchive
	for _, entry := range entries {
		name := entry.Name()
		if name == AuditActiveName {
			continue
		}
		if !strings.HasPrefix(name, auditArchivePrefix) || !strings.HasSuffix(name, auditArchiveSuffix) {
			return nil, fmt.Errorf("%w: unexpected entry %s in audit directory", store.ErrRecovery, name)
		}
		body := strings.TrimSuffix(strings.TrimPrefix(name, auditArchivePrefix), auditArchiveSuffix)
		counter, ok := parseArchiveCounter(body)
		if !ok {
			return nil, fmt.Errorf("%w: unreadable audit archive name %s", store.ErrRecovery, name)
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: audit archive %s is not a regular file", store.ErrRecovery, name)
		}
		archives = append(archives, auditArchive{
			counter: counter,
			name:    name,
			modTime: info.ModTime(),
		})
	}
	slices.SortFunc(archives, func(a, b auditArchive) int {
		return cmp.Compare(a.counter, b.counter)
	})
	return archives, nil
}

func parseArchiveCounter(body string) (int, bool) {
	if len(body) != 16 {
		return 0, false
	}
	for i := range len(body) {
		if body[i] < '0' || body[i] > '9' {
			return 0, false
		}
	}
	counter, err := strconv.Atoi(body)
	if err != nil || counter <= 0 {
		return 0, false
	}
	return counter, true
}
