package dataplane

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/egress"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/fsutil"
	"github.com/woxQAQ/haven/internal/workflow"
)

const (
	// AuditActiveName is the segment receiving new egress audit records.
	AuditActiveName = "audit.jsonl"
	// auditArchivePrefix marks rotated segments; the counter keeps restarts from
	// ever reusing a name.
	auditArchivePrefix = "audit-"
	// auditArchiveSuffix is the extension of rotated segments.
	auditArchiveSuffix = ".jsonl"
	// maxAuditRecordBytes bounds one record; larger payloads are rejected instead
	// of truncating audit truth or allowing unbounded startup memory reads.
	maxAuditRecordBytes = 1 << 20
)

// AuditLog commits sanitized egress proxy events to the node-private append-only
// JSONL audit log before credential substitution. It owns serialization, size
// rotation, fsync, startup tail repair, and Lifetime custody so App.Close never
// closes the file while an append is in flight.
type AuditLog struct {
	mu             sync.Mutex
	dir            string
	maxBytes       int64
	file           *os.File
	size           int64
	counter        int
	closed         bool
	lifetime       *workflow.Lifetime
	manualRecovery bool
}

// OpenAuditLog repairs any interrupted trailing bytes in the active segment and
// opens the egress audit log. Corrupt complete records or unexpected entries in
// the audit directory fail closed with ErrManualRecovery.
func OpenAuditLog(dir string, maxBytes int64, lifetime *workflow.Lifetime, manualRecovery bool) (*AuditLog, error) {
	if maxBytes <= 0 {
		return nil, fmt.Errorf("%w: audit rotation bound must be positive", errs.ErrInvalid)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	maxCounter, err := maxAuditArchiveCounter(dir)
	if err != nil {
		return nil, err
	}
	if err = repairAuditTail(filepath.Join(dir, AuditActiveName)); err != nil {
		return nil, err
	}
	file, size, err := openActiveAuditFile(dir)
	if err != nil {
		return nil, err
	}
	return &AuditLog{
		dir:            dir,
		maxBytes:       maxBytes,
		file:           file,
		size:           size,
		counter:        maxCounter,
		lifetime:       lifetime,
		manualRecovery: manualRecovery,
	}, nil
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
		return nil, 0, fmt.Errorf("%w: active audit segment is not a private regular file", errs.ErrManualRecovery)
	}
	return file, st.Size, nil
}

// Record synchronously persists one sanitized egress audit event as a single JSON
// line and returns only after fsync succeeds. Callers treat any failure as a fixed
// denial before mutating credential headers.
func (w *AuditLog) Record(event egress.AuditEvent) error {
	if w.manualRecovery {
		return fmt.Errorf("%w: sandbox data admission is closed", errs.ErrConflict)
	}
	if w.lifetime != nil {
		if !w.lifetime.Begin() {
			return fmt.Errorf("%w: sandbox data admission is closed", errs.ErrConflict)
		}
		defer w.lifetime.End()
	}
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if len(body) > maxAuditRecordBytes {
		return fmt.Errorf("%w: audit record exceeds the bounded size", errs.ErrInvalid)
	}
	line := append(body, '\n')
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return fmt.Errorf("%w: audit log is closed", errs.ErrConflict)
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

// rotateLocked publishes the active segment as the next read-only archive and
// opens a fresh one. If any step after closing fails, w.file remains nil so
// Close stays safe and a later Record attempts a clean reopen.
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
	w.counter = nextCounter
	w.size = 0
	if err := os.Chmod(archivePath, 0o400); err != nil {
		return err
	}
	nextFile, size, err := openActiveAuditFile(w.dir)
	if err != nil {
		return err
	}
	w.file = nextFile
	w.size = size
	return fsutil.SyncDir(w.dir)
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
		return fmt.Errorf("%w: active audit segment is not a private regular file", errs.ErrManualRecovery)
	}
	reader := bufio.NewReaderSize(file, 64<<10)
	var offset int64
	var lastComplete int64
	var lineBuf []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		offset += int64(len(chunk))
		if len(lineBuf)+len(chunk) > maxAuditRecordBytes+1 {
			return fmt.Errorf("%w: audit record exceeds the bounded size", errs.ErrManualRecovery)
		}
		lineBuf = append(lineBuf, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err == nil {
			// Complete line terminated by '\n'; exclude trailing newline from size and JSON check.
			payload := bytes.TrimSuffix(lineBuf, []byte{
				'\n',
			})
			if len(payload) > maxAuditRecordBytes {
				return fmt.Errorf("%w: audit record exceeds the bounded size", errs.ErrManualRecovery)
			}
			if !json.Valid(payload) {
				return fmt.Errorf("%w: audit log contains a corrupt complete record", errs.ErrManualRecovery)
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
		// Trailing bytes after the last complete line are an interrupted append;
		// truncate on the anchored descriptor and sync both file and parent dir.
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

// maxAuditArchiveCounter validates every entry in the audit directory and returns
// the highest existing archive counter so restarts never collide with archives.
func maxAuditArchiveCounter(dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	maxCounter := 0
	for _, entry := range entries {
		name := entry.Name()
		if name == AuditActiveName {
			continue
		}
		if !strings.HasPrefix(name, auditArchivePrefix) || !strings.HasSuffix(name, auditArchiveSuffix) {
			return 0, fmt.Errorf("%w: unexpected entry %s in audit directory", errs.ErrManualRecovery, name)
		}
		body := strings.TrimSuffix(strings.TrimPrefix(name, auditArchivePrefix), auditArchiveSuffix)
		counter, ok := parseArchiveCounter(body)
		if !ok {
			return 0, fmt.Errorf("%w: unreadable audit archive name %s", errs.ErrManualRecovery, name)
		}
		if counter > maxCounter {
			maxCounter = counter
		}
	}
	return maxCounter, nil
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
