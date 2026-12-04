// Package audit owns the node-private append-only egress audit log. Injection
// attempts are recorded as JSON lines before any credential header changes;
// rotation archives previous segments as read-only files. The writer performs
// its own locking, synchronization and recovery so a persistence failure is
// always observable to the caller.
package audit

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/errs"
)

const (
	// ActiveName is the segment receiving new records.
	ActiveName = "audit.jsonl"
	// archivePrefix marks rotated segments; the counter keeps restarts from
	// ever reusing a name.
	archivePrefix = "audit-"
	// archiveSuffix is the extension of rotated segments.
	archiveSuffix = ".jsonl"
	// maxRecordBytes bounds one record; larger payloads are rejected instead
	// of truncating audit truth.
	maxRecordBytes = 1 << 20
)

// Writer appends sanitized audit records to the active segment and rotates it
// by size. Rotation and recovery keep the log append-only: complete lines are
// never rewritten, and an unusable tail fails closed.
type Writer struct {
	mu       sync.Mutex
	dir      string
	maxBytes int64
	file     *os.File
	size     int64
	counter  int
	closed   bool
}

// Open repairs the active segment's tail and prepares the writer. A complete
// but unparsable record is reported as a log anomaly; only an unfinished
// final line is truncated, preserving every complete line before it.
func Open(dir string, maxBytes int64) (*Writer, error) {
	if maxBytes <= 0 {
		return nil, fmt.Errorf("%w: audit rotation bound must be positive", errs.ErrInvalid)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	counters, err := archiveCounters(dir)
	if err != nil {
		return nil, err
	}
	if err = repairTail(filepath.Join(dir, ActiveName)); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(dir, ActiveName), os.O_APPEND|os.O_CREATE|os.O_WRONLY|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return &Writer{
		dir:      dir,
		maxBytes: maxBytes,
		file:     file,
		size:     info.Size(),
		counter:  maxCounters(counters),
	}, nil
}

// Append synchronously persists one sanitized record as a single JSON line.
// The record must carry its own time, tenant, sandbox and reason fields; the
// writer adds no enrichment and never logs credentials.
func (w *Writer) Append(record any) error {
	body, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(body) > maxRecordBytes {
		return fmt.Errorf("%w: audit record exceeds the bounded size", errs.ErrInvalid)
	}
	line := append(body, '\n')
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return fmt.Errorf("%w: audit log is closed", errs.ErrConflict)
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

// Close stops further appends. In-flight calls have already completed under
// the writer lock; the caller waits for them before closing.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	return w.file.Close()
}

// rotateLocked publishes the active segment as the next read-only archive and
// opens a fresh one. The parent directory is synchronized so the new path is
// durable before any further record is accepted.
func (w *Writer) rotateLocked() error {
	if err := w.file.Sync(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}
	w.counter++
	archive := fmt.Sprintf("%s%016d%s", archivePrefix, w.counter, archiveSuffix)
	// A preexisting file with the chosen name cannot happen: the counter starts
	// above every observed archive and rotation holds the writer lock.
	if err := os.Rename(filepath.Join(w.dir, ActiveName), filepath.Join(w.dir, archive)); err != nil {
		return err
	}
	if err := os.Chmod(filepath.Join(w.dir, archive), 0o400); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(w.dir, ActiveName), os.O_APPEND|os.O_CREATE|os.O_WRONLY|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	w.file = file
	w.size = 0
	return syncDir(w.dir)
}

// repairTail truncates an unfinished final line. Every complete line must
// parse; a corrupt complete record means the log cannot be trusted for
// injection gating and the caller must fail closed.
func repairTail(path string) error {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() {
		_ = file.Close()
	}()
	reader := bufio.NewReaderSize(file, 64<<10)
	var offset int64
	var lastComplete int64
	for {
		line, err := reader.ReadBytes('\n')
		offset += int64(len(line))
		if err == nil || errors.Is(err, bufio.ErrBufferFull) {
			if len(line) > maxRecordBytes {
				return fmt.Errorf("%w: audit record exceeds the bounded size", errs.ErrManualRecovery)
			}
			if len(line) > 0 && line[len(line)-1] == '\n' {
				if !json.Valid(bytes.TrimRight(line, "\n")) {
					return fmt.Errorf("%w: audit log contains a corrupt complete record", errs.ErrManualRecovery)
				}
				lastComplete = offset
				continue
			}
			// ErrBufferFull keeps scanning until a newline bounds the record.
			continue
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if !errors.Is(err, io.EOF) {
			return err
		}
		break
	}
	if offset > lastComplete {
		// The trailing bytes after the last complete line are an interrupted
		// append; drop them and preserve the complete history.
		if err = os.Truncate(path, lastComplete); err != nil {
			return err
		}
		return syncDir(filepath.Dir(path))
	}
	return nil
}

// archiveCounters reads the counter of every rotated segment so new names
// never collide with existing archives after a restart.
func archiveCounters(dir string) ([]int, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []int
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, archivePrefix) || !strings.HasSuffix(name, archiveSuffix) {
			if name == ActiveName {
				continue
			}
			return nil, fmt.Errorf("%w: unexpected entry %s in audit directory", errs.ErrManualRecovery, name)
		}
		body := strings.TrimSuffix(strings.TrimPrefix(name, archivePrefix), archiveSuffix)
		var counter int
		if _, err = fmt.Sscanf(body, "%d", &counter); err != nil {
			return nil, fmt.Errorf("%w: unreadable audit archive name %s", errs.ErrManualRecovery, name)
		}
		out = append(out, counter)
	}
	return out, nil
}

func maxCounters(values []int) int {
	sort.Ints(values)
	if len(values) == 0 {
		return 0
	}
	return values[len(values)-1]
}

// Records reads audit records from the active segment and every archive that
// matches the filter. It is a diagnostic reader: retention and deletion of
// archives belong to the deployment's audit policy, not to this reader.
type Record struct {
	Time      time.Time `json:"time"`
	TenantID  string    `json:"tenant_id"`
	SandboxID string    `json:"sandbox_id"`
	Host      string    `json:"host,omitempty"`
	Method    string    `json:"method,omitempty"`
	Action    string    `json:"action"`
	Reason    string    `json:"reason,omitempty"`
}

// Filter selects records by tenant and sandbox. Empty fields match anything.
type Filter struct {
	TenantID  string
	SandboxID string
}

// Read returns the matching records ordered from oldest to newest across the
// active segment and all retained archives.
func Read(dir string, filter Filter) ([]Record, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if name == ActiveName || (strings.HasPrefix(name, archivePrefix) && strings.HasSuffix(name, archiveSuffix)) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var out []Record
	for _, name := range names {
		file, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 64<<10), maxRecordBytes+1)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}
			var record Record
			if err = json.Unmarshal(line, &record); err != nil {
				_ = file.Close()
				return nil, fmt.Errorf("%w: audit segment %s contains a corrupt record", errs.ErrManualRecovery, name)
			}
			if filter.TenantID != "" && record.TenantID != filter.TenantID {
				continue
			}
			if filter.SandboxID != "" && record.SandboxID != filter.SandboxID {
				continue
			}
			out = append(out, record)
		}
		err = scanner.Err()
		closeErr := file.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
	}
	return out, nil
}

func syncDir(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), path)
	return errors.Join(file.Sync(), file.Close())
}
