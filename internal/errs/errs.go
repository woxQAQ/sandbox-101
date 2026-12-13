// Package errs builds structured diagnostic error trees with an orthogonal
// recovery [Status] ([StatusUncertain] > [StatusTemporary] > [StatusPermanent])
// so lower layers stay independent of transport codes. Wrapping helpers return
// nil on nil input; context cancellation defaults to [StatusUncertain] unless
// an outer frame overrides it.
package errs

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// Status classifies how callers and background reconcilers may react to a
// failure, independent of domain or transport error categories.
type Status uint8

const (
	// StatusUnset inherits recovery status from wrapped causes and defaults to
	// StatusPermanent when no descendant specifies a status.
	StatusUnset Status = iota
	// StatusPermanent indicates a definite failure that should not be blindly retried.
	StatusPermanent
	// StatusTemporary indicates a transient failure that is safe to retry and must
	// not trigger irreversible quarantine or deletion.
	StatusTemporary
	// StatusUncertain indicates that the physical effect or observation outcome is
	// unknown; callers must preserve physical state and fail closed.
	StatusUncertain
)

// String renders Status as a stable lowercase label for logs and diagnostics.
func (s Status) String() string {
	switch s {
	case StatusPermanent:
		return "permanent"
	case StatusTemporary:
		return "temporary"
	case StatusUncertain:
		return "uncertain"
	default:
		return "unset"
	}
}

// inputProblem restricts caller-facing validation feedback to compile-time
// string constants so runtime diagnostics cannot accidentally leak.
type inputProblem string

func (p inputProblem) Error() string {
	return string(p)
}

type frame struct {
	op     string
	loc    string
	status Status
	attrs  []slog.Attr
	causes []error
}

// New constructs a leaf diagnostic error with StatusPermanent.
func New(op string, attrs ...slog.Attr) error {
	return newFrame(op, StatusPermanent, attrs, nil)
}

// NewTemporary constructs a leaf diagnostic error with StatusTemporary.
func NewTemporary(op string, attrs ...slog.Attr) error {
	return newFrame(op, StatusTemporary, attrs, nil)
}

// NewUncertain constructs a leaf diagnostic error with StatusUncertain.
func NewUncertain(op string, attrs ...slog.Attr) error {
	return newFrame(op, StatusUncertain, attrs, nil)
}

// Fail constructs a leaf diagnostic error carrying a domain marker error.
func Fail(marker error, op string, attrs ...slog.Attr) error {
	var causes []error
	if marker != nil {
		causes = []error{marker}
	}
	return newFrame(op, StatusUnset, attrs, causes)
}

// InvalidInput constructs a validation failure with a compile-time constant
// message suitable for returning to callers.
func InvalidInput(op string, message inputProblem, attrs ...slog.Attr) error {
	return newFrame(op, StatusPermanent, attrs, []error{message})
}

// Wrap attaches a diagnostic context frame around err while preserving its
// error chain and Status. Returns nil when err is nil.
func Wrap(err error, op string, attrs ...slog.Attr) error {
	if err == nil {
		return nil
	}
	return newFrame(op, StatusUnset, attrs, []error{err})
}

// Mark attaches both a domain marker error and a diagnostic context frame
// around err without severing err's cause chain or Status. Returns nil when
// err is nil.
func Mark(err, marker error, op string, attrs ...slog.Attr) error {
	if err == nil {
		return nil
	}
	causes := make([]error, 0, 2)
	if marker != nil {
		causes = append(causes, marker)
	}
	causes = append(causes, err)
	return newFrame(op, StatusUnset, attrs, causes)
}

// Temporary wraps err with StatusTemporary. Returns nil when err is nil.
func Temporary(err error, op string, attrs ...slog.Attr) error {
	if err == nil {
		return nil
	}
	return newFrame(op, StatusTemporary, attrs, []error{err})
}

// Uncertain wraps err with StatusUncertain. Returns nil when err is nil.
func Uncertain(err error, op string, attrs ...slog.Attr) error {
	if err == nil {
		return nil
	}
	return newFrame(op, StatusUncertain, attrs, []error{err})
}

// Join combines non-nil errors into a tree-structured diagnostic frame.
// Returns nil when all causes are nil.
func Join(op string, causes []error, attrs ...slog.Attr) error {
	filtered := make([]error, 0, len(causes))
	for _, cause := range causes {
		if cause != nil {
			filtered = append(filtered, cause)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return newFrame(op, StatusUnset, attrs, filtered)
}

func newFrame(op string, status Status, attrs []slog.Attr, causes []error) *frame {
	var copied []slog.Attr
	if len(attrs) > 0 {
		copied = make([]slog.Attr, len(attrs))
		copy(copied, attrs)
	}
	return &frame{
		op:     op,
		loc:    callerLocation(3),
		status: status,
		attrs:  copied,
		causes: causes,
	}
}

func callerLocation(skip int) string {
	_, file, line, ok := runtime.Caller(skip)
	if !ok {
		return ""
	}
	dir := filepath.Base(filepath.Dir(file))
	base := filepath.Base(file)
	if dir != "" && dir != "." && dir != string(filepath.Separator) {
		return dir + "/" + base + ":" + strconv.Itoa(line)
	}
	return base + ":" + strconv.Itoa(line)
}

func (f *frame) Unwrap() []error {
	return f.causes
}

func (f *frame) Error() string {
	var b strings.Builder
	if f.op != "" {
		b.WriteString(f.op)
	} else {
		b.WriteString("error")
	}
	if f.status != StatusUnset && f.status != StatusPermanent {
		b.WriteString(" [")
		b.WriteString(f.status.String())
		b.WriteByte(']')
	}
	if f.loc != "" {
		b.WriteString(" (")
		b.WriteString(f.loc)
		b.WriteByte(')')
	}
	for _, attr := range f.attrs {
		if attr.Key == "" {
			continue
		}
		b.WriteByte(' ')
		b.WriteString(attr.Key)
		b.WriteByte('=')
		b.WriteString(attr.Value.String())
	}
	if len(f.causes) == 1 {
		b.WriteString(": ")
		b.WriteString(f.causes[0].Error())
	} else if len(f.causes) > 1 {
		b.WriteString(": [")
		for i, cause := range f.causes {
			if i > 0 {
				b.WriteString("; ")
			}
			b.WriteString(cause.Error())
		}
		b.WriteByte(']')
	}
	return b.String()
}

// LogValue renders the diagnostic error tree as structured slog attributes.
func (f *frame) LogValue() slog.Value {
	return frameLogValue(f, 0)
}

const maxTreeDepth = 32

func frameLogValue(f *frame, depth int) slog.Value {
	fields := make([]slog.Attr, 0, len(f.attrs)+5)
	if f.op != "" {
		fields = append(fields, slog.String("op", f.op))
	}
	if f.loc != "" {
		fields = append(fields, slog.String("loc", f.loc))
	}
	if f.status != StatusUnset {
		fields = append(fields, slog.String("status", f.status.String()))
	}
	fields = append(fields, f.attrs...)
	if depth < maxTreeDepth {
		switch len(f.causes) {
		case 1:
			fields = append(fields, errorNodeAttr("cause", f.causes[0], depth+1))
		default:
			if len(f.causes) > 1 {
				children := make([]slog.Attr, 0, len(f.causes))
				for i, cause := range f.causes {
					children = append(children, errorNodeAttr(strconv.Itoa(i), cause, depth+1))
				}
				fields = append(fields, slog.Attr{
					Key:   "causes",
					Value: slog.GroupValue(children...),
				})
			}
		}
	}
	return slog.GroupValue(fields...)
}

func errorNodeAttr(key string, err error, depth int) slog.Attr {
	if err == nil {
		return slog.Attr{}
	}
	if child, ok := err.(*frame); ok {
		return slog.Attr{
			Key:   key,
			Value: frameLogValue(child, depth),
		}
	}
	return slog.String(key, err.Error())
}

// StatusOf resolves the effective recovery Status for err using fail-closed
// precedence across joined branches: StatusUncertain > StatusTemporary >
// StatusPermanent. Context cancellation and deadlines default to
// StatusUncertain when no outer frame overrides them.
func StatusOf(err error) Status {
	if err == nil {
		return StatusUnset
	}
	resolved := resolveStatus(err, 0)
	if resolved == StatusUnset {
		return StatusPermanent
	}
	return resolved
}

func resolveStatus(err error, depth int) Status {
	if err == nil || depth > maxTreeDepth {
		return StatusUnset
	}
	if f, ok := err.(*frame); ok {
		if f.status != StatusUnset {
			return f.status
		}
		return mergeChildStatuses(f.causes, depth+1)
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return StatusUncertain
	}
	type multiUnwrapper interface {
		Unwrap() []error
	}
	if multi, ok := err.(multiUnwrapper); ok {
		return mergeChildStatuses(multi.Unwrap(), depth+1)
	}
	type singleUnwrapper interface {
		Unwrap() error
	}
	if single, ok := err.(singleUnwrapper); ok {
		return resolveStatus(single.Unwrap(), depth+1)
	}
	return StatusUnset
}

func mergeChildStatuses(causes []error, depth int) Status {
	best := StatusUnset
	for _, cause := range causes {
		candidate := resolveStatus(cause, depth)
		if statusRank(candidate) > statusRank(best) {
			best = candidate
		}
	}
	return best
}

func statusRank(s Status) int {
	switch s {
	case StatusUncertain:
		return 3
	case StatusTemporary:
		return 2
	case StatusPermanent:
		return 1
	default:
		return 0
	}
}

// IsUncertain reports whether err resolves to StatusUncertain.
func IsUncertain(err error) bool {
	return StatusOf(err) == StatusUncertain
}

// IsTemporary reports whether err resolves to StatusTemporary.
func IsTemporary(err error) bool {
	return StatusOf(err) == StatusTemporary
}

// InputMessage extracts a compile-time constant validation message attached by
// InvalidInput, if any.
func InputMessage(err error) (string, bool) {
	if problem, ok := errors.AsType[inputProblem](err); ok {
		return string(problem), true
	}
	return "", false
}

// LogAttr returns a structured slog attribute for err, preserving the nested
// diagnostic tree even when an outer stdlib wrapper encloses the frame.
func LogAttr(err error) slog.Attr {
	if err == nil {
		return slog.Attr{}
	}
	if f, ok := err.(*frame); ok {
		return slog.Any("error", f)
	}
	if inner, ok := errors.AsType[*frame](err); ok {
		return slog.Group("error",
			slog.String("message", err.Error()),
			slog.String("status", StatusOf(err).String()),
			slog.Any("detail", inner),
		)
	}
	return slog.Group("error",
		slog.String("message", err.Error()),
		slog.String("status", StatusOf(err).String()),
	)
}
