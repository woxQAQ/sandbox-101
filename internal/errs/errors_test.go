package errs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/internal/errs"
)

func TestNilSafety(t *testing.T) {
	marker := errors.New("domain marker")
	cases := []struct {
		name string
		err  error
	}{
		{"Wrap", errs.Wrap(nil, "op")},
		{"Mark", errs.Mark(nil, marker, "op")},
		{"Temporary", errs.Temporary(nil, "op")},
		{"Uncertain", errs.Uncertain(nil, "op")},
		{"Join empty", errs.Join("op", nil)},
		{"Join all nil", errs.Join("op", []error{nil, nil})},
	}
	for _, tc := range cases {
		if tc.err != nil {
			t.Fatalf("%s returned non-nil error: %#v", tc.name, tc.err)
		}
	}
	if got := errs.StatusOf(nil); got != errs.StatusUnset {
		t.Fatalf("StatusOf(nil) = %v, want unset", got)
	}
	if msg, ok := errs.InputMessage(nil); ok || msg != "" {
		t.Fatalf("InputMessage(nil) = (%q, %v), want empty/false", msg, ok)
	}
}

func TestStatusInheritanceAndPrecedence(t *testing.T) {
	domainIncompatible := errors.New("incompatible")
	base := errors.New("low-level failure")

	if got := errs.StatusOf(base); got != errs.StatusPermanent {
		t.Fatalf("StatusOf(plain) = %v, want permanent", got)
	}

	temp := errs.Temporary(base, "ch.inspect.vm_info", slog.String("vm", "vm-1"))
	if !errs.IsTemporary(temp) || errs.IsUncertain(temp) {
		t.Fatalf("expected temporary status, got %v", errs.StatusOf(temp))
	}

	// Wrap and Mark inherit Temporary without downgrading it to Permanent.
	wrapped := errs.Wrap(temp, "sandbox.reconcile")
	marked := errs.Mark(wrapped, domainIncompatible, "sandbox.admit")
	if !errs.IsTemporary(marked) {
		t.Fatalf("Mark lost temporary status: %v", errs.StatusOf(marked))
	}
	if !errors.Is(marked, domainIncompatible) || !errors.Is(marked, base) {
		t.Fatalf("Mark severed error chain: %v", marked)
	}

	// Context cancellation/deadline preserves Uncertain even through Mark.
	canceled := errs.Mark(context.Canceled, domainIncompatible, "image.read_plan")
	if !errs.IsUncertain(canceled) {
		t.Fatalf("expected context.Canceled to resolve Uncertain, got %v", errs.StatusOf(canceled))
	}
	if !errors.Is(canceled, context.Canceled) || !errors.Is(canceled, domainIncompatible) {
		t.Fatalf("expected both context.Canceled and marker in chain: %v", canceled)
	}
	deadline := fmt.Errorf("outer: %w", context.DeadlineExceeded)
	if !errs.IsUncertain(deadline) {
		t.Fatalf("expected wrapped DeadlineExceeded to resolve Uncertain, got %v", errs.StatusOf(deadline))
	}

	// Join escalates Uncertain > Temporary > Permanent fail-closed.
	joined := errs.Join("sandbox.rollback", []error{
		errs.New("sandbox.primary"),
		errs.NewTemporary("sandbox.revoke"),
		errs.NewUncertain("sandbox.cleanup"),
	})
	if !errs.IsUncertain(joined) {
		t.Fatalf("Join did not escalate to Uncertain: %v", errs.StatusOf(joined))
	}
	joinedTemp := errs.Join("sandbox.rollback", []error{errs.New("sandbox.primary"), errs.NewTemporary("sandbox.revoke")})
	if !errs.IsTemporary(joinedTemp) {
		t.Fatalf("Join did not escalate to Temporary: %v", errs.StatusOf(joinedTemp))
	}
}

func TestInvalidInputAndLocation(t *testing.T) {
	err := errs.InvalidInput("sandbox.claim", "claim requires image or snapshot_id", slog.String("tenant", "t1"))
	wrapped := errs.Wrap(err, "api.claim")

	msg, ok := errs.InputMessage(wrapped)
	if !ok || msg != "claim requires image or snapshot_id" {
		t.Fatalf("InputMessage = (%q, %v), want message/true", msg, ok)
	}
	if errs.StatusOf(wrapped) != errs.StatusPermanent {
		t.Fatalf("InvalidInput status = %v, want permanent", errs.StatusOf(wrapped))
	}
	if !strings.Contains(err.Error(), "errs/errors_test.go:") {
		t.Fatalf("expected compact caller location in error string, got %q", err.Error())
	}
}

func TestStructuredSlogTree(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	inner := errs.Uncertain(errors.New("dial timeout"), "ch.inspect.vm_info", slog.Int("pid", 42))
	cleanup := errs.NewTemporary("sandbox.cleanup", slog.String("vm", "vm-9"))
	joined := errs.Join("sandbox.claim.rollback", []error{inner, cleanup}, slog.String("sandbox", "sb-7"))

	logger.Error("operation failed", errs.LogAttr(joined))

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("unmarshal slog json: %v (%s)", err, buf.String())
	}
	errObj, ok := record["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected structured error object, got %#v", record["error"])
	}
	if errObj["op"] != "sandbox.claim.rollback" || errObj["sandbox"] != "sb-7" {
		t.Fatalf("unexpected outer error frame: %#v", errObj)
	}
	causes, ok := errObj["causes"].(map[string]any)
	if !ok || len(causes) != 2 {
		t.Fatalf("expected 2 structured causes, got %#v", errObj["causes"])
	}
	first, ok := causes["0"].(map[string]any)
	if !ok || first["op"] != "ch.inspect.vm_info" || first["status"] != "uncertain" {
		t.Fatalf("unexpected first cause: %#v", causes["0"])
	}
}
