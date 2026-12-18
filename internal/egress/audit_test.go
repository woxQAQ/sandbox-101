package egress

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func auditFixture() AuditRecord {
	return AuditRecord{
		Timestamp:       time.Now().UTC(),
		Namespace:       "tenant",
		SandboxID:       "sb-1",
		InstanceID:      "inst-1",
		Protocol:        AuditProtocolHTTPS,
		Host:            "api.example.org",
		Port:            443,
		Decision:        AuditDecisionInject,
		InjectedHeaders: []string{"Authorization", "X-API-Key"},
		RuleCount:       2,
	}
}

func openTestAudit(t *testing.T, path string) *FileAuditSink {
	t.Helper()
	s, err := OpenFileAuditSink(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.Close()
	})
	return s
}

func TestAuditRejectsSensitiveFieldsBeforeAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	s := openTestAudit(t, path)
	for _, corrupt := range []func(*AuditRecord){
		func(r *AuditRecord) {
			r.Host = "api.example.org/path?token=secret"
		},
		func(r *AuditRecord) {
			r.Namespace = "/private/secret"
		},
		func(r *AuditRecord) {
			r.InjectedHeaders = []string{"Authorization: Bearer secret"}
		},
		func(r *AuditRecord) {
			r.Reason = "Cookie: secret"
		},
		func(r *AuditRecord) {
			r.Reason = "upstream_failed\nsecret"
		},
		func(r *AuditRecord) {
			r.Reason = "DNS_error"
		},
		func(r *AuditRecord) {
			r.Reason = "dns__error"
		},
		func(r *AuditRecord) {
			r.Decision = "secret"
		},
		func(r *AuditRecord) {
			r.Protocol = "secret"
		},
		func(r *AuditRecord) {
			r.Host = ""
		},
		func(r *AuditRecord) {
			r.Decision = AuditDecisionAllow
			r.Port = 0
		},
	} {
		r := auditFixture()
		corrupt(&r)
		err := s.WriteSync(r)
		if err == nil || s.Healthy() {
			t.Fatalf("accepted malformed event %+v", r)
		}
		if bytes.Contains([]byte(err.Error()), []byte("secret")) {
			t.Fatal("error leaked rejected input")
		}
	}
	r := auditFixture()
	r.Decision, r.Reason = AuditDecisionDeny, "invalid_request"
	r.Host, r.Port, r.InjectedHeaders, r.RuleCount = "", 0, nil, 0
	if err := s.WriteSync(r); err != nil || !s.Healthy() {
		t.Fatalf("denial failed: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got["host"] != nil || got["port"] != nil || got["reason"] != r.Reason || got["decision"] != "deny" {
		t.Fatalf("unexpected denial %s", data)
	}
}

func TestAuditIOFailureBlocksTCP(t *testing.T) {
	// /dev/full fails write, while /dev/null accepts writes but fails fsync.
	for _, path := range []string{"/dev/full", "/dev/null"} {
		if sink, err := OpenFileAuditSink(path); err == nil {
			_ = sink.Close()
			t.Fatal("advertised a non-durable audit sink")
		}
		file, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		s := &FileAuditSink{
			file:    file,
			healthy: true,
		}
		t.Cleanup(func() {
			_ = s.Close()
		})
		g := &guardTrace{
			answers: []netip.Addr{netip.MustParseAddr("8.8.8.8")},
		}
		cfg := g.config()
		r := auditFixture()
		var failure error
		cfg.BeforeDial = func() error {
			g.steps = append(g.steps, "audit")
			failure = s.WriteSync(r)
			return failure
		}
		_, _, err = ResolveAndDialVerified(t.Context(), cfg, r.Host, r.Port)
		if failure == nil || !errors.Is(err, failure) || s.Healthy() || !slices.Equal(g.steps, []string{"ip api.example.org", "audit"}) {
			t.Errorf("%s steps %v, write %v, guard %v", path, g.steps, failure, err)
		}
	}
}

func TestConcurrentAuditAppendAndClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	s := openTestAudit(t, path)
	if err := s.WriteSync(auditFixture()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s.Healthy() || s.WriteSync(auditFixture()) == nil {
		t.Fatal("closed log accepted a write")
	}
	s = openTestAudit(t, path)
	var wg sync.WaitGroup
	const workers = 12
	for i := range workers {
		wg.Go(func() {
			r := auditFixture()
			r.Port += uint16(i + 1)
			if err := s.WriteSync(r); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(data, []byte{'\n'})
	if len(lines) != workers+2 || len(lines[len(lines)-1]) != 0 {
		t.Fatalf("incomplete log %s", data)
	}
	seen := make(map[uint16]bool)
	for _, line := range lines[:len(lines)-1] {
		var r AuditRecord
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatal(err)
		}
		if seen[r.Port] || !slices.Equal(r.InjectedHeaders, auditFixture().InjectedHeaders) {
			t.Fatalf("damaged event %s", line)
		}
		seen[r.Port] = true
	}
}
