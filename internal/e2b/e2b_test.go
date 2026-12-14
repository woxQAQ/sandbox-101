package e2b

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/woxQAQ/silo/types"
)

type testSigner struct {
	cur  []byte
	prev []byte
}

func (s *testSigner) SignCapability(purpose string, parts ...string) string {
	return computeTestMAC(s.cur, purpose, parts...)
}

func (s *testSigner) VerifyCapability(sig, purpose string, parts ...string) bool {
	if hmac.Equal([]byte(sig), []byte(computeTestMAC(s.cur, purpose, parts...))) {
		return true
	}
	return len(s.prev) > 0 && hmac.Equal([]byte(sig), []byte(computeTestMAC(s.prev, purpose, parts...)))
}

func computeTestMAC(key []byte, purpose string, parts ...string) string {
	mac := hmac.New(sha256.New, key)
	_, _ = fmt.Fprintf(mac, "%d:", len(purpose))
	_, _ = mac.Write([]byte(purpose))
	for _, p := range parts {
		_, _ = fmt.Fprintf(mac, "%d:", len(p))
		_, _ = mac.Write([]byte(p))
	}
	return hex.EncodeToString(mac.Sum(nil))
}

func TestResolveGuestPath(t *testing.T) {
	t.Parallel()
	okCases := map[string]string{
		"/tmp/a":            "/tmp/a",
		"/workspace/b":      "/workspace/b",
		"/home/sandbox/./x": "/home/sandbox/x",
		"app.py":            "/home/sandbox/app.py",
		"sub/dir/file.txt":  "/home/sandbox/sub/dir/file.txt",
		".":                 "/home/sandbox",
	}
	for in, want := range okCases {
		got, err := resolveGuestPath(in)
		if err != nil {
			t.Fatalf("resolveGuestPath(%q) error = %v", in, err)
		}
		if got != want {
			t.Fatalf("resolveGuestPath(%q) = %q, want %q", in, got, want)
		}
	}
	badCases := []string{
		"",
		"../../etc/hosts",
		"sub/../../etc/hosts",
		"/tmp/../etc/hosts",
		"/home/sandbox/..",
		"foo\x00bar",
	}
	for _, in := range badCases {
		if got, err := resolveGuestPath(in); err == nil {
			t.Fatalf("resolveGuestPath(%q) succeeded with %q, want error", in, got)
		}
	}
}

func TestEnvdTokenDomainSeparationAndRotation(t *testing.T) {
	t.Parallel()
	signer := &testSigner{
		cur: []byte("key-v1-32-bytes-0123456789abcdef"),
	}
	sb := types.Sandbox{
		ID:       "sb-1",
		TenantID: "t1",
		Epoch:    "ep-1",
	}

	token := issueEnvdToken(signer, sb)
	principal, epoch, ok := verifyEnvdToken(signer, token, "sb-1")
	if !ok || principal.TenantID != "t1" || principal.SandboxID != "sb-1" || epoch != "ep-1" {
		t.Fatalf("verifyEnvdToken failed: ok=%v p=%+v epoch=%q", ok, principal, epoch)
	}
	if _, _, ok := verifyEnvdToken(signer, token, "sb-2"); ok {
		t.Fatal("token verified for wrong sandbox")
	}
	// Rotate key once: key-v1 becomes previous, token must still validate.
	rotated := &testSigner{
		cur:  []byte("key-v2-32-bytes-0123456789abcdef"),
		prev: signer.cur,
	}
	if _, _, ok := verifyEnvdToken(rotated, token, "sb-1"); !ok {
		t.Fatal("token should stay valid across one offline key rotation")
	}
	// Rotate again: key-v1 evicted, token must be rejected.
	rotated2 := &testSigner{
		cur:  []byte("key-v3-32-bytes-0123456789abcdef"),
		prev: rotated.cur,
	}
	if _, _, ok := verifyEnvdToken(rotated2, token, "sb-1"); ok {
		t.Fatal("token should fail after second rotation")
	}
}

func TestProcessAndFSProtoCodecs(t *testing.T) {
	t.Parallel()
	// Encode EndEvent with negative exit_code using sint32 zigzag.
	envBytes := encodeProcessEventEnvelope(connectCodec{
		isJSON: false,
	}, processEvent{
		End: &processEndEvent{
			ExitCode: -1,
			Exited:   true,
			Status:   "exit status -1",
		},
	})
	num, typ, n := protowire.ConsumeTag(envBytes)
	if num != 1 || typ != protowire.BytesType || n <= 0 {
		t.Fatalf("unexpected envelope tag: %d %d %d", num, typ, n)
	}
	evBytes, _ := protowire.ConsumeBytes(envBytes[n:])
	num, typ, n = protowire.ConsumeTag(evBytes)
	if num != 3 || typ != protowire.BytesType || n <= 0 {
		t.Fatalf("unexpected event tag: %d %d %d", num, typ, n)
	}
	endBytes, _ := protowire.ConsumeBytes(evBytes[n:])
	num, typ, n = protowire.ConsumeTag(endBytes)
	if num != 1 || typ != protowire.VarintType || n <= 0 {
		t.Fatalf("unexpected end exit_code tag: %d %d %d", num, typ, n)
	}
	zz, _ := protowire.ConsumeVarint(endBytes[n:])
	if got := int32(protowire.DecodeZigZag(zz)); got != -1 {
		t.Fatalf("sint32 zigzag decode = %d, want -1", got)
	}

	// Verify EntryInfo proto encoding produces valid wire tags.
	entryResp := encodeSingleEntryResponse(connectCodec{
		isJSON: false,
	}, fsEntryInfo{
		Name:         "hello.txt",
		Type:         fileTypeFile,
		Path:         "/home/sandbox/hello.txt",
		Size:         123,
		Mode:         0o644,
		Permissions:  "-rw-r--r--",
		Owner:        "1000",
		Group:        "1000",
		ModifiedTime: time.Unix(1700000000, 0).UTC(),
	})
	if len(entryResp) == 0 {
		t.Fatal("empty EntryInfo proto encoding")
	}
}

func TestConfigResolveTemplate(t *testing.T) {
	t.Parallel()
	cfg := Config{
		Listen:         "127.0.0.1:8890",
		AllowImageRefs: false,
		DefaultShape: types.Shape{
			VCPUs:     2,
			MemoryMiB: 1024,
			DiskMiB:   2048,
		},
		Templates: []TemplateMapping{
			{
				Alias: "base",
				Image: "team/silo:v1",
				Shape: types.Shape{
					VCPUs:     1,
					MemoryMiB: 512,
					DiskMiB:   1024,
				},
			},
			{
				Alias:      "warm",
				TemplateID: "tpl-abc",
			},
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	if got, ok := cfg.ResolveTemplate(""); !ok || got.Image != "team/silo:v1" || got.Shape.VCPUs != 1 {
		t.Fatalf("empty templateID should resolve base: %+v ok=%v", got, ok)
	}
	if got, ok := cfg.ResolveTemplate("tpl-direct"); !ok || got.TemplateID != "tpl-direct" {
		t.Fatalf("tpl-direct failed: %+v ok=%v", got, ok)
	}
	if got, ok := cfg.ResolveTemplate("warm"); !ok || got.TemplateID != "tpl-abc" {
		t.Fatalf("warm alias failed: %+v ok=%v", got, ok)
	}
	if _, ok := cfg.ResolveTemplate("unknown-img:latest"); ok {
		t.Fatal("unknown template should fail when AllowImageRefs=false")
	}
}

func TestSubdomainRoutingAndTrafficToken(t *testing.T) {
	t.Parallel()
	h := New(Services{}, Config{
		Domain: "silo.example.com",
	})
	cases := []struct {
		host     string
		wantOK   bool
		wantID   string
		wantPort int
	}{
		{"api.silo.example.com", false, "", 0},
		{"sandbox.silo.example.com", false, "", 0},
		{"49983-sb-123.silo.example.com", true, "sb-123", 49983},
		{"8000-sb-123.silo.example.com:8443", true, "sb-123", 8000},
		{"other.example.org", false, "", 0},
	}
	for _, tc := range cases {
		req, _ := http.NewRequest(http.MethodGet, "https://"+tc.host+"/health", nil)
		req.Host = tc.host
		id, port, ok := h.resolveDataPlaneTarget(req)
		if ok != tc.wantOK || id != tc.wantID || port != tc.wantPort {
			t.Fatalf("host %q => (%q, %d, %v), want (%q, %d, %v)", tc.host, id, port, ok, tc.wantID, tc.wantPort, tc.wantOK)
		}
	}

	signer := &testSigner{
		cur: []byte("key-v1-32-bytes-0123456789abcdef"),
	}
	sb := types.Sandbox{
		ID:       "sb-1",
		TenantID: "t1",
		Epoch:    "ep-1",
	}
	trafficTok := issueTrafficToken(signer, sb)
	// trafficAccessToken must NOT be accepted on envd (49983).
	if _, _, ok := verifyEnvdToken(signer, trafficTok, "sb-1"); ok {
		t.Fatal("traffic token must not authenticate envd")
	}
	// trafficAccessToken MUST be accepted on user ports.
	if p, ep, ok := verifyTrafficToken(signer, trafficTok, "sb-1"); !ok || p.SandboxID != "sb-1" || ep != "ep-1" {
		t.Fatalf("verifyTrafficToken failed: ok=%v p=%+v ep=%q", ok, p, ep)
	}
}
