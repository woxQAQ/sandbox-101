package egress

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/woxQAQ/silo/types"
)

func TestSecretDestination(t *testing.T) {
	rule := types.SecretRule{
		Host:   "api.example",
		Kind:   types.SecretInjectionHeader,
		Header: "Authorization",
		Value:  "private",
	}
	for _, tc := range []struct {
		target   string
		host     string
		ruleHost string
	}{
		{"http://api.example", "api.example", rule.Host},
		{"https://api.example", "api.example.evil", rule.Host},
		{"https://evil.example", "api.example", rule.Host},
		{"https://api.example:8443", "api.example", rule.Host},
		{"https://api.example", "api.example", "*.example"},
		{"https://api.example", "api.example", "other.example"},
		{"https://user@api.example", "api.example", rule.Host},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.target, nil)
		req.Host = tc.host
		second := rule
		second.Host = tc.ruleHost
		names, err := ApplySecretRules(req, []types.SecretRule{rule, second}, 0)
		if err == nil || len(names) != 0 || req.Header.Get(rule.Header) != "" || strings.Contains(err.Error(), rule.Value) {
			t.Errorf("unsafe destination accepted or exposed credentials for %+v", tc)
		}
	}
}

func TestSecretSubstitution(t *testing.T) {
	const host = "api.example"
	const key = "a/b?&+"
	rules := []types.SecretRule{
		{
			Host:        host,
			Kind:        types.SecretInjectionPlaceholder,
			Placeholder: "KEY",
			Value:       key,
		},
		{
			Host:   host,
			Kind:   types.SecretInjectionHeader,
			Header: "authorization",
			Value:  "Bearer KEY",
		},
	}
	req := httptest.NewRequest(http.MethodPost, "https://API.EXAMPLE.:443/a%2Fb/%4bEY?q=KEY&q=%2f&flag", strings.NewReader("KEY:KEY"))
	req.Host = host
	req.Header["authorization"] = []string{"guest"}
	req.Header.Add("X-Key", "KEY")
	req.Header.Add("X-Key", "prefix KEY")
	names, err := ApplySecretRules(req, rules, 13)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, []string{"Authorization", "X-Key"}) || len(req.Header) != 2 {
		t.Fatalf("unexpected audit names or duplicate override %v", names)
	}
	if req.Header.Get("Authorization") != "Bearer KEY" || !slices.Equal(req.Header.Values("X-Key"), []string{key, "prefix " + key}) {
		t.Fatal("header overwrite or substitution failed")
	}
	if req.URL.RequestURI() != "/a%2Fb/a%2Fb%3F&+?q=a%2Fb%3F%26%2B&q=%2f&flag" {
		t.Fatal("substitution changed path or query structure")
	}
	body, err := io.ReadAll(req.Body)
	if err != nil || string(body) != key+":"+key || int64(len(body)) != req.ContentLength {
		t.Fatal("incorrect substituted body or length")
	}
}

func TestSecretControlHeaders(t *testing.T) {
	for _, key := range []string{
		"Host",
		"cOntent-LENGTH",
		"Transfer-Encoding",
		"Trailer",
		"Connection",
		"X-Forwarded-Host",
		"Bad\r\nName",
	} {
		req := httptest.NewRequest(http.MethodGet, "https://api.example", nil)
		req.Header.Set(key, "TOKEN")
		rule := types.SecretRule{
			Host:        req.Host,
			Kind:        types.SecretInjectionPlaceholder,
			Placeholder: "TOKEN",
			Value:       "private",
		}
		names, err := ApplySecretRules(req, []types.SecretRule{rule}, 0)
		if err != nil || len(names) > 0 || req.Header.Get(key) != "TOKEN" {
			t.Errorf("substitution affected %q", key)
		}
		rule.Kind, rule.Header, rule.Placeholder = types.SecretInjectionHeader, key, ""
		if _, err := ApplySecretRules(req, []types.SecretRule{rule}, 0); err == nil {
			t.Errorf("allowed direct overwrite of %q", key)
		}
	}
}

func TestSecretBodyLimit(t *testing.T) {
	for _, body := range []io.Reader{
		strings.NewReader("12345"),
		strings.NewReader("xx"),
		iotest.ErrReader(errors.New("private")),
	} {
		req := httptest.NewRequest(http.MethodPost, "https://api.example/x", body)
		req.ContentLength = -1
		req.Header.Set("X-Key", "x")
		rule := types.SecretRule{
			Host:        req.Host,
			Kind:        types.SecretInjectionPlaceholder,
			Placeholder: "x",
			Value:       "private",
		}
		_, err := ApplySecretRules(req, []types.SecretRule{rule}, 4)
		if err == nil || strings.Contains(err.Error(), rule.Value) || req.URL.Path != "/x" || req.Header.Get("X-Key") != "x" {
			t.Fatal("unreadable or oversized body exposed credentials")
		}
	}
}

func TestScrubOverlappingReflections(t *testing.T) {
	secrets := []string{"", "ab", "abc", "bcde", "def", "aba", "xy"}
	const raw = "\x00abcdef:ababa:xyxy:x"
	const want = "\x00" + RedactedMarker + ":" + RedactedMarker + ":" + RedactedMarker + RedactedMarker + ":x"
	for split := range len(raw) + 1 {
		src := io.MultiReader(strings.NewReader(raw[:split]), strings.NewReader(raw[split:]))
		r := NewScrubbingReader(iotest.DataErrReader(src), secrets)
		out, err := io.ReadAll(iotest.OneByteReader(r))
		if err != nil || string(out) != want {
			t.Fatalf("split %d gave %q, %v", split, out, err)
		}
	}
	h := http.Header{
		"X-Reflection": {raw, "abcdef", "unchanged"},
		"X-abcdef":     {"value"},
	}
	ScrubHeader(h, secrets)
	if len(h) != 1 || !slices.Equal(h.Values("X-Reflection"), []string{want, RedactedMarker, "unchanged"}) {
		t.Fatal("header reflections escaped redaction")
	}
}

func TestScrubReadError(t *testing.T) {
	failure := errors.New("interrupted")
	input := io.MultiReader(strings.NewReader("-secret:sec"), iotest.ErrReader(failure))
	r := NewScrubbingReader(iotest.OneByteReader(input), []string{"secret", "secret-long"})
	out, err := io.ReadAll(r)
	if !errors.Is(err, failure) || string(out) != "-"+RedactedMarker+":sec" {
		t.Fatalf("lost partial tail or read error %q, %v", out, err)
	}
}

func TestScrubLongWindow(t *testing.T) {
	secret := strings.Repeat("z", 8192) + "!"
	source := strings.NewReader("prefix" + secret + "tail")
	r := NewScrubbingReader(source, []string{secret})
	buf := make([]byte, 6)
	if _, err := io.ReadFull(r, buf); err != nil || source.Len() == 0 || !bytes.Equal(buf, []byte("prefix")) {
		t.Fatal("safe prefix was not streamed")
	}
	if tail, err := io.ReadAll(r); err != nil || string(tail) != RedactedMarker+"tail" {
		t.Fatal("long credential crossed the scrub window")
	}
}
