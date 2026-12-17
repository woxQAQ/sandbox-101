package egress

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/woxQAQ/silo/types"
)

var (
	errInjection     = errors.New("invalid credential destination or rule")
	errInjectionBody = errors.New("credential substitution body unavailable or too large")
)

// ApplySecretRules takes the rules selected for one verified HTTPS destination.
// It returns sorted, unique canonical header names for audit. On failure
// the request must be discarded, as its body may have been consumed.
func ApplySecretRules(req *http.Request, rules []types.SecretRule, maxBodyBytes int64) ([]string, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	if req == nil || req.URL == nil || req.URL.Scheme != "https" {
		return nil, errInjection
	}
	u := *req.URL
	if u.User != nil || u.Opaque != "" || req.Method == http.MethodConnect {
		return nil, errInjection
	}
	host, port, err := authority(u.Host, 443)
	if err != nil {
		return nil, errInjection
	}
	name, requestPort, err := authority(req.Host, 443)
	if err != nil || name != host || port != requestPort {
		return nil, errInjection
	}
	if err := (types.SecretBundle{
		Rules: rules,
	}).Validate(); err != nil {
		return nil, errInjection
	}
	headers := make(http.Header)
	var pairs []string
	for _, rule := range rules {
		if rule.Host != host {
			return nil, errInjection
		}
		if rule.Kind == types.SecretInjectionHeader {
			if !injectable(rule.Header) {
				return nil, errInjection
			}
			headers.Set(rule.Header, rule.Value)
		} else {
			pairs = append(pairs, rule.Placeholder, rule.Value)
		}
	}
	// Apply substitutions only to guest input, never to injected values.
	sub := substitution{
		remaining: DefaultMaxPlaceholderBodyBytes,
	}
	if len(pairs) > 0 {
		sub.replacer = strings.NewReplacer(pairs...)
		if err := sub.replaceURL(&u); err != nil {
			return nil, err
		}
	}
	names, err := sub.injectHeaders(req.Header, headers)
	if err != nil {
		return nil, err
	}
	if sub.replacer != nil {
		if err := replaceBody(req, sub.replacer, maxBodyBytes); err != nil {
			return nil, err
		}
	}
	req.Header, req.URL = headers, &u
	return names, nil
}

func injectable(key string) bool {
	switch http.CanonicalHeaderKey(key) {
	case "Forwarded", "X-Forwarded-Host", "X-Forwarded-Port", "X-Forwarded-Proto", "X-Original-Url", "X-Rewrite-Url":
		return false
	}
	return types.ValidateInjectionHeader(key) == nil
}

type substitution struct {
	replacer  *strings.Replacer
	remaining int64
}

func (s *substitution) injectHeaders(src, dst http.Header) ([]string, error) {
	var names []string
	for key := range dst {
		names = append(names, key)
	}
	overrides := dst.Clone()
	for key, values := range src {
		name := http.CanonicalHeaderKey(key)
		if _, ok := overrides[name]; ok {
			continue
		}
		dst[key] = values
		if s.replacer == nil || !injectable(key) {
			continue
		}
		out := slices.Clone(values)
		for i, value := range values {
			next, err := s.replace(value)
			if err != nil {
				return nil, err
			}
			out[i] = next
			if next != value {
				names = append(names, name)
			}
		}
		dst[key] = out
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// Decode and escape individual components so a credential cannot add path
// segments or query fields. Preserve untouched escapes, order and duplicate keys.
func (s *substitution) replaceURL(u *url.URL) error {
	segments := strings.Split(u.EscapedPath(), "/")
	for i, raw := range segments {
		part, err := url.PathUnescape(raw)
		if err != nil {
			return errInjection
		}
		next, err := s.replace(part)
		if err != nil {
			return err
		}
		if next != part {
			if next == "." || next == ".." {
				return errInjection
			}
			segments[i] = url.PathEscape(next)
		}
	}
	u.RawPath = strings.Join(segments, "/")
	u.Path, _ = url.PathUnescape(u.RawPath)
	fields := strings.Split(u.RawQuery, "&")
	for i, field := range fields {
		parts := strings.SplitN(field, "=", 2)
		for j, raw := range parts {
			part, err := url.QueryUnescape(raw)
			if err != nil {
				return errInjection
			}
			next, err := s.replace(part)
			if err != nil {
				return err
			}
			if next != part {
				parts[j] = url.QueryEscape(next)
			}
		}
		fields[i] = strings.Join(parts, "=")
	}
	u.RawQuery = strings.Join(fields, "&")
	return nil
}

// Share one expansion budget across the request target and all header values.
func (s *substitution) replace(value string) (string, error) {
	out := boundedText{
		limit: s.remaining,
	}
	if _, err := s.replacer.WriteString(&out, value); err != nil {
		return "", errInjection
	}
	s.remaining -= int64(out.data.Len())
	return out.data.String(), nil
}

type boundedText struct {
	data  strings.Builder
	limit int64
}

func (b *boundedText) Write(p []byte) (int, error) {
	if int64(len(p)) > b.limit-int64(b.data.Len()) {
		return 0, errInjectionBody
	}
	return b.data.Write(p)
}

func replaceBody(req *http.Request, replace *strings.Replacer, limit int64) error {
	if req.Body == nil || req.Body == http.NoBody {
		return nil
	}
	if limit < 0 || req.ContentLength > limit {
		return errInjectionBody
	}
	body, err := io.ReadAll(http.MaxBytesReader(nil, req.Body, limit))
	if err != nil {
		return errInjectionBody
	}
	out := boundedText{
		limit: limit,
	}
	if _, err := replace.WriteString(&out, string(body)); err != nil {
		return errInjectionBody
	}
	if err := req.Body.Close(); err != nil {
		return errInjectionBody
	}
	req.Body = io.NopCloser(strings.NewReader(out.data.String()))
	req.ContentLength = int64(out.data.Len())
	req.GetBody = nil
	return nil
}
