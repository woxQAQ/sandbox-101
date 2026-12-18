package api

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/woxQAQ/silo/types"
)

type request struct {
	*http.Request

	query url.Values
	cap   types.Capability
	key   string
	port  uint16
}

type endpoint func(http.ResponseWriter, *request) (any, error)

var safeRequestID = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")

func requestID(r *http.Request, generate func() string) string {
	if ids := r.Header.Values(HeaderRequestID); len(ids) == 1 && safeRequestID.MatchString(ids[0]) {
		return ids[0]
	}
	if generate != nil {
		if id := generate(); safeRequestID.MatchString(id) {
			return id
		}
	}
	return rand.Text()
}

func dispatch(mux *http.ServeMux, generate func() string, w http.ResponseWriter, r *http.Request) {
	id := requestID(r, generate)
	w.Header().Set(HeaderRequestID, id)
	// ServeMux otherwise redirects unclean paths, potentially reflecting a private query.
	_, pattern := mux.Handler(r)
	if pattern == "" || path.Clean(r.URL.Path) != r.URL.Path || r.Method == http.MethodHead {
		WriteError(w, id, types.NewError(types.ErrCodeNotFound, "api.route", "", nil))
		return
	}
	mux.ServeHTTP(w, r)
}

func route(status int, onInternal func(requestID, pattern string, err error), fn endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Keep engine panics and stack traces off the wire. Once an
		// upgrade is hijacked, its owner closes the connection on exit.
		defer func() {
			if rec := recover(); rec != nil {
				id := w.Header().Get(HeaderRequestID)
				if onInternal != nil {
					onInternal(id, r.Pattern, fmt.Errorf("panic: %v", rec))
				}
				WriteError(w, id, types.NewError(types.ErrCodeInternal, "api.handler", "", nil))
			}
		}()
		req := &request{
			Request: r,
		}
		out, err := fn(w, req)
		if err != nil {
			id := w.Header().Get(HeaderRequestID)
			if onInternal != nil && types.ToAPIError(err, id).Code == types.ErrCodeInternal {
				onInternal(id, r.Pattern, err)
			}
			WriteError(w, id, err)
			return
		}
		if status != http.StatusSwitchingProtocols {
			WriteJSON(w, status, out)
		}
	}
}

func (r *request) parse(allowed ...string) error {
	for _, name := range []string{"id", "digest"} {
		if id := r.PathValue(name); id != "" && (!validID(id) || strings.Contains(id, "/")) {
			return invalid
		}
	}
	if r.Method == http.MethodGet && (r.ContentLength != 0 || len(r.TransferEncoding) > 0) {
		return invalid
	}
	if len(r.Header.Values(HeaderIdempotencyKey)) > 1 {
		return invalid
	}
	var err error
	r.key, err = ParseIdempotencyKey(r.Header.Get(HeaderIdempotencyKey))
	if err != nil {
		return err
	}
	r.query, err = url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return invalid
	}
	for name, values := range r.query {
		if !slices.Contains(allowed, name) {
			return invalid
		}
		switch name {
		case "state", "states", "label", "labels":
		default:
			if len(values) != 1 {
				return invalid
			}
		}
		for _, v := range values {
			if !utf8.ValidString(v) || strings.IndexFunc(v, unicode.IsControl) >= 0 {
				return invalid
			}
		}
	}
	return nil
}

// Decode one bounded JSON object. The path supplies an omitted resource ID,
// but an explicitly supplied ID must agree even on DELETE.
func (r *request) decode(dst any, idField string, query ...string) error {
	if r.parse(query...) != nil || r.ContentLength > MaxRequestBodyBytes {
		return invalid
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, MaxRequestBodyBytes+1))
	if err != nil || int64(len(data)) > MaxRequestBodyBytes || !utf8.Valid(data) {
		return invalid
	}
	if len(data) == 0 && idField != "" {
		data = []byte("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(dst) != nil {
		return invalid
	}
	fields, err := objectFields(data, false)
	if err != nil {
		return err
	}
	if idField != "" {
		id := r.PathValue("id")
		if idField == "digest" {
			id = r.PathValue("digest")
		}
		if fields[idField] != nil {
			var supplied string
			if json.Unmarshal(fields[idField], &supplied) != nil || supplied != id {
				return invalid
			}
		}
	}
	switch v := dst.(type) {
	case *types.SetDrainingRequest:
		if fields["draining"] == nil {
			return invalid
		}
	case *types.SetEgressRequest:
		if fields["egress"] == nil {
			return invalid
		}
	case *types.DestroySandboxRequest:
		if r.query.Has("expected_revision") {
			revision, err := strconv.ParseUint(r.query.Get("expected_revision"), 10, 64)
			if err != nil || fields["expected_revision"] != nil && v.ExpectedRevision != revision {
				return invalid
			}
			v.ExpectedRevision = revision
		}
	}
	if v, ok := dst.(interface{ Validate() error }); ok && v.Validate() != nil {
		return invalid
	}
	return nil
}

var fieldName = regexp.MustCompile("^[a-z][a-z0-9_]*$")

// encoding/json merges duplicate and case-folded fields. Walk only after
// typed decoding has bounded the nesting to the request schema. Labels and
// environment variables are maps with case-sensitive, caller-defined keys.
func objectFields(data []byte, dictionary bool) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, invalid
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		tok, err := dec.Token()
		name, ok := tok.(string)
		if err != nil || !ok || fields[name] != nil {
			return nil, invalid
		}
		if !dictionary && !fieldName.MatchString(name) {
			return nil, invalid
		}
		var value json.RawMessage
		if dec.Decode(&value) != nil {
			return nil, invalid
		}
		// A nil EgressSpec.AllowedHosts marshals as null and means no access.
		if bytes.Equal(value, []byte("null")) && (dictionary || name != "allowed_hosts") {
			return nil, invalid
		}
		if value[0] == '{' {
			if _, err := objectFields(value, name == "labels" || name == "env"); err != nil {
				return nil, err
			}
		}
		fields[name] = value
	}
	if _, err := dec.Token(); err != nil {
		return nil, invalid
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, invalid
	}
	return fields, nil
}
