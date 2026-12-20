package egress

import (
	"bufio"
	"io"
	"net/http"
	"strings"
)

type scrubber struct {
	source   *bufio.Reader
	byFirst  map[byte][]string
	covered  int
	marker   string
	terminal error
}

// NewScrubbingReader masks the union of overlapping matches in the original
// bytes. Lookahead is bounded by the longest credential or the read buffer.
func NewScrubbingReader(r io.Reader, secrets []string) io.Reader {
	byFirst := make(map[byte][]string)
	longest := 0
	for _, secret := range secrets {
		if secret != "" {
			byFirst[secret[0]] = append(byFirst[secret[0]], secret)
			longest = max(longest, len(secret))
		}
	}
	if longest == 0 {
		return r
	}
	return &scrubber{
		source:  bufio.NewReaderSize(r, max(4096, longest)),
		byFirst: byFirst,
	}
}

func (s *scrubber) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		if s.marker != "" {
			written := copy(p[n:], s.marker)
			s.marker = s.marker[written:]
			n += written
			continue
		}
		if s.source.Buffered() == 0 {
			if s.terminal != nil {
				return n, s.terminal
			}
			if n > 0 {
				break
			}
		}
		first, err := s.source.Peek(1)
		if err != nil {
			return n, err
		}
		b := first[0]
		width, ready := s.match(b, n == 0)
		if !ready {
			break
		}
		// Keep checking starts inside a match: a later match can extend it.
		if s.covered == 0 {
			if width == 0 {
				p[n] = b
				n++
			} else {
				s.marker = RedactedMarker
			}
		}
		s.covered = max(0, s.covered-1, width-1)
		_, _ = s.source.Discard(1)
	}
	return n, nil
}

func (s *scrubber) match(b byte, canRead bool) (int, bool) {
	width := s.covered
	for _, secret := range s.byFirst[b] {
		if len(secret) <= width {
			continue
		}
		matched := 0
		for matched < len(secret) {
			available := min(len(secret), s.source.Buffered())
			prefix, _ := s.source.Peek(available)
			if string(prefix[matched:]) != secret[matched:available] {
				break
			}
			matched = available
			if matched == len(secret) {
				width = matched
				break
			}
			if s.terminal != nil {
				break
			}
			if !canRead {
				return 0, false
			}
			// Peek consumes a pending read error. Deliver it after the tail.
			_, s.terminal = s.source.Peek(matched + 1)
		}
	}
	return width, true
}

// ScrubHeader masks each response header value independently. A reflected
// field name must be dropped because the marker is not a valid HTTP token.
func ScrubHeader(h http.Header, secrets []string) {
	containsSecret := func(value string) bool {
		for _, secret := range secrets {
			if secret != "" && strings.Contains(value, secret) {
				return true
			}
		}
		return false
	}
	for name, values := range h {
		if containsSecret(name) {
			delete(h, name)
			continue
		}
		for i, value := range values {
			if containsSecret(value) {
				reader := NewScrubbingReader(strings.NewReader(value), secrets)
				clean, _ := io.ReadAll(reader)
				values[i] = string(clean)
			}
		}
	}
}
