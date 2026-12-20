package egress

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

var errProxyRequest = errors.New("invalid proxy request")

func readSOCKS(r *bufio.Reader, w io.Writer) (destination, error) {
	d := destination{
		protocol: AuditProtocolSOCKS5,
	}
	var buf [256]byte
	if _, err := io.ReadFull(r, buf[:2]); err != nil || buf[0] != 5 {
		return d, errProxyRequest
	}
	methods := buf[:int(buf[1])]
	if _, err := io.ReadFull(r, methods); err != nil || !bytes.Contains(methods, []byte{0}) {
		_, _ = w.Write([]byte{5, 255})
		return d, errProxyRequest
	}
	if _, err := w.Write([]byte{5, 0}); err != nil {
		return d, err
	}
	if _, err := io.ReadFull(r, buf[:4]); err != nil || !bytes.Equal(buf[:4], []byte{5, 1, 0, 3}) {
		return d, errProxyRequest
	}
	size, err := r.ReadByte()
	if err != nil || size == 0 {
		return d, errProxyRequest
	}
	name := buf[:size]
	if _, err := io.ReadFull(r, name); err != nil {
		return d, err
	}
	host, err := NormalizeExactHost(string(name))
	if err != nil {
		return d, err
	}
	if _, err := io.ReadFull(r, buf[:2]); err != nil {
		return d, err
	}
	d.port = binary.BigEndian.Uint16(buf[:2])
	if d.port == 0 {
		return d, errProxyRequest
	}
	d.host = host
	return d, nil
}

func reject(w io.Writer, socks bool) {
	if socks {
		_, _ = w.Write([]byte{5, 2, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	_, _ = io.WriteString(w, "HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
}

func acceptTunnel(w io.Writer, socks bool) error {
	if socks {
		_, err := w.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
		return err
	}
	_, err := io.WriteString(w, "HTTP/1.1 200 Connection Established\r\n\r\n")
	return err
}

func authority(raw string, defaultPort uint16) (string, uint16, error) {
	name, value, explicit := strings.Cut(raw, ":")
	host, err := NormalizeExactHost(name)
	if err != nil {
		return "", 0, err
	}
	if !explicit {
		return host, defaultPort, nil
	}
	port, err := strconv.ParseUint(value, 10, 16)
	if err != nil || port == 0 {
		return "", 0, errProxyRequest
	}
	return host, uint16(port), nil
}

// net/http replaces Host with the absolute URI authority. Retain the original
// field too so a conflicting Host cannot silently pass domain validation.
func readRequest(r *bufio.Reader) (*http.Request, string, error) {
	const maxHeader = 64 << 10
	var head bytes.Buffer
	var host string
	for {
		line, err := r.ReadSlice('\n')
		if err != nil || head.Len()+len(line) > maxHeader || !bytes.HasSuffix(line, []byte("\r\n")) {
			return nil, "", errProxyRequest
		}
		if line[0] == ' ' || line[0] == '\t' {
			return nil, "", errProxyRequest
		}
		if key, value, ok := bytes.Cut(line, []byte(":")); ok && bytes.EqualFold(key, []byte("Host")) {
			if host != "" {
				return nil, "", errProxyRequest
			}
			host = strings.Trim(string(value[:len(value)-2]), " \t")
			if host == "" {
				return nil, "", errProxyRequest
			}
		}
		head.Write(line)
		if len(line) == 2 {
			break
		}
	}
	// Replaying exactly the header preserves any pipelined ClientHello in r.
	req, err := http.ReadRequest(bufio.NewReader(io.MultiReader(&head, r)))
	if err != nil || req.ProtoMajor != 1 || req.URL.User != nil || req.URL.Opaque != "" {
		return nil, "", errProxyRequest
	}
	if len(req.Trailer) != 0 || req.Header.Get("Upgrade") != "" {
		return nil, "", errProxyRequest
	}
	return req, host, nil
}

func (d destination) matches(raw string) bool {
	host, port, err := authority(raw, d.port)
	return err == nil && d.host == host && d.port == port
}

func readProxyRequest(r *bufio.Reader) (destination, *http.Request, error) {
	d := destination{
		protocol: AuditProtocolHTTP,
		port:     80,
	}
	req, host, err := readRequest(r)
	if err != nil {
		return d, nil, err
	}
	if req.Method == http.MethodConnect {
		d.protocol = AuditProtocolHTTPS
		d.port = 443
		if req.ContentLength != 0 || len(req.TransferEncoding) != 0 || req.RequestURI != req.Host {
			return d, nil, errProxyRequest
		}
	} else if req.URL.Scheme != "http" || req.URL.Host == "" {
		return d, nil, errProxyRequest
	}
	d.host, d.port, err = authority(req.Host, d.port)
	if err != nil || host != "" && !d.matches(host) {
		return d, nil, errProxyRequest
	}
	return d, req, nil
}

func (d destination) innerRequest(r *bufio.Reader) (*http.Request, error) {
	req, host, err := readRequest(r)
	if err != nil || req.Method == http.MethodConnect || !d.matches(host) || !d.matches(req.Host) {
		return nil, errProxyRequest
	}
	if req.URL.IsAbs() && (req.URL.Scheme != "https" || !d.matches(req.URL.Host)) {
		return nil, errProxyRequest
	}
	if !strings.HasPrefix(req.URL.Path, "/") || strings.HasPrefix(req.URL.Path, "//") {
		return nil, errProxyRequest
	}
	req.URL.Scheme = "https"
	req.URL.Host = req.Host
	return req, nil
}
