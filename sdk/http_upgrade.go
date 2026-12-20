package sdk

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
)

const upgradeProtocol = "silo-v1"

// After 101 the transport hands off the socket. Its response body still owns
// any bytes read past the headers. Only reads must pass through that buffer.
type upgradedConn struct {
	net.Conn

	mu     sync.Mutex
	reader io.Reader
}

func (c *upgradedConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reader.Read(p)
}

func (c *upgradedConn) CloseWrite() error {
	if writer, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return writer.CloseWrite()
	}
	return errors.ErrUnsupported
}

func (api endpoint) upgrade(ctx context.Context, path, status string, opts ...CallOption) (net.Conn, error) {
	req, err := api.prepare(ctx, request{
		method: http.MethodGet,
		path:   path,
	}, opts)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", upgradeProtocol)
	var stream net.Conn
	err = api.run(req, func(attempt *http.Request) error {
		var conn net.Conn
		trace := &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				conn = info.Conn
			},
		}
		resp, err := api.streams.RoundTrip(attempt.WithContext(httptrace.WithClientTrace(attempt.Context(), trace)))
		if err != nil {
			return transportError(attempt.Context())
		}
		if err := checkUpgrade(resp, status); err != nil {
			_ = resp.Body.Close()
			return err
		}
		stream = &upgradedConn{
			Conn:   conn,
			reader: resp.Body,
		}
		return nil
	})
	return stream, err
}

func checkUpgrade(resp *http.Response, status string) error {
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return responseError(resp)
	}
	// net/http only supplies a writable body for a valid Connection: Upgrade.
	_, switched := resp.Body.(io.Writer)
	if !switched || resp.Proto != "HTTP/1.1" || len(resp.Header.Values("Upgrade")) != 1 || !strings.EqualFold(resp.Header.Get("Upgrade"), upgradeProtocol) {
		return errors.New("invalid Silo upgrade")
	}
	if len(resp.Header.Values(status)) != 1 {
		return errors.New("invalid workload status")
	}
	if status == "X-Silo-Port-Status" && resp.Header.Get(status) == "refused" {
		return ErrWorkloadPortRefused
	}
	if resp.Header.Get(status) != "ready" {
		return errors.New("workload stream not ready")
	}
	return nil
}
