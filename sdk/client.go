// Package sdk provides Silo control and end-to-end guest RPC clients.
package sdk

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

type closeWriter interface {
	// CloseWrite sends EOF to the peer while leaving the read side open.
	CloseWrite() error
}

// APIError is a structured HTTP error returned by Silo control endpoints.
// ShouldRetry is nil when the server did not emit a Should-Retry header.
type APIError struct {
	StatusCode  int
	Code        string
	Message     string
	ShouldRetry *bool
	RetryAfter  string
}

func parseAPIError(response *http.Response) *APIError {
	apiErr := &APIError{
		StatusCode: response.StatusCode,
		RetryAfter: strings.TrimSpace(response.Header.Get("Retry-After")),
	}
	switch strings.ToLower(strings.TrimSpace(response.Header.Get(types.HeaderShouldRetry))) {
	case "true":
		v := true
		apiErr.ShouldRetry = &v
	case "false":
		v := false
		apiErr.ShouldRetry = &v
	}
	var failure types.APIError
	if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&failure) == nil {
		apiErr.Code = failure.Code
		apiErr.Message = failure.Message
	}
	return apiErr
}

func (e *APIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("silo HTTP %d", e.StatusCode)
}

type Client struct {
	Endpoint string
	Token    string
	Tenant   string
	HTTP     *http.Client
	TLS      *tls.Config
}

func New(endpoint, token string) *Client {
	return &Client{
		Endpoint: strings.TrimRight(endpoint, "/"),
		Token:    token,
		HTTP: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// controlRequest describes one control-plane HTTP message. Authentication and
// transport remain attached to the client that sends it.
type controlRequest struct {
	Method string
	Path   string
	Key    string
	Body   any
}

func (c *Client) httpClient() *http.Client {
	base := c.HTTP
	if base == nil {
		base = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	if c.TLS == nil {
		return base
	}
	if transport, ok := base.Transport.(*http.Transport); ok && transport != nil {
		if transport.TLSClientConfig != nil {
			return base
		}
		cloned := transport.Clone()
		cloned.TLSClientConfig = c.TLS.Clone()
		out := *base
		out.Transport = cloned
		return &out
	}
	if base.Transport != nil {
		return base
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = c.TLS.Clone()
	out := *base
	out.Transport = transport
	return &out
}

func call[T any](ctx context.Context, c *Client, message controlRequest) (T, error) {
	method, path, key, body := message.Method, message.Path, message.Key, message.Body
	var result T
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return result, err
		}
		reader = bytes.NewReader(payload)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.Endpoint+path, reader)
	if err != nil {
		return result, err
	}
	request.Header.Set("Authorization", "Bearer "+c.Token)
	if c.Tenant != "" {
		request.Header.Set("X-Tenant-ID", c.Tenant)
	}
	request.Header.Set("Content-Type", "application/json")
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	response, err := c.httpClient().Do(request)
	if err != nil {
		return result, err
	}
	defer func() {
		_ = response.Body.Close()
	}()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return result, parseAPIError(response)
	}
	if response.StatusCode == http.StatusNoContent {
		return result, nil
	}
	err = json.NewDecoder(response.Body).Decode(&result)
	return result, err
}

func (c *Client) Claim(ctx context.Context, key string, request types.ClaimSandboxRequest) (types.SandboxDelivery, error) {
	return call[types.SandboxDelivery](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/claim",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) Configure(
	ctx context.Context,
	id, key string,
	request types.ConfigureSandboxRequest,
) (types.Sandbox, error) {
	return call[types.Sandbox](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(id) + "/configure",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) Renew(
	ctx context.Context,
	id, key string,
	request types.RenewSandboxRequest,
) (types.Sandbox, error) {
	return call[types.Sandbox](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(id) + "/renew",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) Checkpoint(
	ctx context.Context,
	id, key string,
	request types.CreateCheckpointRequest,
) (types.Checkpoint, error) {
	return call[types.Checkpoint](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(id) + "/checkpoint",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) Pause(ctx context.Context, id, key string) (types.Sandbox, error) {
	return call[types.Sandbox](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(id) + "/pause",
		Key:    key,
	})
}

func (c *Client) Resume(ctx context.Context, id, key string) (types.Sandbox, error) {
	return call[types.Sandbox](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(id) + "/resume",
		Key:    key,
	})
}

func (c *Client) Release(ctx context.Context, id, key string) (types.Sandbox, error) {
	return call[types.Sandbox](ctx, c, controlRequest{
		Method: "DELETE",
		Path:   "/v1/sandboxes/" + url.PathEscape(id),
		Key:    key,
	})
}

func (c *Client) Fork(ctx context.Context, id, key string, request types.ForkRequest) (types.ForkDelivery, error) {
	return call[types.ForkDelivery](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(id) + "/fork",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) Status(ctx context.Context) (types.NodeStatus, error) {
	return call[types.NodeStatus](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/status",
	})
}

func (c *Client) Drain(ctx context.Context) (types.DrainResult, error) {
	return call[types.DrainResult](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/node/drain",
	})
}

func (c *Client) List(ctx context.Context) ([]types.Sandbox, error) {
	return call[[]types.Sandbox](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/sandboxes",
	})
}

func (c *Client) Get(ctx context.Context, id string) (types.Sandbox, error) {
	return call[types.Sandbox](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/sandboxes/" + url.PathEscape(id),
	})
}

// CreateTemplate synchronously builds and publishes a tenant template from an
// image digest, shape, and optional warmup command.
func (c *Client) CreateTemplate(
	ctx context.Context,
	key string,
	request types.CreateTemplateRequest,
) (types.Template, error) {
	return call[types.Template](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/templates",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) Templates(ctx context.Context) ([]types.Template, error) {
	return call[[]types.Template](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/templates",
	})
}

func (c *Client) GetTemplate(ctx context.Context, id string) (types.Template, error) {
	return call[types.Template](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/templates/" + url.PathEscape(id),
	})
}

func (c *Client) DeleteTemplate(ctx context.Context, id, key string) error {
	_, err := call[struct{}](ctx, c, controlRequest{
		Method: "DELETE",
		Path:   "/v1/templates/" + url.PathEscape(id),
		Key:    key,
	})
	return err
}

func (c *Client) ForkTemplate(
	ctx context.Context,
	id, key string,
	request types.ForkRequest,
) (types.ForkDelivery, error) {
	return call[types.ForkDelivery](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/templates/" + url.PathEscape(id) + "/fork",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) Checkpoints(ctx context.Context) ([]types.Checkpoint, error) {
	return call[[]types.Checkpoint](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/checkpoints",
	})
}

func (c *Client) GetCheckpoint(ctx context.Context, id string) (types.Checkpoint, error) {
	return call[types.Checkpoint](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/checkpoints/" + url.PathEscape(id),
	})
}

func (c *Client) DeleteCheckpoint(ctx context.Context, id, key string) error {
	_, err := call[struct{}](ctx, c, controlRequest{
		Method: "DELETE",
		Path:   "/v1/checkpoints/" + url.PathEscape(id),
		Key:    key,
	})
	return err
}

func (c *Client) ClaimCheckpoint(ctx context.Context, id, key string, request types.ClaimCheckpointRequest) (types.SandboxDelivery, error) {
	return call[types.SandboxDelivery](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/checkpoints/" + url.PathEscape(id) + "/claim",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) ForkCheckpoint(
	ctx context.Context,
	id, key string,
	request types.ForkRequest,
) (types.ForkDelivery, error) {
	return call[types.ForkDelivery](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/checkpoints/" + url.PathEscape(id) + "/fork",
		Key:    key,
		Body:   request,
	})
}

func (c *Client) PutTenant(ctx context.Context, tenant types.Tenant) (types.Tenant, error) {
	return call[types.Tenant](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/tenants",
		Body:   tenant,
	})
}

// CreateCredentials freezes one immutable host-only credential version. Claim
// and configure requests reference the returned version instead of carrying
// secret values.
func (c *Client) CreateCredentials(ctx context.Context, credentials types.CredentialsRequest) (types.CredentialsVersion, error) {
	return call[types.CredentialsVersion](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/credentials",
		Body:   credentials,
	})
}

// PreviewLink is the signed preview path returned by POST /v1/sandboxes/:id/preview.
type PreviewLink struct {
	URL string `json:"url"`
}

// Preview issues a lease-bounded signed preview URL path for a guest loopback port.
func (c *Client) Preview(ctx context.Context, sandboxID string, port int, ttlSeconds int64) (PreviewLink, error) {
	query := fmt.Sprintf("?port=%d", port)
	if ttlSeconds > 0 {
		query += fmt.Sprintf("&ttl_seconds=%d", ttlSeconds)
	}
	return call[PreviewLink](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(sandboxID) + "/preview" + query,
	})
}

// Connection speaks the length-delimited Silo guest RPC protocol over an
// upgraded sandbox stream. Use Forward or RawConn to switch to a raw byte
// stream after negotiating port forwarding.
type Connection struct {
	conn net.Conn

	// The token owns the stream and RPC counter, including cancellation cleanup.
	once     sync.Once
	admit    chan struct{}
	next     uint64
	unusable bool
}

func (c *Connection) acquire(ctx context.Context) error {
	c.once.Do(func() {
		c.admit = make(chan struct{}, 1)
		c.admit <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.admit:
	}
	if c.unusable {
		c.release()
		return errors.New("connection was closed by a canceled or aborted call")
	}
	if err := ctx.Err(); err != nil {
		c.release()
		return err
	}
	return nil
}

func (c *Connection) release() {
	c.admit <- struct{}{}
}

func (c *Client) Connect(ctx context.Context, id string) (*Connection, error) {
	endpoint, err := url.Parse(c.Endpoint)
	if err != nil {
		return nil, err
	}
	if endpoint.Scheme != "http" && endpoint.Scheme != "https" {
		return nil, errors.New("HTTP(S) endpoint required")
	}
	conn, err := c.dialEndpoint(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/v1/sandboxes/" + url.PathEscape(id) + "/connect"
	request := &http.Request{
		Method: "GET",
		URL:    endpoint,
		Host:   endpoint.Host,
		Header: make(http.Header),
	}
	request.Header.Set("Authorization", "Bearer "+c.Token)
	if c.Tenant != "" {
		request.Header.Set("X-Tenant-ID", c.Tenant)
	}
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Upgrade", "sandbox-v1")
	if err = request.Write(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, request)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if response.StatusCode != 101 || !strings.EqualFold(response.Header.Get("Upgrade"), "sandbox-v1") {
		defer func() {
			_ = response.Body.Close()
		}()
		defer func() {
			_ = conn.Close()
		}()
		return nil, parseAPIError(response)
	}
	return &Connection{
		conn: &bufferedConn{
			Conn:   conn,
			reader: reader,
		},
	}, nil
}

func (c *Client) dialEndpoint(ctx context.Context, endpoint *url.URL) (net.Conn, error) {
	address := endpoint.Host
	if endpoint.Port() == "" {
		port := "80"
		if endpoint.Scheme == "https" {
			port = "443"
		}
		address = net.JoinHostPort(endpoint.Hostname(), port)
	}
	if endpoint.Scheme != "https" {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	config := c.TLS
	if config != nil {
		config = config.Clone()
	} else {
		config = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}
	if config.ServerName == "" {
		config.ServerName = endpoint.Hostname()
	}
	return (&tls.Dialer{
		NetDialer: &net.Dialer{},
		Config:    config,
	}).DialContext(ctx, "tcp", address)
}

type bufferedConn struct {
	net.Conn

	reader *bufio.Reader
}

func (c *bufferedConn) Read(buffer []byte) (int, error) {
	return c.reader.Read(buffer)
}

func (c *bufferedConn) CloseWrite() error {
	if half, ok := c.Conn.(closeWriter); ok {
		return half.CloseWrite()
	}
	return errors.New("connection does not support half-close")
}

// Call serializes requests and consumes bounded frames with downstream backpressure.
// Guest errors retain their structured error_code in the returned params.
func (c *Connection) Call(ctx context.Context, method string, params map[string]any, consume func(*protocol.Frame) error) (map[string]any, error) {
	if err := c.acquire(ctx); err != nil {
		return nil, err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.Close()
		close(done)
	})
	defer func() {
		if !stop() {
			<-done
			c.unusable = true
		}
		c.release()
	}()
	c.next++
	id := fmt.Sprint(c.next)
	if err := protocol.WriteFrame(c.conn, &protocol.Frame{
		ID:     id,
		Method: method,
		Params: params,
		EOF:    true,
	}); err != nil {
		c.unusable = true
		return nil, err
	}
	for {
		frame, err := protocol.ReadFrame(c.conn)
		if err != nil {
			c.unusable = true
			return nil, err
		}
		if frame.ID != id {
			c.unusable = true
			return nil, errors.New("unexpected RPC id")
		}
		values := frame.Params
		if values == nil {
			values = map[string]any{}
		}
		if frame.Error != "" {
			return values, errors.New(frame.Error)
		}
		if consume != nil {
			if err = consume(frame); err != nil {
				c.unusable = true
				_ = c.Close()
				return nil, err
			}
		}
		if frame.EOF {
			return values, nil
		}
	}
}

func (c *Connection) Info(ctx context.Context) (map[string]any, error) {
	return c.Call(ctx, "info", nil, nil)
}

func (c *Connection) Exec(ctx context.Context, command string, stdout, stderr io.Writer) (int, error) {
	params, err := c.Call(ctx, "exec", map[string]any{
		"command": command,
	}, func(frame *protocol.Frame) error {
		if len(frame.Data) == 0 {
			return nil
		}
		output := stdout
		if frame.Params["stream"] == "stderr" {
			output = stderr
		}
		if output == nil {
			output = io.Discard
		}
		_, err := output.Write(frame.Data)
		return err
	})
	if err != nil {
		return -1, err
	}
	code, ok := params["exit_code"].(float64)
	if !ok {
		return -1, errors.New("guest omitted exit code")
	}
	return int(code), nil
}

func (c *Connection) ReadFile(ctx context.Context, path string) ([]byte, error) {
	var buf bytes.Buffer
	_, err := c.Call(ctx, "fs_read", map[string]any{
		"path": path,
	}, func(frame *protocol.Frame) error {
		_, werr := buf.Write(frame.Data)
		return werr
	})
	return buf.Bytes(), err
}

func (c *Connection) WriteFile(ctx context.Context, path string, data []byte, mode uint32) error {
	if err := c.acquire(ctx); err != nil {
		return err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.Close()
		close(done)
	})
	defer func() {
		if !stop() {
			<-done
			c.unusable = true
		}
		c.release()
	}()
	c.next++
	id := fmt.Sprint(c.next)
	params := map[string]any{
		"path": path,
	}
	if mode != 0 {
		params["mode"] = mode
	}
	if len(data) <= protocol.ChunkSize {
		if err := protocol.WriteFrame(c.conn, &protocol.Frame{
			ID:     id,
			Method: "fs_write",
			Params: params,
			Data:   data,
			EOF:    true,
		}); err != nil {
			c.unusable = true
			return err
		}
	} else {
		if err := protocol.WriteFrame(c.conn, &protocol.Frame{
			ID:     id,
			Method: "fs_write",
			Params: params,
			EOF:    false,
		}); err != nil {
			c.unusable = true
			return err
		}
		for offset := 0; offset < len(data); {
			end := min(offset+protocol.ChunkSize, len(data))
			if err := protocol.WriteFrame(c.conn, &protocol.Frame{
				ID:   id,
				Data: data[offset:end],
				EOF:  end == len(data),
			}); err != nil {
				c.unusable = true
				return err
			}
			offset = end
		}
	}
	for {
		frame, err := protocol.ReadFrame(c.conn)
		if err != nil {
			c.unusable = true
			return err
		}
		if frame.ID != id {
			c.unusable = true
			return errors.New("unexpected RPC id")
		}
		if frame.Error != "" {
			return errors.New(frame.Error)
		}
		if frame.EOF {
			return nil
		}
	}
}

func (c *Connection) Stat(ctx context.Context, path string) (map[string]any, error) {
	return c.Call(ctx, "fs_stat", map[string]any{
		"path": path,
	}, nil)
}

func (c *Connection) ListDir(ctx context.Context, path string) (map[string]any, error) {
	return c.Call(ctx, "fs_list", map[string]any{
		"path": path,
	}, nil)
}

func (c *Connection) Remove(ctx context.Context, path string, recursive bool) error {
	_, err := c.Call(ctx, "fs_rm", map[string]any{
		"path":      path,
		"recursive": recursive,
	}, nil)
	return err
}

// Forward negotiates a guest TCP port forward and switches this connection
// into raw stream mode. Subsequent RPC calls on this Connection fail; the
// caller owns the returned net.Conn.
func (c *Connection) Forward(ctx context.Context, port int) (net.Conn, error) {
	if err := c.acquire(ctx); err != nil {
		return nil, err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.Close()
		close(done)
	})
	defer func() {
		if !stop() {
			<-done
		}
		c.unusable = true
		c.release()
	}()
	c.next++
	id := fmt.Sprint(c.next)
	if err := protocol.WriteFrame(c.conn, &protocol.Frame{
		ID:     id,
		Method: "port_forward",
		Params: map[string]any{
			"port": port,
		},
		EOF: true,
	}); err != nil {
		return nil, err
	}
	ready, err := protocol.ReadFrame(c.conn)
	if err != nil {
		return nil, err
	}
	if ready.ID != id {
		return nil, errors.New("unexpected RPC id")
	}
	if ready.Error != "" {
		return nil, errors.New(ready.Error)
	}
	if ready.EOF || ready.Params["ready"] != true {
		return nil, errors.New("guest rejected port forward")
	}
	return c.conn, nil
}

// RawConn detaches the underlying byte stream for callers that negotiated raw
// mode manually via Send/Receive. Further RPC Call attempts on c are rejected.
func (c *Connection) RawConn() net.Conn {
	c.once.Do(func() {
		c.admit = make(chan struct{}, 1)
		c.admit <- struct{}{}
	})
	<-c.admit
	c.unusable = true
	c.admit <- struct{}{}
	return c.conn
}

// Send and Receive expose frames while the caller owns the connection exclusively.
func (c *Connection) Send(frame *protocol.Frame) error {
	return protocol.WriteFrame(c.conn, frame)
}

func (c *Connection) Receive() (*protocol.Frame, error) {
	return protocol.ReadFrame(c.conn)
}

func (c *Connection) Close() error {
	return c.conn.Close()
}

func (c *Connection) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *Connection) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *Connection) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

func (c *Connection) CloseWrite() error {
	if half, ok := c.conn.(closeWriter); ok {
		return half.CloseWrite()
	}
	return errors.New("connection does not support half-close")
}
