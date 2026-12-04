// Package sdk provides Haven control and end-to-end guest RPC clients.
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

	"github.com/woxQAQ/haven/protocol"
	"github.com/woxQAQ/haven/types"
)

type closeWriter interface {
	// CloseWrite sends EOF to the peer while leaving the read side open.
	CloseWrite() error
}

// APIError is a structured HTTP error returned by Haven control endpoints.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("haven HTTP %d", e.StatusCode)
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
	response, err := c.HTTP.Do(request)
	if err != nil {
		return result, err
	}
	defer func() {
		_ = response.Body.Close()
	}()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var failure types.ApiError
		if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&failure) != nil {
			return result, &APIError{
				StatusCode: response.StatusCode,
			}
		}
		return result, &APIError{
			StatusCode: response.StatusCode,
			Code:       failure.Code,
			Message:    failure.Message,
		}
	}
	err = json.NewDecoder(response.Body).Decode(&result)
	return result, err
}

func (c *Client) Claim(ctx context.Context, key string, command types.Command) (types.Result, error) {
	return call[types.Result](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes",
		Key:    key,
		Body:   command,
	})
}

func (c *Client) Change(ctx context.Context, id, key string, command types.Command) (types.Result, error) {
	if command.Action == "release" {
		return call[types.Result](ctx, c, controlRequest{
			Method: "DELETE",
			Path:   "/v1/sandboxes/" + url.PathEscape(id),
			Key:    key,
			Body:   command,
		})
	}
	return call[types.Result](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/sandboxes/" + url.PathEscape(id) + "/" + url.PathEscape(command.Action),
		Key:    key,
		Body:   command,
	})
}

func (c *Client) Status(ctx context.Context) (types.NodeStatus, error) {
	return call[types.NodeStatus](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/status",
	})
}

func (c *Client) Drain(ctx context.Context) (map[string]bool, error) {
	return call[map[string]bool](ctx, c, controlRequest{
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

func (c *Client) Operation(ctx context.Context, id string) (types.Operation, error) {
	return call[types.Operation](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/operations/" + url.PathEscape(id),
	})
}

func (c *Client) ForkCheckpoint(ctx context.Context, id, key string, command types.Command) (types.Result, error) {
	return call[types.Result](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/checkpoints/" + url.PathEscape(id) + "/fork",
		Key:    key,
		Body:   command,
	})
}

func (c *Client) DeleteCheckpoint(ctx context.Context, id, key string) (types.Result, error) {
	return call[types.Result](ctx, c, controlRequest{
		Method: "DELETE",
		Path:   "/v1/checkpoints/" + url.PathEscape(id),
		Key:    key,
	})
}

// Build admits a golden-snapshot build from an image digest and shape. The
// completed operation delivers the published snapshot as its checkpoint.
func (c *Client) Build(ctx context.Context, key string, command types.Command) (types.Result, error) {
	command.Action = "build"
	return call[types.Result](ctx, c, controlRequest{
		Method: "POST",
		Path:   "/v1/builds",
		Key:    key,
		Body:   command,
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

func (c *Client) Checkpoints(ctx context.Context) ([]types.Checkpoint, error) {
	return call[[]types.Checkpoint](ctx, c, controlRequest{
		Method: "GET",
		Path:   "/v1/checkpoints",
	})
}

type Connection struct {
	net.Conn

	// The token owns the stream and RPC counter, including cancellation cleanup.
	once     sync.Once
	admit    chan struct{}
	next     uint64
	unusable bool
}

// Call serializes admission: use it for RPC. The promoted net.Conn methods and
// Send/Receive bypass that discipline and are the raw duplex channel; mixing
// them with concurrent Call use interleaves frames and is unsupported.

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
	address := endpoint.Host
	if endpoint.Port() == "" {
		port := "80"
		if endpoint.Scheme == "https" {
			port = "443"
		}
		address = net.JoinHostPort(endpoint.Hostname(), port)
	}
	var conn net.Conn
	if endpoint.Scheme == "https" {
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
		conn, err = (&tls.Dialer{
			NetDialer: &net.Dialer{},
			Config:    config,
		}).DialContext(ctx, "tcp", address)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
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
		var failure types.ApiError
		if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&failure) == nil {
			return nil, &APIError{
				StatusCode: response.StatusCode,
				Code:       failure.Code,
				Message:    failure.Message,
			}
		}
		return nil, &APIError{
			StatusCode: response.StatusCode,
		}
	}
	return &Connection{
		Conn: &bufferedConn{
			Conn:   conn,
			reader: reader,
		},
	}, nil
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
// Guest errors retain their machine category and keyed execution outcome.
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
	if err := protocol.WriteFrame(c, &protocol.Frame{
		ID:     id,
		Method: method,
		Params: params,
		EOF:    true,
	}); err != nil {
		c.unusable = true
		return nil, err
	}
	for {
		frame, err := protocol.ReadFrame(c)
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
		if err := protocol.WriteFrame(c, &protocol.Frame{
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
		if err := protocol.WriteFrame(c, &protocol.Frame{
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
			if err := protocol.WriteFrame(c, &protocol.Frame{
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
		frame, err := protocol.ReadFrame(c)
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

// Send and Receive expose frames while the caller owns the connection exclusively.
func (c *Connection) Send(frame *protocol.Frame) error {
	return protocol.WriteFrame(c, frame)
}

func (c *Connection) Receive() (*protocol.Frame, error) {
	return protocol.ReadFrame(c)
}

func (c *Connection) CloseWrite() error {
	if half, ok := c.Conn.(closeWriter); ok {
		return half.CloseWrite()
	}
	return errors.New("connection does not support half-close")
}
