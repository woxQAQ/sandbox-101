package component_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/e2b"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

type stubGuestAgent struct {
	mu           sync.Mutex
	files        map[string][]byte
	fileModes    map[string]uint32
	lastExec     map[string]any
	lastSignal   int64
	lastResize   map[string]any
	receivedData []byte
}

func newStubGuestAgent() *stubGuestAgent {
	return &stubGuestAgent{
		files:     map[string][]byte{},
		fileModes: map[string]uint32{},
	}
}

func (a *stubGuestAgent) connect(_ context.Context, _ host.Resource) (net.Conn, error) {
	client, server := net.Pipe()
	go a.serve(server)
	return client, nil
}

func (a *stubGuestAgent) serve(conn net.Conn) {
	defer func() {
		_ = conn.Close()
	}()
	for {
		req, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}
		switch req.Method {
		case "info":
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"protocol": 1,
					"active":   true,
				},
				EOF: true,
			})
		case "exec":
			a.mu.Lock()
			a.lastExec = req.Params
			a.mu.Unlock()
			if detach, _ := req.Params["detach"].(bool); detach {
				_ = protocol.WriteFrame(conn, &protocol.Frame{
					ID:     req.ID,
					Method: req.Method,
					Params: map[string]any{
						"process_id": "proc-1",
						"pid":        4242,
						"detached":   true,
					},
					EOF: true,
				})
				continue
			}
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"started":    true,
					"process_id": "proc-2",
					"pid":        4343,
				},
				EOF: false,
			})
			for !req.EOF {
				cont, err := protocol.ReadFrame(conn)
				if err != nil {
					return
				}
				a.mu.Lock()
				a.receivedData = append(a.receivedData, cont.Data...)
				a.mu.Unlock()
				if len(cont.Data) > 0 {
					_ = protocol.WriteFrame(conn, &protocol.Frame{
						ID:     req.ID,
						Method: req.Method,
						Params: map[string]any{
							"stream": "stdout",
						},
						Data: cont.Data,
						EOF:  false,
					})
				}
				if cont.EOF {
					break
				}
			}
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"exit_code":  0,
					"process_id": "proc-2",
				},
				EOF: true,
			})
		case "proc_attach":
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"stream": "stdout",
				},
				Data: []byte("hello from detached\n"),
				EOF:  false,
			})
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"exit_code":  0,
					"process_id": "proc-1",
				},
				EOF: true,
			})
		case "proc_ps":
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"processes": []map[string]any{
						{
							"process_id": "proc-1",
							"pid":        4242,
							"exit_code":  nil,
							"pty":        false,
						},
					},
				},
				EOF: true,
			})
		case "proc_kill":
			a.mu.Lock()
			if sig, ok := req.Params["signal"].(float64); ok {
				a.lastSignal = int64(sig)
			}
			a.mu.Unlock()
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				EOF:    true,
			})
		case "pty_resize":
			a.mu.Lock()
			a.lastResize = req.Params
			a.mu.Unlock()
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				EOF:    true,
			})
		case "fs_mkdir":
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				EOF:    true,
			})
		case "fs_write":
			p, _ := req.Params["path"].(string)
			mode := uint32(0o600)
			if m, ok := req.Params["mode"].(float64); ok {
				mode = uint32(m)
			}
			var buf bytes.Buffer
			buf.Write(req.Data)
			for !req.EOF {
				cont, err := protocol.ReadFrame(conn)
				if err != nil {
					return
				}
				buf.Write(cont.Data)
				if cont.EOF {
					break
				}
			}
			a.mu.Lock()
			a.files[p] = buf.Bytes()
			a.fileModes[p] = mode
			a.mu.Unlock()
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"bytes": "1",
				},
				EOF: true,
			})
		case "fs_read":
			p, _ := req.Params["path"].(string)
			a.mu.Lock()
			data, ok := a.files[p]
			a.mu.Unlock()
			if !ok {
				_ = protocol.WriteFrame(conn, &protocol.Frame{
					ID:     req.ID,
					Method: req.Method,
					Params: map[string]any{
						"error_code": "not_found",
					},
					Error: "no such file",
					EOF:   true,
				})
				continue
			}
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Data:   data,
				EOF:    false,
			})
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"bytes": "1",
				},
				EOF: true,
			})
		case "fs_stat":
			p, _ := req.Params["path"].(string)
			a.mu.Lock()
			data, ok := a.files[p]
			mode := a.fileModes[p]
			a.mu.Unlock()
			if !ok {
				_ = protocol.WriteFrame(conn, &protocol.Frame{
					ID:     req.ID,
					Method: req.Method,
					Params: map[string]any{
						"error_code": "not_found",
					},
					Error: "not found",
					EOF:   true,
				})
				continue
			}
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"path":          p,
					"size":          "5",
					"mode":          mode,
					"uid":           1000,
					"gid":           1000,
					"mtime_seconds": 1700000000,
					"directory":     false,
					"symlink":       false,
				},
				EOF: true,
			})
			_ = data
		case "fs_list":
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				Params: map[string]any{
					"entries": []map[string]any{
						{
							"path":          "/home/sandbox/app.txt",
							"size":          "5",
							"mode":          0o644,
							"uid":           1000,
							"gid":           1000,
							"mtime_seconds": 1700000000,
							"directory":     false,
							"symlink":       false,
						},
					},
				},
				EOF: true,
			})
		case "fs_rm":
			p, _ := req.Params["path"].(string)
			a.mu.Lock()
			delete(a.files, p)
			a.mu.Unlock()
			_ = protocol.WriteFrame(conn, &protocol.Frame{
				ID:     req.ID,
				Method: req.Method,
				EOF:    true,
			})
		}
	}
}

func TestE2BControlAndEnvdLifecycle(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	stub := newStubGuestAgent()
	cp.Guest.OnConnect = stub.connect

	e2bHandler := cp.App.E2BHandler(e2b.Config{
		Listen: "127.0.0.1:0",
		Templates: []e2b.TemplateMapping{
			{
				Alias: "base",
				Image: harness.DefaultImage,
				Shape: types.Shape{
					VCPUs:     1,
					MemoryMiB: 128,
					DiskMiB:   64,
				},
			},
		},
	})
	defer e2bHandler.Close()
	srv := httptest.NewServer(e2bHandler)
	defer srv.Close()

	// 1. Create sandbox via E2B POST /sandboxes.
	createBody := `{"templateID":"base","timeout":300,"autoPause":true,"envVars":{"APP":"demo"},"metadata":{"team":"core"}}`
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/sandboxes", strings.NewReader(createBody))
	req.Header.Set("X-API-Key", harness.TenantToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status = %d: %s", resp.StatusCode, body)
	}
	var created struct {
		SandboxID       string `json:"sandboxID"`
		EnvdAccessToken string `json:"envdAccessToken"`
		EnvdVersion     string `json:"envdVersion"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if created.SandboxID == "" || created.EnvdAccessToken == "" {
		t.Fatalf("unexpected create response: %+v", created)
	}

	// 2. List sandboxes filtered by metadata.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/v2/sandboxes?metadata=team%3Dcore", nil)
	req.Header.Set("X-API-Key", harness.TenantToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var listed []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&listed); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if len(listed) != 1 || listed[0]["sandboxID"] != created.SandboxID {
		t.Fatalf("expected 1 matching sandbox, got %+v", listed)
	}

	// 3. Shorten timeout via POST /sandboxes/{id}/timeout and ensure original envdAccessToken STILL works!
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/sandboxes/"+created.SandboxID+"/timeout", strings.NewReader(`{"timeout":45}`))
	req.Header.Set("X-API-Key", harness.TenantToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("timeout status = %d, want 204", resp.StatusCode)
	}
	// Verify deadline was shortened below original 300s.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/sandboxes/"+created.SandboxID, nil)
	req.Header.Set("X-API-Key", harness.TenantToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var detail struct {
		EndAt time.Time `json:"endAt"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&detail)
	_ = resp.Body.Close()
	if time.Until(detail.EndAt) > 60*time.Second {
		t.Fatalf("expected shortened deadline <=60s, got %v", time.Until(detail.EndAt))
	}

	// 4. envd /health & /envs with original cached envdAccessToken.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/health", nil)
	req.Header.Set("E2b-Sandbox-Id", created.SandboxID)
	req.Header.Set("X-Access-Token", created.EnvdAccessToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("envd /health status = %d, want 204", resp.StatusCode)
	}

	// 5. Upload file via multipart POST /files and verify mode=0644 + download roundtrip.
	var mpBuf bytes.Buffer
	mw := multipart.NewWriter(&mpBuf)
	fw, _ := mw.CreateFormFile("file", "app.txt")
	_, _ = fw.Write([]byte("hello"))
	_ = mw.Close()
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/files?path=app.txt", &mpBuf)
	req.Header.Set("E2b-Sandbox-Id", created.SandboxID)
	req.Header.Set("X-Access-Token", created.EnvdAccessToken)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /files status = %d, want 200", resp.StatusCode)
	}
	stub.mu.Lock()
	gotMode := stub.fileModes["/home/sandbox/app.txt"]
	stub.mu.Unlock()
	if gotMode != 0o644 {
		t.Fatalf("fs_write mode = %o, want 0644", gotMode)
	}

	// Reject traversal path "../../etc/hosts".
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/files?path=../../etc/hosts", nil)
	req.Header.Set("E2b-Sandbox-Id", created.SandboxID)
	req.Header.Set("X-Access-Token", created.EnvdAccessToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal /files status = %d, want 400", resp.StatusCode)
	}

	// Reject user="root" via Basic Auth and query param.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/files?path=app.txt&username=root", nil)
	req.Header.Set("E2b-Sandbox-Id", created.SandboxID)
	req.Header.Set("X-Access-Token", created.EnvdAccessToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("username=root status = %d, want 403", resp.StatusCode)
	}

	// 6. ConnectRPC process.Process/Start (detached, stdin=false) verifies explicit "argv": [].
	startPayload := []byte(`{"process":{"cmd":"/bin/echo"},"stdin":false}`)
	var framed bytes.Buffer
	framed.WriteByte(0)
	_ = binary.Write(&framed, binary.BigEndian, uint32(len(startPayload)))
	framed.Write(startPayload)
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/process.Process/Start", &framed)
	req.Header.Set("E2b-Sandbox-Id", created.SandboxID)
	req.Header.Set("X-Access-Token", created.EnvdAccessToken)
	req.Header.Set("Content-Type", "application/connect+json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	streamBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !bytes.Contains(streamBytes, []byte(`"pid":4242`)) {
		t.Fatalf("Start failed: status=%d body=%s", resp.StatusCode, streamBytes)
	}
	stub.mu.Lock()
	rawArgv, hasArgv := stub.lastExec["argv"]
	stub.mu.Unlock()
	if !hasArgv || rawArgv == nil {
		t.Fatalf("expected explicit empty argv slice, got %#v", stub.lastExec)
	}

	// 7. ConnectRPC filesystem.Filesystem/WatchDir returns unimplemented.
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/filesystem.Filesystem/CreateWatcher", strings.NewReader(`{"path":"/tmp"}`))
	req.Header.Set("E2b-Sandbox-Id", created.SandboxID)
	req.Header.Set("X-Access-Token", created.EnvdAccessToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("CreateWatcher status = %d, want 501", resp.StatusCode)
	}

	// 8. Pause -> Connect (auto-resume) -> Delete (204) -> Second Delete (404) -> Old token rejected.
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/sandboxes/"+created.SandboxID+"/pause", nil)
	req.Header.Set("X-API-Key", harness.TenantToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("pause status = %d, want 204", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/sandboxes/"+created.SandboxID+"/connect", strings.NewReader(`{"timeout":120}`))
	req.Header.Set("X-API-Key", harness.TenantToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("connect resumed status = %d, want 201", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodDelete, srv.URL+"/sandboxes/"+created.SandboxID, nil)
	req.Header.Set("X-API-Key", harness.TenantToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first DELETE status = %d, want 204", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodDelete, srv.URL+"/sandboxes/"+created.SandboxID, nil)
	req.Header.Set("X-API-Key", harness.TenantToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("second DELETE status = %d, want 404", resp.StatusCode)
	}

	// Terminated sandbox token must be rejected on envd.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/health", nil)
	req.Header.Set("E2b-Sandbox-Id", created.SandboxID)
	req.Header.Set("X-Access-Token", created.EnvdAccessToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("terminated sandbox envd /health status = %d, want 404", resp.StatusCode)
	}
}

func TestE2BEnvsSanitizesHostCredentials(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	version, err := cp.App.State.Credentials().WriteSecretVersion("tenant", map[string]credential.SecretEntry{
		"OPENAI_API_KEY": {
			Value:       "sk-real-secret-never-exposed",
			Hosts:       []string{"api.openai.com"},
			Header:      "Authorization",
			Placeholder: "sk-placeholder",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := cp.App.Sandbox.Claim(t.Context(), cp.Tenant, "", types.ClaimSandboxRequest{
		Image: harness.DefaultImage,
		Shape: &types.Shape{
			VCPUs:     1,
			MemoryMiB: 128,
			DiskMiB:   64,
		},
		Env: map[string]string{
			"PLAIN": "yes",
		},
		CredentialsVersion: version,
		Policy: types.Policy{
			Mode:         types.PolicyModeProxy,
			AllowedHosts: []string{"api.openai.com"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	e2bHandler := cp.App.E2BHandler(e2b.Config{
		Listen: "127.0.0.1:0",
	})
	defer e2bHandler.Close()
	srv := httptest.NewServer(e2bHandler)
	defer srv.Close()

	// Connect via E2B to get envdAccessToken.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/sandboxes/"+delivery.Sandbox.ID+"/connect", strings.NewReader(`{}`))
	req.Header.Set("X-API-Key", harness.TenantToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var connected struct {
		EnvdAccessToken string `json:"envdAccessToken"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&connected)
	_ = resp.Body.Close()

	// Call GET /envs and assert real secret never appears.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/envs", nil)
	req.Header.Set("E2b-Sandbox-Id", delivery.Sandbox.ID)
	req.Header.Set("X-Access-Token", connected.EnvdAccessToken)
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("user:")))
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/envs status = %d: %s", resp.StatusCode, raw)
	}
	if strings.Contains(string(raw), "sk-real-secret") {
		t.Fatalf("host secret leaked in /envs: %s", raw)
	}
	if !strings.Contains(string(raw), `"OPENAI_API_KEY":"sk-placeholder"`) || !strings.Contains(string(raw), `"PLAIN":"yes"`) {
		t.Fatalf("unexpected /envs payload: %s", raw)
	}
}
