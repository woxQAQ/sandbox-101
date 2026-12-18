package e2e

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

type registry struct {
	dir, host, cdn, blocked, auth, authPath string
	policy                                  map[string]any
	versions                                []registryVersion
	layers                                  map[string]*atomic.Int32
	current                                 atomic.Int32
	requests                                atomic.Int32
	leaked                                  atomic.Bool
	drips                                   atomic.Int32
}

func newRegistry(t *testing.T, root, layout string) *registry {
	t.Helper()
	r := &registry{dir: root + "/registry", layers: make(map[string]*atomic.Int32)}
	must(t, os.Mkdir(r.dir, 0700))
	versions, layers := registryVersions(t, layout, r.dir)
	r.versions = versions
	for _, layer := range layers {
		r.layers[layer.Digest] = new(atomic.Int32)
	}
	r.auth = base64.StdEncoding.EncodeToString([]byte("pull:" + rand.Text()))
	server := httptest.NewUnstartedServer(r)
	_, port, _ := strings.Cut(server.Listener.Addr().String(), ":")
	r.host = "registry.example.com:" + port
	r.cdn = "cdn.example.com:" + port
	r.blocked = "blocked.example.com:" + port
	server.StartTLS()
	t.Cleanup(server.Close)
	ca := root + "/registry.pem"
	must(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600))
	t.Setenv("SSL_CERT_FILE", ca)
	r.authPath = root + "/auth.json"
	data, err := json.Marshal(map[string]any{"auths": map[string]any{r.host: map[string]string{"auth": r.auth}}})
	must(t, err)
	must(t, os.WriteFile(r.authPath, data, 0400))
	r.policy = map[string]any{
		"allow_create_pull":          true,
		"auth_file":                  r.authPath,
		"allowed_registries":         []string{r.host + "/team", r.blocked},
		"allowed_private_registries": []string{r.host, r.cdn, r.blocked},
		"allowed_private_cidrs":      []string{"127.0.0.1/32"},
		"stall_window":               time.Second,
		"stall_min_bytes":            1024,
		"pull_timeout":               time.Minute,
	}
	return r
}

func (r *registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.requests.Add(1)
	id := strings.TrimPrefix(req.URL.Path, "/v2/team/guest/blobs/")
	if req.Host == r.cdn {
		if req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
			r.leaked.Store(true)
		}
		if count := r.layers[id]; count != nil {
			count.Add(1)
			http.ServeFile(w, req, blobFile(r.dir, id))
			return
		}
		http.NotFound(w, req)
		return
	}
	if req.Host != r.host || req.Header.Get("Authorization") != "Basic "+r.auth {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	v := r.versions[r.current.Load()]
	switch req.URL.Path {
	case "/v2/team/guest/manifests/stable":
		_, _ = w.Write(v.index)
	case "/v2/team/guest/manifests/slow":
		// A peer that keeps sending data must still trip the throughput guard.
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for _, b := range v.index {
			select {
			case <-req.Context().Done():
				return
			case <-ticker.C:
			}
			if _, err := w.Write([]byte{b}); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			r.drips.Add(1)
		}
	case "/v2/team/guest/manifests/" + v.manifest.Digest:
		http.ServeFile(w, req, blobFile(r.dir, v.manifest.Digest))
	default:
		if r.layers[id] != nil {
			http.Redirect(w, req, "https://"+r.cdn+req.URL.Path, http.StatusTemporaryRedirect)
			return
		}
		if !types.IsSHA256Digest(id) {
			http.NotFound(w, req)
			return
		}
		http.ServeFile(w, req, blobFile(r.dir, id))
	}
}

func (r *registry) checkPolicy(t *testing.T, c *sdk.Client) {
	t.Helper()
	ctx := t.Context()
	for _, ref := range []string{"denied.example.com/team/guest:stable", r.host + "/other/guest:stable", r.blocked + "/team/guest:stable"} {
		_, err := c.CreateSandbox(ctx, guestRequest(ref))
		expectCode(t, err, types.ErrCodeInvalidInput)
	}
	if r.requests.Load() != 0 {
		t.Fatal("denied request reached registry")
	}
	start := time.Now()
	_, err := c.CreateSandbox(ctx, guestRequest(r.host+"/team/guest:slow"))
	expectCode(t, err, types.ErrCodeUnavailable)
	if r.drips.Load() < 2 || time.Since(start) > 5*time.Second {
		t.Fatal("slow stream was not interrupted by the throughput guard")
	}
	page, err := c.ListSandboxes(ctx, types.ListSandboxesRequest{})
	must(t, err)
	if len(page.Sandboxes) != 0 {
		t.Fatal("failed pull created a sandbox")
	}
}

// Every rotation uses the same valid payload. A rejection must come from
// the replacement inode, before the client makes a registry request.
func (r *registry) checkRotation(t *testing.T, n *node) {
	t.Helper()
	path := r.authPath
	saved := path + ".saved"
	must(t, os.Rename(path, saved))
	data := imageRead(t, saved)
	reject := func() {
		t.Helper()
		_, err := n.admin.ImportImage(t.Context(), types.ImportImageRequest{Reference: r.host + "/team/guest:stable"})
		expectCode(t, err, types.ErrCodeInvalidInput)
		must(t, os.Remove(path))
	}
	for _, mode := range []os.FileMode{0640, 0500} {
		must(t, os.WriteFile(path, data, 0600))
		must(t, os.Chmod(path, mode))
		reject()
	}
	must(t, os.WriteFile(path, data, 0400))
	must(t, os.Chown(path, 1002, 1002))
	reject()
	must(t, os.Symlink(saved, path))
	reject()
	// A zero ACL mask preserves 0400 in stat even with a named reader.
	// Linux encodes each entry as a 16-bit tag, 16-bit mode and 32-bit ID.
	const undefined = ^uint32(0)
	acl := binary.LittleEndian.AppendUint32(nil, 2)
	for _, entry := range []struct {
		tag, mode uint16
		id        uint32
	}{
		{1, 4, undefined},  // owner
		{2, 4, 1002},       // named unpack user
		{4, 0, undefined},  // group
		{16, 0, undefined}, // mask
		{32, 0, undefined}, // other
	} {
		acl = binary.LittleEndian.AppendUint16(acl, entry.tag)
		acl = binary.LittleEndian.AppendUint16(acl, entry.mode)
		acl = binary.LittleEndian.AppendUint32(acl, entry.id)
	}
	must(t, os.WriteFile(path, data, 0400))
	must(t, syscall.Setxattr(path, "system.posix_acl_access", acl, 0))
	reject()
	must(t, os.Rename(saved, path))
	if r.requests.Load() != 0 {
		t.Fatal("unsafe rotated credentials reached registry")
	}
}

func (r *registry) checkPulls(t *testing.T, n *node, c *sdk.Client) {
	t.Helper()
	r.checkRotation(t, n)
	r.checkPolicy(t, c)
	ctx := t.Context()
	ref := r.host + "/team/guest:stable"
	create := func(version int) types.Sandbox {
		t.Helper()
		// Two such guests fill the node. A cold replacement cannot hide
		// behind an extra free slot when checking the standby PID.
		req := guestRequest(ref)
		req.Shape.VCPUs = 2
		box, err := c.CreateSandbox(ctx, req)
		must(t, err)
		if box.Source.ID != r.versions[version].manifest.Digest || box.State != types.SandboxStateRunning {
			t.Fatalf("unexpected platform binding: %+v", box.Source)
		}
		return box
	}
	first := create(0)
	checkStandbyGuest(t, c, first.ID)
	warm := waitVMMs(t, 2)
	r.current.Store(1)
	before := r.requests.Load()
	cached := create(0)
	if r.requests.Load() != before {
		t.Fatal("cached Create contacted registry")
	}
	after, _ := vmmSnapshot(t)
	for leaf, pid := range warm {
		if after[leaf] != pid {
			t.Fatal("cached Create replaced an existing VMM")
		}
	}
	n.checkAvailableCPU(t, 0)
	checkStandbyGuest(t, c, cached.ID)
	must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{SandboxID: cached.ID}))
	im, err := n.admin.ImportImage(ctx, types.ImportImageRequest{Reference: ref})
	must(t, err)
	if im.Digest != r.versions[1].manifest.Digest {
		t.Fatal("admin refresh retained stale digest")
	}
	next := create(1)
	checkStandbyGuest(t, c, next.ID)
	old, err := c.GetSandbox(ctx, first.ID)
	must(t, err)
	if old.Source.ID != first.Source.ID || old.Guest.Env["IMAGE_REVISION"] != "first" || next.Guest.Env["IMAGE_REVISION"] != "second" {
		t.Fatal("tag refresh changed existing sandbox or reused old guest config")
	}
	if r.leaked.Load() {
		t.Fatal("cross-host redirect forwarded credentials")
	}
	for id, count := range r.layers {
		if count.Load() != 1 {
			t.Fatalf("layer %s fetched %d times", id, count.Load())
		}
	}
	for _, box := range []types.Sandbox{first, next} {
		must(t, c.DestroySandbox(ctx, types.DestroySandboxRequest{SandboxID: box.ID}))
	}
	for _, v := range r.versions {
		must(t, n.admin.DeleteImage(ctx, types.DeleteImageRequest{Digest: v.manifest.Digest}))
	}
	waitVMMs(t, 0)
}
