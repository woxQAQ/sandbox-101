package component_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/application"
	"github.com/woxQAQ/silo/internal/sandbox"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/test/harness"
	"github.com/woxQAQ/silo/types"
)

const claimShapeJSON = `"shape":{"vcpus":1,"memory_mib":128,"disk_mib":64}`

func TestSynchronousClaimWithOptionalIdempotencyKey(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := cp.HTTPHandler()
	body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"policy":{"mode":"none"}}`, harness.DefaultImage)

	// Without Idempotency-Key: succeeds synchronously and allocates a fresh sandbox each call.
	var first, second types.SandboxDelivery
	if err := json.Unmarshal(postClaim(t, handler, claimCall{
		body:   body,
		status: http.StatusCreated,
	}), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(postClaim(t, handler, claimCall{
		body:   body,
		status: http.StatusCreated,
	}), &second); err != nil {
		t.Fatal(err)
	}
	if first.Sandbox.ID == "" || first.Token == "" || first.Sandbox.ID == second.Sandbox.ID {
		t.Fatalf("keyless claims should create distinct sandboxes: %+v vs %+v", first, second)
	}

	// With Idempotency-Key: same key + same body replays identical delivery;
	// same key + different body returns 409 Conflict.
	var keyed, replayed types.SandboxDelivery
	if err := json.Unmarshal(postClaim(t, handler, claimCall{
		key:    "idem-1",
		body:   body,
		status: http.StatusCreated,
	}), &keyed); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(postClaim(t, handler, claimCall{
		key:    "idem-1",
		body:   body,
		status: http.StatusCreated,
	}), &replayed); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(keyed, replayed) {
		t.Fatalf("idempotent replay diverged: %+v vs %+v", keyed, replayed)
	}
	postClaim(t, handler, claimCall{
		key:    "idem-1",
		body:   strings.Replace(body, "60", "61", 1),
		status: http.StatusConflict,
	})
}

func TestClaimReplayDuringDrain(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	version, err := cp.App.State.Credentials().WriteSecretVersion("tenant", map[string]credential.SecretEntry{
		"TOKEN": {
			Value:  "test-value",
			Hosts:  []string{"example.test"},
			Header: "Authorization",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := cp.App.State.Credentials().WriteSecretVersion("tenant", map[string]credential.SecretEntry{
		"TOKEN": {
			Value:  "changed",
			Hosts:  []string{"example.test"},
			Header: "Authorization",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	handler := cp.HTTPHandler()
	body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"credentials_version":%q}`, harness.DefaultImage, version)
	var original types.SandboxDelivery
	if err := json.Unmarshal(postClaim(t, handler, claimCall{
		key:    "original",
		body:   body,
		status: http.StatusCreated,
	}), &original); err != nil {
		t.Fatal(err)
	}
	if err := cp.App.Node.Drain(cp.Root); err != nil {
		t.Fatal(err)
	}

	var replayed types.SandboxDelivery
	if err := json.Unmarshal(postClaim(t, handler, claimCall{
		key:    "original",
		body:   body,
		status: http.StatusCreated,
	}), &replayed); err != nil || !reflect.DeepEqual(original, replayed) {
		t.Fatalf("replay during drain failed: %+v vs %+v, %v", replayed, original, err)
	}
	postClaim(t, handler, claimCall{
		key:    "original",
		body:   fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"credentials_version":%q}`, harness.DefaultImage, replacement),
		status: http.StatusConflict,
	})
	postClaim(t, handler, claimCall{
		key:    "new-key",
		body:   body,
		status: http.StatusTooManyRequests,
	})
}

func TestPostCredentialsGateCapAndFreeze(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	handler := cp.HTTPHandler()

	postCred := func(body string, wantStatus int) []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/credentials", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+harness.RootToken)
		req.Header.Set("X-Tenant-ID", "tenant")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != wantStatus {
			t.Fatalf("POST /v1/credentials returned %d (%s), want %d", w.Code, w.Body.String(), wantStatus)
		}
		return w.Body.Bytes()
	}

	const validBody = `{"credentials":{"API_KEY":{"value":"test-secret-value","hosts":["api.example.test"],"header":"X-API-Key","placeholder":"placeholder-token"}}}`
	var created types.CredentialsVersion
	if err := json.Unmarshal(postCred(validBody, http.StatusCreated), &created); err != nil || created.Version == "" {
		t.Fatalf("unexpected credential response: %+v, err=%v", created, err)
	}

	claimBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"credentials_version":%q,"env":{"VISIBLE":"ok"},"policy":{"mode":"proxy"}}`, harness.DefaultImage, created.Version)
	var claimed types.SandboxDelivery
	if err := json.Unmarshal(postClaim(t, handler, claimCall{
		key:    "cred-claim",
		body:   claimBody,
		status: http.StatusCreated,
	}), &claimed); err != nil || claimed.Sandbox.ID == "" {
		t.Fatalf("claim with frozen credential version failed: %+v, err=%v", claimed, err)
	}
	if len(cp.Guest.Activations) != 1 || cp.Guest.Activations[0].Env["API_KEY"] != "placeholder-token" || cp.Guest.Activations[0].Env["VISIBLE"] != "ok" {
		t.Fatalf("guest did not receive derived placeholder: %+v", cp.Guest.Activations)
	}
	cp.Egress.Mu.Lock()
	bound := cp.Egress.Binds[claimed.Sandbox.ID]
	cp.Egress.Mu.Unlock()
	if got := bound["API_KEY"]; got.Value != "test-secret-value" || got.Header != "X-API-Key" || !reflect.DeepEqual(got.Hosts, []string{"api.example.test"}) || got.Placeholder != "placeholder-token" {
		t.Fatalf("egress did not bind frozen credential descriptor: %+v", got)
	}

	// Colliding guest env key against credential version entry is rejected.
	collideBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"credentials_version":%q,"env":{"API_KEY":"override"},"policy":{"mode":"proxy"}}`, harness.DefaultImage, created.Version)
	postClaim(t, handler, claimCall{
		key:    "cred-collide",
		body:   collideBody,
		status: http.StatusBadRequest,
	})

	// Per-tenant version cap returns 429 Too Many Requests.
	for i := 1; i < sandbox.DefaultMaxTenantCredentialVersions; i++ {
		postCred(validBody, http.StatusCreated)
	}
	postCred(validBody, http.StatusTooManyRequests)

	// Drain gate rejects new credential creation.
	if err := cp.App.Node.Drain(cp.Root); err != nil {
		t.Fatal(err)
	}
	postCred(validBody, http.StatusTooManyRequests)
}

func TestClaimReplayAfterTTLLimitChange(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	body := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":600}`, harness.DefaultImage)
	var original, replay types.SandboxDelivery
	if err := json.Unmarshal(postClaim(t, cp.HTTPHandler(), claimCall{
		key:    "original",
		body:   body,
		status: http.StatusCreated,
	}), &original); err != nil || original.Sandbox.ID == "" {
		t.Fatalf("missing original claim result: %v", err)
	}

	cp.Reopen(t, func(opts *application.Options) {
		opts.MaxTTL = 5 * time.Minute
	})
	router := cp.HTTPHandler()
	if err := json.Unmarshal(postClaim(t, router, claimCall{
		key:    "original",
		body:   body,
		status: http.StatusCreated,
	}), &replay); err != nil || !reflect.DeepEqual(original, replay) {
		t.Fatalf("replay changed cached claim result: %+v vs %+v, err=%v", replay, original, err)
	}
	postClaim(t, router, claimCall{
		key:    "original",
		body:   strings.Replace(body, "600", "601", 1),
		status: http.StatusConflict,
	})
	postClaim(t, router, claimCall{
		key:    "new-key",
		body:   body,
		status: http.StatusBadRequest,
	})
}

func TestCrossTenantIsolationAcrossResources(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	const tenantBToken = "test-tenant-b-token-0123456789abcdef"
	seedSecondTenant(t, cp, "tenant-b", tenantBToken)

	router := cp.HTTPHandler()
	claimBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":120,"policy":{"mode":"none"}}`, harness.DefaultImage)
	sbA := mustClaimHTTP(t, router, harness.TenantToken, claimBody)
	sbB := mustClaimHTTP(t, router, tenantBToken, claimBody)

	var cpB types.Checkpoint
	w := callAPI(router, apiRequest{
		token:  tenantBToken,
		method: http.MethodPost,
		path:   "/v1/sandboxes/" + sbB.Sandbox.ID + "/checkpoint",
		body:   `{}`,
	})
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &cpB) != nil {
		t.Fatalf("checkpoint tenant B: %d %s", w.Code, w.Body.String())
	}
	var credB types.CredentialsVersion
	w = callAPI(router, apiRequest{
		token:  tenantBToken,
		method: http.MethodPost,
		path:   "/v1/credentials",
		body:   `{"credentials":{"KEY":{"value":"secret-b","hosts":["b.test"],"header":"Authorization"}}}`,
	})
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &credB) != nil || credB.Version == "" {
		t.Fatalf("credentials tenant B: %d %s", w.Code, w.Body.String())
	}

	denied := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"get-foreign-sandbox", http.MethodGet, "/v1/sandboxes/" + sbB.Sandbox.ID, ""},
		{"pause-foreign-sandbox", http.MethodPost, "/v1/sandboxes/" + sbB.Sandbox.ID + "/pause", `{}`},
		{"checkpoint-foreign-sandbox", http.MethodPost, "/v1/sandboxes/" + sbB.Sandbox.ID + "/checkpoint", `{}`},
		{"fork-foreign-sandbox", http.MethodPost, "/v1/sandboxes/" + sbB.Sandbox.ID + "/fork", `{"count":1}`},
		{"configure-foreign-sandbox", http.MethodPost, "/v1/sandboxes/" + sbB.Sandbox.ID + "/configure", `{"policy":{"mode":"none"}}`},
		{"renew-foreign-sandbox", http.MethodPost, "/v1/sandboxes/" + sbB.Sandbox.ID + "/renew", `{"ttl_seconds":60}`},
		{"release-foreign-sandbox", http.MethodDelete, "/v1/sandboxes/" + sbB.Sandbox.ID, ""},
		{"fork-foreign-checkpoint", http.MethodPost, "/v1/checkpoints/" + cpB.ID + "/fork", `{"count":1}`},
		{"delete-foreign-checkpoint", http.MethodDelete, "/v1/checkpoints/" + cpB.ID, ""},
		{"claim-foreign-checkpoint", http.MethodPost, "/v1/sandboxes", fmt.Sprintf(`{"checkpoint_id":%q,"ttl_seconds":60,"policy":{"mode":"none"}}`, cpB.ID)},
		{"bind-foreign-credential", http.MethodPost, "/v1/sandboxes", fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":60,"credentials_version":%q}`, harness.DefaultImage, credB.Version)},
		{"tenant-admin-put", http.MethodPost, "/v1/tenants", `{"id":"evil","token":"0123456789abcdef","max_sandboxes":1,"max_storage_mib":64}`},
		{"tenant-node-status", http.MethodGet, "/v1/status", ""},
		{"tenant-node-drain", http.MethodPost, "/v1/node/drain", ""},
	}
	for _, tc := range denied {
		resp := callAPI(router, apiRequest{
			token:  harness.TenantToken,
			method: tc.method,
			path:   tc.path,
			body:   tc.body,
		})
		if resp.Code != http.StatusNotFound && resp.Code != http.StatusForbidden {
			t.Errorf("%s: got status %d (%s), want 403 or 404", tc.name, resp.Code, resp.Body.String())
		}
	}

	var listA []types.Sandbox
	w = callAPI(router, apiRequest{
		token:  harness.TenantToken,
		method: http.MethodGet,
		path:   "/v1/sandboxes",
	})
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &listA) != nil || len(listA) != 1 || listA[0].ID != sbA.Sandbox.ID {
		t.Fatalf("tenant A list leaked foreign sandboxes: %d %s", w.Code, w.Body.String())
	}
	var cpsA []types.Checkpoint
	w = callAPI(router, apiRequest{
		token:  harness.TenantToken,
		method: http.MethodGet,
		path:   "/v1/checkpoints",
	})
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &cpsA) != nil || len(cpsA) != 0 {
		t.Fatalf("tenant A checkpoints leaked foreign checkpoint: %d %s", w.Code, w.Body.String())
	}
}

func TestSandboxTokenCapabilityBoundaries(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	const tenantBToken = "test-tenant-b-token-0123456789abcdef"
	seedSecondTenant(t, cp, "tenant-b", tenantBToken)

	router := cp.HTTPHandler()
	claimBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":120,"policy":{"mode":"none"}}`, harness.DefaultImage)
	sbA := mustClaimHTTP(t, router, harness.TenantToken, claimBody)
	sbB := mustClaimHTTP(t, router, tenantBToken, claimBody)

	if w := callAPI(router, apiRequest{
		token:  sbA.Token,
		method: http.MethodGet,
		path:   "/v1/sandboxes/" + sbA.Sandbox.ID,
	}); w.Code != http.StatusOK {
		t.Fatalf("sandbox token self GET = %d (%s), want 200", w.Code, w.Body.String())
	}
	if w := callAPI(router, apiRequest{
		token:  sbA.Token,
		method: http.MethodPost,
		path:   "/v1/sandboxes/" + sbA.Sandbox.ID + "/renew",
		body:   `{"ttl_seconds":120}`,
	}); w.Code != http.StatusOK {
		t.Fatalf("sandbox token self renew = %d (%s), want 200", w.Code, w.Body.String())
	}

	denied := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"sandbox-token-get-other", http.MethodGet, "/v1/sandboxes/" + sbB.Sandbox.ID, ""},
		{"sandbox-token-claim", http.MethodPost, "/v1/sandboxes", claimBody},
		{"sandbox-token-build", http.MethodPost, "/v1/builds", claimBody},
		{"sandbox-token-fork-self", http.MethodPost, "/v1/sandboxes/" + sbA.Sandbox.ID + "/fork", `{"count":1}`},
		{"sandbox-token-credentials", http.MethodPost, "/v1/credentials", `{"credentials":{"K":{"value":"v","hosts":["a.test"],"header":"Authorization"}}}`},
		{"sandbox-token-checkpoints", http.MethodGet, "/v1/checkpoints", ""},
		{"sandbox-token-status", http.MethodGet, "/v1/status", ""},
	}
	for _, tc := range denied {
		resp := callAPI(router, apiRequest{
			token:  sbA.Token,
			method: tc.method,
			path:   tc.path,
			body:   tc.body,
		})
		if resp.Code != http.StatusNotFound && resp.Code != http.StatusForbidden {
			t.Errorf("%s: got status %d (%s), want 403 or 404", tc.name, resp.Code, resp.Body.String())
		}
	}
}

func TestRootXTenantIDScoping(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	const tenantBToken = "test-tenant-b-token-0123456789abcdef"
	seedSecondTenant(t, cp, "tenant-b", tenantBToken)

	router := cp.HTTPHandler()
	claimBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":120,"policy":{"mode":"none"}}`, harness.DefaultImage)
	sbA := mustClaimHTTP(t, router, harness.TenantToken, claimBody)
	sbB := mustClaimHTTP(t, router, tenantBToken, claimBody)

	var scoped []types.Sandbox
	w := callAPI(router, apiRequest{
		token:        harness.RootToken,
		tenantHeader: "tenant-b",
		method:       http.MethodGet,
		path:         "/v1/sandboxes",
	})
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &scoped) != nil || len(scoped) != 1 || scoped[0].ID != sbB.Sandbox.ID {
		t.Fatalf("root X-Tenant-ID=tenant-b list = %d %s", w.Code, w.Body.String())
	}
	if w := callAPI(router, apiRequest{
		token:        harness.RootToken,
		tenantHeader: "tenant-b",
		method:       http.MethodGet,
		path:         "/v1/sandboxes/" + sbA.Sandbox.ID,
	}); w.Code != http.StatusNotFound {
		t.Fatalf("root X-Tenant-ID=tenant-b reading tenant A = %d (%s), want 404", w.Code, w.Body.String())
	}
}

type claimCall struct {
	key    string
	body   string
	status int
}

type apiRequest struct {
	token        string
	tenantHeader string
	method       string
	path         string
	body         string
}

func postClaim(t *testing.T, handler http.Handler, call claimCall) []byte {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/sandboxes", strings.NewReader(call.body))
	req.Header.Set("Authorization", "Bearer "+harness.RootToken)
	req.Header.Set("X-Tenant-ID", "tenant")
	if call.key != "" {
		req.Header.Set("Idempotency-Key", call.key)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != call.status {
		t.Fatalf("POST claim returned %d (%s), want %d", w.Code, w.Body.String(), call.status)
	}
	return w.Body.Bytes()
}

func callAPI(router http.Handler, reqSpec apiRequest) *httptest.ResponseRecorder {
	req := httptest.NewRequest(reqSpec.method, reqSpec.path, strings.NewReader(reqSpec.body))
	if reqSpec.token != "" {
		req.Header.Set("Authorization", "Bearer "+reqSpec.token)
	}
	if reqSpec.tenantHeader != "" {
		req.Header.Set("X-Tenant-ID", reqSpec.tenantHeader)
	}
	if reqSpec.body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

func seedSecondTenant(t *testing.T, cp *harness.ControlPlane, id, token string) {
	t.Helper()
	if _, err := cp.App.Tenants.PutTenant(t.Context(), cp.Root, types.Tenant{
		ID:            id,
		Token:         token,
		MaxSandboxes:  8,
		MaxStorageMiB: 4096,
	}); err != nil {
		t.Fatal(err)
	}
}

func mustClaimHTTP(t *testing.T, router http.Handler, token, body string) types.SandboxDelivery {
	t.Helper()
	var out types.SandboxDelivery
	w := callAPI(router, apiRequest{
		token:  token,
		method: http.MethodPost,
		path:   "/v1/sandboxes",
		body:   body,
	})
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &out) != nil {
		t.Fatalf("POST /v1/sandboxes: %d %s", w.Code, w.Body.String())
	}
	return out
}

func TestAPIDecodeAllowEmptyChunkedAndInvalidBodies(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	router := cp.HTTPHandler()

	claimBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"ttl_seconds":120,"policy":{"mode":"none"}}`, harness.DefaultImage)
	sb := mustClaimHTTP(t, router, harness.TenantToken, claimBody)

	callRaw := func(method, path string, body io.ReadCloser, contentLength int64) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		req.Body = body
		req.ContentLength = contentLength
		req.Header.Set("Authorization", "Bearer "+harness.TenantToken)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		return w
	}

	assertInvalid400 := func(name string, w *httptest.ResponseRecorder) {
		t.Helper()
		var apiErr types.APIError
		if w.Code != http.StatusBadRequest || json.Unmarshal(w.Body.Bytes(), &apiErr) != nil || apiErr.Code != types.CodeInvalid {
			t.Fatalf("%s: got %d (%s), want 400 invalid", name, w.Code, w.Body.String())
		}
	}

	// 1) AllowEmpty: true accepts chunked (ContentLength = -1) empty bodies and nil Body.
	if w := callRaw(http.MethodPost, "/v1/sandboxes/"+sb.Sandbox.ID+"/renew", io.NopCloser(strings.NewReader("")), -1); w.Code != http.StatusOK {
		t.Fatalf("chunked empty renew = %d (%s), want 200", w.Code, w.Body.String())
	}
	wPause := callRaw(http.MethodPost, "/v1/sandboxes/"+sb.Sandbox.ID+"/pause", io.NopCloser(strings.NewReader("")), -1)
	var paused types.Sandbox
	if wPause.Code != http.StatusOK || json.Unmarshal(wPause.Body.Bytes(), &paused) != nil || paused.State != types.StatePaused {
		t.Fatalf("chunked empty pause = %d (%s), want 200 paused", wPause.Code, wPause.Body.String())
	}
	wResume := callRaw(http.MethodPost, "/v1/sandboxes/"+sb.Sandbox.ID+"/resume", nil, 0)
	var resumed types.Sandbox
	if wResume.Code != http.StatusOK || json.Unmarshal(wResume.Body.Bytes(), &resumed) != nil || resumed.State != types.StateRunning {
		t.Fatalf("nil body resume = %d (%s), want 200 running", wResume.Code, wResume.Body.String())
	}

	// 2) AllowEmpty: true still rejects truncated or trailing JSON.
	assertInvalid400("allow-empty truncated json", callRaw(http.MethodPost, "/v1/sandboxes/"+sb.Sandbox.ID+"/renew", io.NopCloser(strings.NewReader("{")), -1))
	assertInvalid400("allow-empty extra json", callRaw(http.MethodPost, "/v1/sandboxes/"+sb.Sandbox.ID+"/renew", io.NopCloser(strings.NewReader("{}{}")), -1))

	// 3) AllowEmpty: false strictly rejects chunked empty body and nil Body.
	assertInvalid400("disallow-empty chunked empty", callRaw(http.MethodPost, "/v1/sandboxes", io.NopCloser(strings.NewReader("")), -1))
	assertInvalid400("disallow-empty nil body", callRaw(http.MethodPost, "/v1/sandboxes", nil, 0))
}

func TestSnapshotResourcesSplitAndRemovedRollbackRoute(t *testing.T) {
	t.Parallel()
	cp := harness.OpenControlPlane(t, nil)
	cp.ReopenWithWarmTargets(t, []sandbox.WarmTarget{
		{Shape: harness.DefaultShape, Image: harness.DefaultImage, Target: 1},
	})
	if err := cp.App.Sandbox.MaintainWarmPool(t.Context()); err != nil {
		t.Fatal(err)
	}
	var goldenID string
	if err := cp.DB.QueryRowContext(t.Context(), `SELECT id FROM snapshots WHERE kind='golden' AND state='ready'`).Scan(&goldenID); err != nil {
		t.Fatal(err)
	}
	cp.ReopenWithWarmTargets(t, nil)
	router := cp.HTTPHandler()

	templateBody := fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`}`, harness.DefaultImage)
	w := callAPI(router, apiRequest{token: harness.TenantToken, method: http.MethodPost, path: "/v1/templates", body: templateBody})
	if w.Code != http.StatusCreated {
		t.Fatalf("POST /v1/templates: %d %s", w.Code, w.Body.String())
	}
	var tpl types.Template
	if err := json.Unmarshal(w.Body.Bytes(), &tpl); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(tpl.ID, "tpl-") {
		t.Fatalf("template id = %q, want tpl-*", tpl.ID)
	}

	w = callAPI(router, apiRequest{
		token:  harness.TenantToken,
		method: http.MethodPost,
		path:   "/v1/sandboxes",
		body:   fmt.Sprintf(`{"image":%q,`+claimShapeJSON+`,"policy":{"mode":"none"}}`, harness.DefaultImage),
	})
	if w.Code != http.StatusCreated || strings.Contains(w.Body.String(), `"snapshot_id"`) {
		t.Fatalf("POST /v1/sandboxes must not expose snapshot_id: %d %s", w.Code, w.Body.String())
	}
	var delivery types.SandboxDelivery
	if err := json.Unmarshal(w.Body.Bytes(), &delivery); err != nil {
		t.Fatal(err)
	}
	w = callAPI(router, apiRequest{token: harness.TenantToken, method: http.MethodPost, path: "/v1/sandboxes/" + delivery.Sandbox.ID + "/checkpoint", body: "{}"})
	if w.Code != http.StatusCreated {
		t.Fatalf("POST checkpoint: %d %s", w.Code, w.Body.String())
	}
	var ckpt types.Checkpoint
	if err := json.Unmarshal(w.Body.Bytes(), &ckpt); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ckpt.ID, "ckpt-") {
		t.Fatalf("checkpoint id = %q, want ckpt-*", ckpt.ID)
	}

	denied := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"removed-rollback", http.MethodPost, "/v1/sandboxes/" + delivery.Sandbox.ID + "/rollback", `{"checkpoint_id":"` + ckpt.ID + `"}`},
		{"removed-builds", http.MethodPost, "/v1/builds", templateBody},
		{"removed-snapshots", http.MethodGet, "/v1/snapshots", ""},
		{"template-by-checkpoint-id", http.MethodGet, "/v1/templates/" + ckpt.ID, ""},
		{"checkpoint-by-template-id", http.MethodGet, "/v1/checkpoints/" + tpl.ID, ""},
		{"template-by-golden-id", http.MethodGet, "/v1/templates/" + goldenID, ""},
		{"checkpoint-by-golden-id", http.MethodGet, "/v1/checkpoints/" + goldenID, ""},
		{"claim-golden-as-template", http.MethodPost, "/v1/sandboxes", fmt.Sprintf(`{"template_id":%q,"policy":{"mode":"none"}}`, goldenID)},
		{"claim-golden-as-checkpoint", http.MethodPost, "/v1/sandboxes", fmt.Sprintf(`{"checkpoint_id":%q,"policy":{"mode":"none"}}`, goldenID)},
		{"fork-golden-as-template", http.MethodPost, "/v1/templates/" + goldenID + "/fork", `{"count":1}`},
		{"fork-golden-as-checkpoint", http.MethodPost, "/v1/checkpoints/" + goldenID + "/fork", `{"count":1}`},
		{"delete-golden-as-template", http.MethodDelete, "/v1/templates/" + goldenID, ""},
	}
	for _, tc := range denied {
		w := callAPI(router, apiRequest{token: harness.TenantToken, method: tc.method, path: tc.path, body: tc.body})
		if w.Code != http.StatusNotFound {
			t.Fatalf("%s: %s %s = %d %s, want 404", tc.name, tc.method, tc.path, w.Code, w.Body.String())
		}
	}
}
