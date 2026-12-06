package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/woxQAQ/haven/internal/api"
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/sandbox"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

func TestClaimResponsePreference(t *testing.T) {
	app, _, _, _ := testapp.SandboxFixture(t)
	handler := api.New(api.Services{
		Authentication:   app.Authentication,
		CommandAdmission: app.CommandAdmission,
		OperationMonitor: app.OperationMonitor,
		OperationViews:   app.OperationViews,
	})
	for _, tc := range []struct {
		name   string
		prefer []string
		status int
	}{
		{"default", nil, http.StatusOK},
		{"extension name", []string{
			"x-respond-async",
		}, http.StatusOK},
		{"extension value and parameter", []string{
			`mode=respond-async; respond-async`,
		}, http.StatusOK},
		{"quoted comma and escaped quote", []string{
			`note="one\", respond-async, two"`,
		}, http.StatusOK},
		{"list", []string{
			`note="one,two", ReSpOnD-AsYnC; x=1`,
		}, http.StatusAccepted},
		{"second field", []string{
			"wait=5",
			"RESPOND-ASYNC",
		}, http.StatusAccepted},
		{"empty value", []string{
			`respond-async=""`,
		}, http.StatusAccepted},
		{"first occurrence wins", []string{
			"respond-async=no, respond-async",
		}, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/sandboxes", strings.NewReader(fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":60}`, testfixture.ColdImage)))
			req.Header.Set("Authorization", "Bearer fixture-root-token")
			req.Header.Set("X-Tenant-ID", "tenant")
			req.Header.Set("Idempotency-Key", "preference-claim")
			for _, value := range tc.prefer {
				req.Header.Add("Prefer", value)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("Prefer %q returned HTTP %d, want %d", tc.prefer, w.Code, tc.status)
			}
		})
	}
}

func TestClaimReplayDuringDrain(t *testing.T) {
	app, _, _, _ := testapp.SandboxFixture(t)
	principal := auth.Principal{
		Root:     true,
		TenantID: "tenant",
	}
	version, err := app.State.Credentials().WriteSecretVersion("tenant", map[string]store.SecretEntry{
		"TOKEN": {
			Value: "fixture-value",
			Hosts: []string{
				"example.test",
			},
			Header: "Authorization",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := app.State.Credentials().WriteSecretVersion("tenant", map[string]store.SecretEntry{
		"TOKEN": {
			Value: "changed",
			Hosts: []string{
				"example.test",
			},
			Header: "Authorization",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := app.Sandboxes.AdmitClaim(t.Context(), principal, "original", workflow.Intent{
		Action:             "claim",
		Image:              testfixture.ColdImage,
		Shape:              testfixture.ColdShape,
		TTLSeconds:         60,
		CredentialsVersion: version,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Node.Drain(principal); err != nil {
		t.Fatal(err)
	}
	handler := api.New(api.Services{
		Authentication:   app.Authentication,
		CommandAdmission: app.CommandAdmission,
		OperationMonitor: app.OperationMonitor,
		OperationViews:   app.OperationViews,
	})
	body := fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":60,"credentials_version":%q}`, testfixture.ColdImage, version)
	var result types.Result
	if err := json.Unmarshal(postClaim(t, handler, "original", body, http.StatusOK), &result); err != nil || result.OperationID != accepted.ID {
		t.Fatalf("replay returned operation %q, want %q: %v", result.OperationID, accepted.ID, err)
	}
	postClaim(t, handler, "original", fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":60,"credentials_version":%q}`, testfixture.ColdImage, replacement), http.StatusConflict)
	postClaim(t, handler, "new-key", body, http.StatusTooManyRequests)
}

func TestPostCredentialsGateCapAndFreeze(t *testing.T) {
	app, _, guest, manager := testapp.SandboxFixture(t)
	handler := api.New(api.Services{
		Authentication:   app.Authentication,
		CommandAdmission: app.CommandAdmission,
		OperationMonitor: app.OperationMonitor,
		OperationViews:   app.OperationViews,
		Credentials:      app.Credentials,
	})
	postCred := func(body string, wantStatus int) []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/credentials", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer fixture-root-token")
		req.Header.Set("X-Tenant-ID", "tenant")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != wantStatus {
			t.Fatalf("POST /v1/credentials returned %d (%s), want %d", w.Code, w.Body.String(), wantStatus)
		}
		return w.Body.Bytes()
	}
	const validBody = `{"credentials":{"API_KEY":{"value":"fixture-secret-value","hosts":["api.example.test"],"header":"X-API-Key","placeholder":"placeholder-token"}}}`
	var created types.CredentialsVersion
	if err := json.Unmarshal(postCred(validBody, http.StatusCreated), &created); err != nil || created.Version == "" {
		t.Fatalf("unexpected credential response: %+v, err=%v", created, err)
	}
	// Claim derives host injection descriptors and guest placeholder strictly
	// from the frozen credential version without duplicating them in env.
	claimBody := fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":60,"credentials_version":%q,"env":{"VISIBLE":"ok"},"policy":{"mode":"proxy"}}`, testfixture.ColdImage, created.Version)
	var claimed types.Result
	if err := json.Unmarshal(postClaim(t, handler, "cred-claim", claimBody, http.StatusOK), &claimed); err != nil || claimed.Sandbox == nil {
		t.Fatalf("claim with frozen credential version failed: %+v, err=%v", claimed, err)
	}
	if len(guest.Activations) != 1 || guest.Activations[0].Env["API_KEY"] != "placeholder-token" || guest.Activations[0].Env["VISIBLE"] != "ok" {
		t.Fatalf("guest did not receive derived placeholder: %+v", guest.Activations)
	}
	manager.Mu.Lock()
	bound := manager.Binds[claimed.Sandbox.ID]
	manager.Mu.Unlock()
	if got := bound["API_KEY"]; got.Value != "fixture-secret-value" || got.Header != "X-API-Key" || !reflect.DeepEqual(got.Hosts, []string{
		"api.example.test",
	}) || got.Placeholder != "placeholder-token" {
		t.Fatalf("egress did not bind frozen credential descriptor: %+v", got)
	}
	// Colliding guest env key against a credential version entry is rejected.
	collideBody := fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":60,"credentials_version":%q,"env":{"API_KEY":"override"},"policy":{"mode":"proxy"}}`, testfixture.ColdImage, created.Version)
	postClaim(t, handler, "cred-collide", collideBody, http.StatusBadRequest)

	// Per-tenant version cap returns 429 Too Many Requests.
	for i := 1; i < sandbox.DefaultMaxTenantCredentialVersions; i++ {
		postCred(validBody, http.StatusCreated)
	}
	postCred(validBody, http.StatusTooManyRequests)

	// Drain gate rejects new credential creation.
	if err := app.Node.Drain(auth.Principal{
		Root:     true,
		TenantID: "tenant",
	}); err != nil {
		t.Fatal(err)
	}
	postCred(validBody, http.StatusTooManyRequests)
}

func TestClaimReplayAfterTTLLimitChange(t *testing.T) {
	app, _, _, _ := testapp.SandboxFixture(t)
	handler := func(app *application.App) http.Handler {
		return api.New(api.Services{
			Authentication:   app.Authentication,
			CommandAdmission: app.CommandAdmission,
			OperationMonitor: app.OperationMonitor,
			OperationViews:   app.OperationViews,
		})
	}
	body := fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":600}`, testfixture.ColdImage)
	var original, replay types.Result
	if err := json.Unmarshal(postClaim(t, handler(app), "original", body, http.StatusOK), &original); err != nil || original.OperationID == "" {
		t.Fatal("missing original claim result", err)
	}
	if err := app.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	opts := app.Options
	opts.Initialize = false
	opts.MaxTTL = 5 * time.Minute
	restarted, err := application.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = restarted.Close(context.Background())
	})
	router := handler(restarted)
	if err := json.Unmarshal(postClaim(t, router, "original", body, http.StatusOK), &replay); err != nil || !reflect.DeepEqual(original, replay) {
		t.Fatal("replay changed the frozen claim result", err)
	}
	postClaim(t, router, "original", strings.Replace(body, "600", "601", 1), http.StatusConflict)
	postClaim(t, router, "new-key", body, http.StatusBadRequest)
}

func postClaim(t *testing.T, handler http.Handler, key, body string, status int) []byte {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/sandboxes", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer fixture-root-token")
	req.Header.Set("X-Tenant-ID", "tenant")
	req.Header.Set("Idempotency-Key", key)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != status {
		t.Fatalf("POST claim returned %d, want %d", w.Code, status)
	}
	return w.Body.Bytes()
}

// claimShape is the fixture capacity that matches testfixture.ColdImage.
const claimShape = `"shape":{"vcpus":1,"memory_mib":128,"disk_mib":64}`
