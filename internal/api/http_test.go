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
	"github.com/woxQAQ/haven/internal/testapp"
	"github.com/woxQAQ/haven/internal/testfixture"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// claimShape is the fixture capacity that matches testfixture.ColdImage.
const claimShape = `"shape":{"vcpus":1,"memory_mib":128,"disk_mib":64}`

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
	hostOnly := false
	version, err := app.State.Credentials().WriteSecretVersion("tenant", map[string]string{
		"TOKEN": "fixture-value",
	})
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := app.State.Credentials().WriteSecretVersion("tenant", map[string]string{
		"TOKEN": "changed",
	})
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := app.Sandboxes.AdmitClaim(t.Context(), principal, "original", workflow.Intent{
		Action:     "claim",
		Image:      testfixture.ColdImage,
		Shape:      testfixture.ColdShape,
		TTLSeconds: 60,
		Env: map[string]types.EnvVar{
			"TOKEN": {
				Guest: &hostOnly,
				Inject: &types.Injection{
					Hosts: []string{
						"example.test",
					},
					Header: "Authorization",
				},
			},
		},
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
	body := fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":60,"credentials_version":%q,"env":{"TOKEN":{"guest":false,"inject":{"hosts":["example.test"],"header":"Authorization"}}}}`, testfixture.ColdImage, version)
	var result types.Result
	if err := json.Unmarshal(postClaim(t, handler, "original", body, http.StatusOK), &result); err != nil || result.OperationID != accepted.ID {
		t.Fatalf("replay returned operation %q, want %q: %v", result.OperationID, accepted.ID, err)
	}
	postClaim(t, handler, "original", fmt.Sprintf(`{"image":%q,`+claimShape+`,"ttl_seconds":60,"credentials_version":%q,"env":{"TOKEN":{"guest":false,"inject":{"hosts":["example.test"],"header":"Authorization"}}}}`, testfixture.ColdImage, replacement), http.StatusConflict)
	postClaim(t, handler, "new-key", body, http.StatusTooManyRequests)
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
