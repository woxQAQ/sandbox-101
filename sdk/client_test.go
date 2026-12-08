package sdk_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/woxQAQ/silo/sdk"
	"github.com/woxQAQ/silo/types"
)

func TestHTTPFailuresEndAtSiloContract(t *testing.T) {
	t.Run("structured_json_error", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":"forbidden","message":"root access required"}`))
		}))
		defer server.Close()
		client := sdk.New(server.URL, "unused-test-token")
		for _, connect := range []bool{false, true} {
			var err error
			if connect {
				_, err = client.Connect(context.Background(), "sandbox")
			} else {
				_, err = client.Get(context.Background(), "sandbox")
			}
			var apiErr *sdk.APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusForbidden ||
				apiErr.Code != types.CodeForbidden || apiErr.Message != "root access required" {
				t.Fatalf("HTTP error did not retain the Silo wire contract: %#v", err)
			}
		}
	})

	t.Run("non_json_error_fallback", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("upstream proxy failure"))
		}))
		defer server.Close()
		client := sdk.New(server.URL, "unused-test-token")
		_, err := client.Get(context.Background(), "sandbox")
		var apiErr *sdk.APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadGateway || apiErr.ShouldRetry != nil {
			t.Fatalf("non-JSON HTTP error did not return *sdk.APIError with status 502 and nil ShouldRetry: %#v", err)
		}
	})

	t.Run("should_retry_three_state_headers", func(t *testing.T) {
		cases := []struct {
			name            string
			header          string
			retryAfter      string
			status          int
			body            string
			wantShouldRetry *bool
			wantRetryAfter  string
		}{
			{
				name:            "true_with_retry_after",
				header:          "true",
				retryAfter:      "1",
				status:          http.StatusServiceUnavailable,
				body:            `{"code":"temporarily_unavailable","message":"temporary service failure"}`,
				wantShouldRetry: new(true),
				wantRetryAfter:  "1",
			},
			{
				name:            "false",
				header:          "false",
				status:          http.StatusServiceUnavailable,
				body:            `{"code":"result_unknown","message":"effect outcome unknown"}`,
				wantShouldRetry: new(false),
			},
			{
				name:            "omitted_undefined",
				status:          http.StatusInternalServerError,
				body:            `{"code":"internal","message":"internal service error"}`,
				wantShouldRetry: nil,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if tc.header != "" {
						w.Header().Set(types.HeaderShouldRetry, tc.header)
					}
					if tc.retryAfter != "" {
						w.Header().Set("Retry-After", tc.retryAfter)
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
				}))
				defer server.Close()
				client := sdk.New(server.URL, "unused-test-token")
				_, err := client.Get(context.Background(), "sandbox")
				var apiErr *sdk.APIError
				if !errors.As(err, &apiErr) {
					t.Fatalf("expected *sdk.APIError, got %#v", err)
				}
				if (apiErr.ShouldRetry == nil) != (tc.wantShouldRetry == nil) ||
					(apiErr.ShouldRetry != nil && *apiErr.ShouldRetry != *tc.wantShouldRetry) {
					t.Fatalf("ShouldRetry = %v, want %v", apiErr.ShouldRetry, tc.wantShouldRetry)
				}
				if apiErr.RetryAfter != tc.wantRetryAfter {
					t.Fatalf("RetryAfter = %q, want %q", apiErr.RetryAfter, tc.wantRetryAfter)
				}
			})
		}
	})
}
