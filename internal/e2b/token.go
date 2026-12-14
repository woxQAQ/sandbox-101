package e2b

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/types"
)

const (
	envdTokenPurpose    = "e2b-envd-v1"
	trafficTokenPurpose = "e2b-traffic-v1"
	fileSigTokenPurpose = "e2b-file-sig-v1"
)

// CapabilitySigner signs and verifies domain-separated capability tokens using
// the node-private key set (with offline rotation overlap).
type CapabilitySigner interface {
	SignCapability(purpose string, parts ...string) string
	VerifyCapability(signature, purpose string, parts ...string) bool
}

type envdTokenClaims struct {
	Sandbox string `json:"s"`
	Tenant  string `json:"t"`
	Epoch   string `json:"e"`
}

// issueEnvdToken mints a stateless, sandbox-scoped envdAccessToken bound to
// (sandbox_id, tenant_id, creation_epoch). Lease enforcement stays dynamic in
// Dataplane.AdmitData / Dataplane.Connect so set_timeout() never invalidates it.
func issueEnvdToken(signer CapabilitySigner, sb types.Sandbox) string {
	claims := envdTokenClaims{
		Sandbox: sb.ID,
		Tenant:  sb.TenantID,
		Epoch:   sb.Epoch,
	}
	raw, _ := json.Marshal(claims)
	body := base64.RawURLEncoding.EncodeToString(raw)
	sig := signer.SignCapability(envdTokenPurpose, body)
	return body + "." + sig
}

// issueTrafficToken mints a domain-separated sandbox-scoped token for
// non-envd user port access (E2b-Traffic-Access-Token).
func issueTrafficToken(signer CapabilitySigner, sb types.Sandbox) string {
	claims := envdTokenClaims{
		Sandbox: sb.ID,
		Tenant:  sb.TenantID,
		Epoch:   sb.Epoch,
	}
	raw, _ := json.Marshal(claims)
	body := base64.RawURLEncoding.EncodeToString(raw)
	sig := signer.SignCapability(trafficTokenPurpose, body)
	return body + "." + sig
}

// verifyTrafficToken validates either a trafficAccessToken (e2b-traffic-v1) or
// an envdAccessToken (e2b-envd-v1) bound to wantSandboxID.
func verifyTrafficToken(signer CapabilitySigner, token, wantSandboxID string) (auth.Principal, string, bool) {
	if p, ep, ok := verifyPurposeToken(signer, trafficTokenPurpose, token, wantSandboxID); ok {
		return p, ep, true
	}
	return verifyPurposeToken(signer, envdTokenPurpose, token, wantSandboxID)
}

func verifyEnvdToken(signer CapabilitySigner, token, wantSandboxID string) (auth.Principal, string, bool) {
	return verifyPurposeToken(signer, envdTokenPurpose, token, wantSandboxID)
}

func verifyPurposeToken(signer CapabilitySigner, purpose, token, wantSandboxID string) (auth.Principal, string, bool) {
	body, sig, ok := strings.Cut(strings.TrimSpace(token), ".")
	if !ok || body == "" || sig == "" {
		return auth.Principal{}, "", false
	}
	if !signer.VerifyCapability(sig, purpose, body) {
		return auth.Principal{}, "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return auth.Principal{}, "", false
	}
	var claims envdTokenClaims
	if json.Unmarshal(raw, &claims) != nil {
		return auth.Principal{}, "", false
	}
	if claims.Sandbox == "" || claims.Tenant == "" || claims.Epoch == "" {
		return auth.Principal{}, "", false
	}
	if subtle.ConstantTimeCompare([]byte(claims.Sandbox), []byte(wantSandboxID)) != 1 {
		return auth.Principal{}, "", false
	}
	return auth.Principal{
		TenantID:  claims.Tenant,
		SandboxID: claims.Sandbox,
	}, claims.Epoch, true
}

// verifyPresignedFileQuery validates optional presigned /files URL parameters
// signed under the separate e2b-file-sig-v1 domain.
func verifyPresignedFileQuery(signer CapabilitySigner, r *http.Request, sandboxID, path, op string) (auth.Principal, string, bool) {
	q := r.URL.Query()
	sig := q.Get("signature")
	expStr := q.Get("signature_expiration")
	body := q.Get("signature_body")
	if sig == "" || expStr == "" || body == "" {
		return auth.Principal{}, "", false
	}
	exp, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || time.Now().Unix() >= exp {
		return auth.Principal{}, "", false
	}
	if !signer.VerifyCapability(sig, fileSigTokenPurpose, body, path, op, expStr) {
		return auth.Principal{}, "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return auth.Principal{}, "", false
	}
	var claims envdTokenClaims
	if json.Unmarshal(raw, &claims) != nil || claims.Sandbox != sandboxID || claims.Tenant == "" || claims.Epoch == "" {
		return auth.Principal{}, "", false
	}
	return auth.Principal{
		TenantID:  claims.Tenant,
		SandboxID: claims.Sandbox,
	}, claims.Epoch, true
}

func extractEnvdAccessToken(r *http.Request) string {
	if token := strings.TrimSpace(r.Header.Get("X-Access-Token")); token != "" {
		return token
	}
	if token := strings.TrimSpace(r.Header.Get("E2b-Traffic-Access-Token")); token != "" {
		return token
	}
	if authHeader := r.Header.Get("Authorization"); strings.HasPrefix(authHeader, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	}
	return ""
}
