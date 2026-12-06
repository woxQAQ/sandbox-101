package sandbox

import (
	"context"
	"fmt"
	"strings"

	"github.com/woxQAQ/haven/internal/auth"
	"github.com/woxQAQ/haven/internal/errs"
	"github.com/woxQAQ/haven/internal/store"
	"github.com/woxQAQ/haven/internal/workflow"
	"github.com/woxQAQ/haven/types"
)

// DefaultMaxTenantCredentialVersions bounds uncollected secret versions per tenant.
const DefaultMaxTenantCredentialVersions = 64

// Credentials owns host-only credential version creation under admission and
// lifetime gates with per-tenant version caps.
type Credentials struct {
	store         *store.CredentialStore
	admissionGate *workflow.AdmissionGate
	lifetime      *workflow.Lifetime
	maxPerTenant  int
}

func newCredentials(credentialStore *store.CredentialStore, admissionGate *workflow.AdmissionGate, lifetime *workflow.Lifetime, maxPerTenant int) *Credentials {
	if maxPerTenant <= 0 {
		maxPerTenant = DefaultMaxTenantCredentialVersions
	}
	return &Credentials{
		store:         credentialStore,
		admissionGate: admissionGate,
		lifetime:      lifetime,
		maxPerTenant:  maxPerTenant,
	}
}

// Create freezes one immutable set of host-only credentials and their authorized
// egress injection descriptors for the calling tenant. It rejects creation in
// manual-recovery, draining, or shutting-down states and enforces a per-tenant cap.
func (c *Credentials) Create(_ context.Context, principal auth.Principal, req types.CredentialsRequest) (types.CredentialsVersion, error) {
	if principal.TenantID == "" || principal.SandboxID != "" {
		return types.CredentialsVersion{}, errs.ErrForbidden
	}
	if err := c.admissionGate.Check(); err != nil {
		return types.CredentialsVersion{}, err
	}
	if c.admissionGate.Draining() {
		return types.CredentialsVersion{}, fmt.Errorf("%w: node is draining", errs.ErrExhausted)
	}
	if !c.lifetime.Begin() {
		return types.CredentialsVersion{}, fmt.Errorf("%w: Haven is closing", errs.ErrConflict)
	}
	defer c.lifetime.End()
	if len(req.Credentials) == 0 || len(req.Credentials) > 64 {
		return types.CredentialsVersion{}, errs.InvalidInput("credentials require 1..64 entries")
	}
	entries := make(map[string]store.SecretEntry, len(req.Credentials))
	totalBytes := 0
	for name, input := range req.Credentials {
		if name == "" || len(name) > 256 || strings.ContainsAny(name, "=\x00\n") ||
			len(input.Value) == 0 || len(input.Value) > 1<<16 || strings.ContainsRune(input.Value, 0) ||
			input.Header == "" || strings.ContainsAny(input.Header, "\r\n\x00") ||
			strings.ContainsRune(input.Placeholder, 0) ||
			len(input.Hosts) == 0 {
			return types.CredentialsVersion{}, errs.InvalidInput("credential entry requires a valid name, value, header and authorized hosts")
		}
		for _, host := range input.Hosts {
			if host == "" || strings.ContainsRune(host, 0) {
				return types.CredentialsVersion{}, errs.InvalidInput("credential entry requires non-empty authorized hosts")
			}
		}
		totalBytes += len(name) + len(input.Value) + len(input.Header) + len(input.Placeholder)
		for _, host := range input.Hosts {
			totalBytes += len(host)
		}
		if totalBytes > 512<<10 {
			return types.CredentialsVersion{}, errs.InvalidInput("credentials payload exceeds maximum size")
		}
		entries[name] = store.SecretEntry{
			Value:       input.Value,
			Hosts:       append([]string(nil), input.Hosts...),
			Header:      input.Header,
			Placeholder: input.Placeholder,
		}
	}
	version, err := c.store.CreateTenantSecretVersion(principal.TenantID, entries, c.maxPerTenant)
	if err != nil {
		return types.CredentialsVersion{}, err
	}
	return types.CredentialsVersion{
		Version: version,
	}, nil
}
