package sandbox

import (
	"context"
	"fmt"
	"strings"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/internal/store/credential"
	"github.com/woxQAQ/silo/internal/syncutil"
	"github.com/woxQAQ/silo/types"
)

// DefaultMaxTenantCredentialVersions bounds uncollected secret versions per tenant.
const DefaultMaxTenantCredentialVersions = 64

// Credentials owns host-only credential version creation under admission and
// lifetime gates with per-tenant version caps.
type Credentials struct {
	store         *credential.Store
	admissionGate *syncutil.AdmissionGate
	lifetime      *syncutil.Lifetime
	maxPerTenant  int
}

func NewCredentials(credentialStore *credential.Store, admissionGate *syncutil.AdmissionGate, lifetime *syncutil.Lifetime, maxPerTenant int) *Credentials {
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
// egress injection descriptors for the calling tenant.
func (c *Credentials) Create(_ context.Context, principal auth.Principal, req types.CredentialsRequest) (types.CredentialsVersion, error) {
	if principal.TenantID == "" || principal.SandboxID != "" {
		return types.CredentialsVersion{}, errs.Fail(auth.ErrForbidden, "sandbox.credentials.create")
	}
	if err := c.admissionGate.Check(); err != nil {
		return types.CredentialsVersion{}, err
	}
	if c.admissionGate.Draining() {
		return types.CredentialsVersion{}, errs.Fail(syncutil.ErrDraining, "sandbox.credentials.create")
	}
	if !c.lifetime.Begin() {
		return types.CredentialsVersion{}, errs.Fail(syncutil.ErrClosing, "sandbox.credentials.create")
	}
	defer c.lifetime.End()
	if len(req.Credentials) == 0 || len(req.Credentials) > 64 {
		return types.CredentialsVersion{}, errs.InvalidInput("sandbox.credentials.create", "credentials require 1..64 entries")
	}
	entries := make(map[string]credential.SecretEntry, len(req.Credentials))
	totalBytes := 0
	for name, input := range req.Credentials {
		if name == "" || len(name) > 256 || strings.ContainsAny(name, "=\x00\n") ||
			len(input.Value) == 0 || len(input.Value) > 1<<16 || strings.ContainsRune(input.Value, 0) ||
			input.Header == "" || strings.ContainsAny(input.Header, "\r\n\x00") ||
			strings.ContainsRune(input.Placeholder, 0) ||
			len(input.Hosts) == 0 {
			return types.CredentialsVersion{}, errs.InvalidInput("sandbox.credentials.create", "credential entry requires a valid name, value, header and authorized hosts")
		}
		for _, host := range input.Hosts {
			if host == "" || strings.ContainsRune(host, 0) {
				return types.CredentialsVersion{}, errs.InvalidInput("sandbox.credentials.create", "credential entry requires non-empty authorized hosts")
			}
		}
		totalBytes += len(name) + len(input.Value) + len(input.Header) + len(input.Placeholder)
		for _, host := range input.Hosts {
			totalBytes += len(host)
		}
		if totalBytes > 512<<10 {
			return types.CredentialsVersion{}, errs.InvalidInput("sandbox.credentials.create", "credentials payload exceeds maximum size")
		}
		entries[name] = credential.SecretEntry{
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

// VerifySandboxTokenCredentials checks that every committed sandbox token
// digest in db matches the corresponding token file in credentials.
func VerifySandboxTokenCredentials(ctx context.Context, db store.DBTX, credentials *credential.Store) error {
	rows, err := dbgen.New(db).ListSandboxTokenDigests(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		token, err := credentials.ReadSandboxToken(row.ID)
		if err != nil {
			return err
		}
		if auth.TokenDigest(token) != row.TokenDigest {
			return fmt.Errorf("%w: sandbox %s credential disagrees with committed digest", store.ErrRecovery, row.ID)
		}
	}
	return nil
}
