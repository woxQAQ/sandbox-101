package sandbox

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/host"
	"github.com/woxQAQ/silo/internal/sandbox/internal/dbgen"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

const (
	maxForkBranches    = 32
	minForkConcurrency = 4
)

func defaultForkConcurrency(cpus int) int {
	return min(max(minForkConcurrency, cpus*2/3), maxForkBranches)
}

type forkBranch struct {
	sandboxID    string
	token        string
	vm           VMRecord
	settings     Settings
	directPolicy *host.NetworkPolicy
	prepared     preparedActivation
}

// forkSourceRef names exactly one fork source kind and ID.
type forkSourceRef struct {
	sandboxID    string
	templateID   string
	checkpointID string
}

// forkFingerprint is the idempotency request shape for batch forks: the source
// identity plus the canonical fork request.
type forkFingerprint struct {
	SandboxID    string            `json:"sandbox_id,omitempty"`
	TemplateID   string            `json:"template_id,omitempty"`
	CheckpointID string            `json:"checkpoint_id,omitempty"`
	Request      types.ForkRequest `json:"request"`
}

type forkExecPlan struct {
	principal auth.Principal
	source    forkSourceRef
	request   types.ForkRequest
	count     int
	guard     *idemGuard
}

type preIssuedToken struct {
	id     string
	token  string
	digest string
}

type forkReserveParams struct {
	tenantID string
	count    int
	settings Settings
	source   forkSource
	guard    *idemGuard
}

// Fork clones 1-32 independent sandboxes from a running or paused sandbox. When
// forking a running sandbox, one shared internal snapshot is captured and then
// cleaned up after all branches finish. On any failure, previously created
// branches in the batch are cleaned up cleanly.
func (s *Service) Fork(
	ctx context.Context,
	principal auth.Principal,
	key, sandboxID string,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	return s.forkFrom(ctx, principal, key, forkSourceRef{
		sandboxID: sandboxID,
	}, req)
}

// ForkCheckpoint clones 1-32 independent sandboxes from a checkpoint.
func (s *Service) ForkCheckpoint(
	ctx context.Context,
	principal auth.Principal,
	key, checkpointID string,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	return s.forkFrom(ctx, principal, key, forkSourceRef{
		checkpointID: checkpointID,
	}, req)
}

// ForkTemplate clones 1-32 independent sandboxes from a tenant template.
func (s *Service) ForkTemplate(
	ctx context.Context,
	principal auth.Principal,
	key, templateID string,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	return s.forkFrom(ctx, principal, key, forkSourceRef{
		templateID: templateID,
	}, req)
}

func (s *Service) forkFrom(
	ctx context.Context,
	principal auth.Principal,
	key string,
	ref forkSourceRef,
	req types.ForkRequest,
) (types.ForkDelivery, error) {
	if principal.SandboxID != "" || principal.TenantID == "" {
		return types.ForkDelivery{}, errs.Fail(auth.ErrForbidden, "sandbox.fork")
	}
	count := normalizeForkCount(req.Count)
	if count == 0 {
		return types.ForkDelivery{}, errs.InvalidInput("sandbox.fork", "fork count must be between 1 and 32")
	}
	if ref.sandboxID == "" && ref.templateID == "" && ref.checkpointID == "" {
		return types.ForkDelivery{}, errs.InvalidInput("sandbox.fork", "fork requires exactly one source")
	}
	end, err := s.beginMutation()
	if err != nil {
		return types.ForkDelivery{}, err
	}
	defer end()

	return runIdempotent(ctx, s, idemSpec{
		ScopeID:        principal.TenantID,
		Key:            key,
		Action:         idemActionFork,
		RejectDraining: true,
		Request: forkFingerprint{
			SandboxID:    ref.sandboxID,
			TemplateID:   ref.templateID,
			CheckpointID: ref.checkpointID,
			Request:      canonicalForkRequest(req, count),
		},
	}, func(guard *idemGuard) (types.ForkDelivery, error) {
		return s.executeFork(ctx, forkExecPlan{
			principal: principal,
			source:    ref,
			request:   req,
			count:     count,
			guard:     guard,
		})
	})
}

// normalizeForkCount maps the implicit zero count to one and reports 0 when the
// explicit count is outside the supported 1-32 branch range.
func normalizeForkCount(count int) int {
	switch {
	case count == 0:
		return 1
	case count < 1 || count > maxForkBranches:
		return 0
	default:
		return count
	}
}

func (s *Service) executeFork(ctx context.Context, plan forkExecPlan) (types.ForkDelivery, error) {
	settings, err := s.resolveForkSettings(ctx, plan.principal, plan.source, plan.request)
	if err != nil {
		return types.ForkDelivery{}, err
	}
	source, err := s.loadForkSource(ctx, plan.principal, plan.source, plan.guard)
	if err != nil {
		return types.ForkDelivery{}, err
	}
	defer s.releaseForkSource(source)

	branches, err := s.reserveForkBranches(ctx, forkReserveParams{
		tenantID: plan.principal.TenantID,
		count:    plan.count,
		settings: settings,
		source:   source,
		guard:    plan.guard,
	})
	if err != nil {
		return types.ForkDelivery{}, err
	}

	rollbackBatch := func(cause error) (types.ForkDelivery, error) {
		s.rollbackForkBranches(branches, cause)
		return types.ForkDelivery{}, cause
	}
	if err := s.startForkBranches(ctx, plan.principal.TenantID, branches, source); err != nil {
		return rollbackBatch(err)
	}
	if err := s.commitForkBranches(ctx, branches); err != nil {
		return rollbackBatch(err)
	}
	out, err := s.buildForkDelivery(ctx, plan.principal, branches)
	if err != nil {
		return rollbackBatch(err)
	}
	return out, nil
}

func (s *Service) resolveForkSettings(
	ctx context.Context,
	principal auth.Principal,
	ref forkSourceRef,
	req types.ForkRequest,
) (Settings, error) {
	input := settingsInput{
		Env:                req.Env,
		Metadata:           req.Metadata,
		Policy:             req.Policy,
		CredentialsVersion: req.CredentialsVersion,
		TTLSeconds:         req.TTLSeconds,
		OnExpire:           req.OnExpire,
		AutoRenew:          req.AutoRenew,
	}
	if ref.sandboxID != "" && input.Policy.Mode == "" {
		_, sourceSettings, err := s.loadAuthorizedSandbox(ctx, principal, ref.sandboxID)
		if err != nil {
			return Settings{}, err
		}
		input.Policy = sourceSettings.Policy
	}
	return s.prepareSettings(principal, input)
}

// loadForkSource pins the immutable snapshot a batch will clone from: a
// template or checkpoint directly, or a temporary capture of a sandbox.
func (s *Service) loadForkSource(
	ctx context.Context,
	principal auth.Principal,
	ref forkSourceRef,
	guard *idemGuard,
) (forkSource, error) {
	var resource resourceRef
	switch {
	case ref.checkpointID != "":
		resource = resourceRef{
			kind: checkpointKind,
			id:   ref.checkpointID,
		}
	case ref.templateID != "":
		resource = resourceRef{
			kind: templateKind,
			id:   ref.templateID,
		}
	default:
		return s.prepareForkSourceSandbox(ctx, principal, ref.sandboxID, guard)
	}
	snap, manifest, releasePin, err := s.loadAndPinResource(ctx, principal, resource)
	if err != nil {
		return forkSource{}, err
	}
	return forkSource{
		resource:   resource,
		Snapshot:   snap,
		Manifest:   manifest,
		ReleasePin: releasePin,
	}, nil
}

func (s *Service) releaseForkSource(source forkSource) {
	if source.ReleasePin != nil {
		source.ReleasePin()
	}
	if !source.Ephemeral {
		return
	}
	bg := context.Background()
	snap := source.Snapshot
	var retired bool
	if markErr := store.WithWriteTx(bg, s.database, func(tx *sql.Tx) error {
		var err error
		retired, err = s.retireSnapshotIfUnusedInTx(bg, tx, snap.ID, true)
		return err
	}); markErr != nil {
		slog.Warn("silo failed to mark fork source snapshot deleting", "snapshot", snap.ID, errs.LogAttr(markErr))
		return
	}
	if retired {
		s.cleanupRetired(bg, snap.ID)
	}
}

func (source forkSource) recheck(ctx context.Context, tx *sql.Tx, tenantID string) error {
	if source.resource.id != "" {
		return source.resource.recheck(ctx, tx, tenantID, source.Snapshot)
	}
	var current dbgen.Snapshot
	var err error
	if source.Ephemeral {
		current, err = dbgen.New(tx).GetSnapshot(ctx, source.Snapshot.ID)
	} else {
		current, err = suspendedSnapshot(ctx, tx, source.sandbox)
	}
	if err != nil {
		return err
	}
	if current.TenantID != tenantID || current.State != "ready" || current.ManifestSha256 != source.Snapshot.ManifestSha256 {
		return ErrConflict
	}
	return validateSnapshotManifest(current, source.Manifest)
}

type forkSource struct {
	resource   resourceRef
	sandbox    dbgen.Sandbox
	Snapshot   dbgen.Snapshot
	Manifest   SnapshotManifest
	Ephemeral  bool
	ReleasePin func()
}

func (s *Service) prepareForkSourceSandbox(ctx context.Context, principal auth.Principal, sandboxID string, guard *idemGuard) (forkSource, error) {
	unlockLife := s.lifecycleLocks.Lock(sandboxID)
	defer unlockLife()

	row, settings, err := s.loadAuthorizedSandbox(ctx, principal, sandboxID)
	if err != nil {
		return forkSource{}, err
	}
	if row.Fenced != 0 {
		return forkSource{}, errs.Fail(ErrConflict, "sandbox.fork.source_fenced", slog.String("sandbox", sandboxID))
	}
	switch row.State {
	case types.StateRunning:
		if !time.Now().UTC().Before(settings.Deadline) {
			return forkSource{}, errs.Fail(ErrConflict, "sandbox.fork.lease_expired", slog.String("sandbox", sandboxID))
		}
		vm, err := s.loadVM(ctx, row.VmID)
		if err != nil {
			return forkSource{}, err
		}
		captured, err := s.captureVM(ctx, captureParams{
			VM:              vm,
			TenantID:        row.TenantID,
			SkipContentHash: true,
			ResumeAfter:     true,
			Guard:           guard,
		})
		if err != nil {
			return forkSource{}, err
		}
		return forkSource{
			Snapshot:   captured.Snapshot,
			Manifest:   captured.Manifest,
			Ephemeral:  true,
			ReleasePin: captured.ReleasePin,
		}, nil

	case types.StatePaused:
		snap, manifest, release, err := s.pinSource(ctx, func(tx *sql.Tx) (dbgen.Snapshot, error) {
			return suspendedSnapshot(ctx, tx, row)
		})
		if err != nil {
			return forkSource{}, err
		}
		return forkSource{
			Snapshot:   snap,
			Manifest:   manifest,
			sandbox:    row,
			ReleasePin: release,
		}, nil

	default:
		return forkSource{}, errs.Fail(ErrConflict, "sandbox.fork.invalid_state",
			slog.String("sandbox", sandboxID),
			slog.String("state", row.State),
		)
	}
}
