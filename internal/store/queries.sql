-- Node state queries.

-- name: GetNodeState :one
SELECT id, draining, boot_id, updated_at
FROM node_state
WHERE id = 1;

-- name: UpsertNodeState :exec
INSERT INTO node_state (id, draining, boot_id, updated_at)
VALUES (1, sqlc.arg(draining), sqlc.arg(boot_id), sqlc.arg(updated_at))
ON CONFLICT(id) DO UPDATE SET
	draining = excluded.draining,
	boot_id = excluded.boot_id,
	updated_at = excluded.updated_at;

-- Image queries (node-public, no namespace, no TTL).

-- name: CreateImage :exec
INSERT INTO images (
	digest, state, arch, default_guest_json, storage_meta_json, size_bytes, created_at, updated_at
) VALUES (
	sqlc.arg(digest), sqlc.arg(state), sqlc.arg(arch), sqlc.arg(default_guest_json),
	sqlc.arg(storage_meta_json), sqlc.arg(size_bytes), sqlc.arg(created_at), sqlc.arg(updated_at)
);

-- name: GetImage :one
SELECT digest, state, arch, default_guest_json, storage_meta_json, size_bytes, created_at, updated_at
FROM images
WHERE digest = sqlc.arg(digest);

-- name: ListImages :many
SELECT digest, state, arch, default_guest_json, storage_meta_json, size_bytes, created_at, updated_at
FROM images
WHERE (created_at, digest) > (sqlc.arg(after_time), sqlc.arg(after_id))
	AND (sqlc.arg(states) = '' OR instr(sqlc.arg(states), ',' || state || ',') > 0)
ORDER BY created_at ASC, digest ASC
LIMIT sqlc.arg(max_rows);

-- name: ListDeletingImages :many
SELECT digest, state, arch, default_guest_json, storage_meta_json, size_bytes, created_at, updated_at
FROM images
WHERE state = 'deleting'
ORDER BY updated_at ASC, digest ASC;

-- name: RecordImportingImage :execrows
UPDATE images
SET storage_meta_json = sqlc.arg(storage_meta_json),
	size_bytes = sqlc.arg(size_bytes),
	updated_at = sqlc.arg(updated_at)
WHERE digest = sqlc.arg(digest) AND state = 'importing';

-- name: MarkImageReady :execrows
UPDATE images
SET
	state = 'ready',
	arch = sqlc.arg(arch),
	default_guest_json = sqlc.arg(default_guest_json),
	storage_meta_json = sqlc.arg(storage_meta_json),
	size_bytes = sqlc.arg(size_bytes),
	updated_at = sqlc.arg(updated_at)
WHERE digest = sqlc.arg(digest) AND state = 'importing';

-- name: MarkImageDeleting :execrows
UPDATE images
SET
	state = 'deleting',
	updated_at = sqlc.arg(updated_at)
WHERE digest = sqlc.arg(digest) AND state IN ('importing', 'ready');

-- name: CountActiveSandboxesForImage :one
SELECT COUNT(*) AS count
FROM sandboxes
WHERE base_image_digest = sqlc.arg(digest) AND state <> 'destroyed';

-- name: CountSnapshotsForImage :one
SELECT COUNT(*) AS count
FROM snapshots
WHERE image_digest = sqlc.arg(digest);

-- name: CountUnreleasedInstancesForImage :one
SELECT COUNT(*) AS count
FROM instances
WHERE image_digest = sqlc.arg(digest) AND state <> 'released';

-- name: DeleteImageRecord :execrows
DELETE FROM images
WHERE digest = sqlc.arg(digest) AND state = 'deleting';

-- name: ResolveReadyImageByReference :one
SELECT
	i.digest, i.state, i.arch, i.default_guest_json, i.storage_meta_json, i.size_bytes, i.created_at, i.updated_at
FROM image_references r
JOIN images i ON i.digest = r.digest
WHERE r.reference = sqlc.arg(reference) AND i.state = 'ready';

-- name: UpsertImageReference :exec
INSERT INTO image_references (reference, digest, updated_at)
VALUES (sqlc.arg(reference), sqlc.arg(digest), sqlc.arg(updated_at))
ON CONFLICT(reference) DO UPDATE SET
	digest = excluded.digest,
	updated_at = excluded.updated_at;

-- name: DeleteImageReferencesForDigest :execrows
DELETE FROM image_references
WHERE digest = sqlc.arg(digest);

-- name: MarkImportingImagesDeleting :execrows
UPDATE images
SET
	state = 'deleting',
	updated_at = sqlc.arg(updated_at)
WHERE state = 'importing';

-- Snapshot queries (namespace-private, unified visible Capture & internal Pause).

-- name: CreateSnapshot :exec
INSERT INTO snapshots (
	id, namespace, state, source_sandbox_id, image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	compat_fingerprint, storage_meta_json, size_bytes,
	internal_sandbox_id, created_at, updated_at
) VALUES (
	sqlc.arg(id), sqlc.arg(namespace), sqlc.arg(state), sqlc.arg(source_sandbox_id), sqlc.arg(image_digest),
	sqlc.arg(shape_vcpus), sqlc.arg(shape_memory_mib), sqlc.arg(shape_disk_mib),
	sqlc.arg(compat_fingerprint), sqlc.arg(storage_meta_json), sqlc.arg(size_bytes),
	sqlc.narg(internal_sandbox_id), sqlc.arg(created_at), sqlc.arg(updated_at)
);

-- name: GetVisibleSnapshot :one
SELECT
	id, namespace, state, source_sandbox_id, image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	compat_fingerprint, storage_meta_json, size_bytes,
	internal_sandbox_id, created_at, updated_at
FROM snapshots
WHERE id = sqlc.arg(id)
	AND namespace = sqlc.arg(namespace)
	AND internal_sandbox_id IS NULL;

-- name: GetSnapshotByID :one
SELECT
	id, namespace, state, source_sandbox_id, image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	compat_fingerprint, storage_meta_json, size_bytes,
	internal_sandbox_id, created_at, updated_at
FROM snapshots
WHERE id = sqlc.arg(id);

-- name: ListVisibleSnapshotsByNamespace :many
SELECT
	id, namespace, state, source_sandbox_id, image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	compat_fingerprint, storage_meta_json, size_bytes,
	internal_sandbox_id, created_at, updated_at
FROM snapshots
WHERE namespace = sqlc.arg(namespace)
	AND internal_sandbox_id IS NULL
	AND (created_at, id) > (sqlc.arg(after_time), sqlc.arg(after_id))
	AND (sqlc.arg(states) = '' OR instr(sqlc.arg(states), ',' || state || ',') > 0)
	AND (sqlc.arg(source) = '' OR source_sandbox_id = sqlc.arg(source))
ORDER BY created_at ASC, id ASC
LIMIT sqlc.arg(max_rows);

-- name: ListDeletingSnapshots :many
SELECT
	id, namespace, state, source_sandbox_id, image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	compat_fingerprint, storage_meta_json, size_bytes,
	internal_sandbox_id, created_at, updated_at
FROM snapshots
WHERE state = 'deleting'
ORDER BY updated_at ASC, id ASC;

-- name: MarkSnapshotReady :execrows
UPDATE snapshots
SET
	state = 'ready',
	compat_fingerprint = sqlc.arg(compat_fingerprint),
	storage_meta_json = sqlc.arg(storage_meta_json),
	size_bytes = sqlc.arg(size_bytes),
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id) AND state = 'capturing';

-- name: MarkVisibleSnapshotDeleting :execrows
UPDATE snapshots
SET
	state = 'deleting',
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND namespace = sqlc.arg(namespace)
	AND internal_sandbox_id IS NULL
	AND state IN ('capturing', 'ready');

-- name: MarkInternalSnapshotDeleting :execrows
UPDATE snapshots
SET
	state = 'deleting',
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND internal_sandbox_id IS NOT NULL
	AND state IN ('capturing', 'ready');

-- name: CountActiveSandboxesForSnapshot :one
SELECT COUNT(*) AS count
FROM sandboxes
WHERE state <> 'destroyed'
	AND ((source_kind = 'snapshot' AND source_id = sqlc.arg(snapshot_id))
		OR sleep_snapshot_id = sqlc.arg(snapshot_id));

-- name: CountUnreleasedInstancesForSnapshot :one
SELECT COUNT(*) AS count
FROM instances
WHERE source_snapshot_id = sqlc.arg(snapshot_id) AND state <> 'released';

-- name: DeleteSnapshotRecord :execrows
DELETE FROM snapshots
WHERE id = sqlc.arg(id) AND state IN ('capturing', 'deleting');

-- Sandbox queries (namespace-private aggregate root with monotonic OCC revision).

-- name: CreateSandbox :exec
INSERT INTO sandboxes (
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
) VALUES (
	sqlc.arg(id), sqlc.arg(namespace), sqlc.arg(state), sqlc.arg(pending_op), sqlc.arg(pending_meta_json), sqlc.arg(revision),
	sqlc.arg(source_kind), sqlc.arg(source_id), sqlc.arg(base_image_digest),
	sqlc.arg(shape_vcpus), sqlc.arg(shape_memory_mib), sqlc.arg(shape_disk_mib),
	sqlc.arg(labels_json), sqlc.arg(guest_json), sqlc.arg(on_expire), sqlc.arg(auto_renew), sqlc.arg(wake_on_access),
	sqlc.arg(allowed_hosts_json), sqlc.narg(sealed_blob), sqlc.narg(sleep_snapshot_id),
	sqlc.arg(ttl_seconds), sqlc.arg(expires_at), sqlc.arg(failure_reason), sqlc.arg(created_at), sqlc.arg(updated_at)
);

-- name: GetSandbox :one
SELECT
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
FROM sandboxes
WHERE id = sqlc.arg(id) AND namespace = sqlc.arg(namespace);

-- name: GetSandboxByID :one
SELECT
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
FROM sandboxes
WHERE id = sqlc.arg(id);

-- name: ListSandboxesByNamespace :many
SELECT
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
FROM sandboxes
WHERE namespace = sqlc.arg(namespace)
	AND (created_at, id) > (sqlc.arg(after_time), sqlc.arg(after_id))
	AND (sqlc.arg(states) = '' OR instr(sqlc.arg(states), ',' || state || ',') > 0)
ORDER BY created_at ASC, id ASC
LIMIT sqlc.arg(max_rows);

-- name: ListExpiredSandboxes :many
SELECT
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
FROM sandboxes
WHERE state IN ('running', 'paused', 'failed')
	AND expires_at <= sqlc.arg(now)
ORDER BY expires_at ASC, id ASC
LIMIT sqlc.arg(max_rows);

-- name: ListPendingSandboxes :many
SELECT
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
FROM sandboxes
WHERE pending_op <> ''
ORDER BY updated_at ASC, id ASC;

-- name: ListRunningSandboxes :many
SELECT
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
FROM sandboxes
WHERE state = 'running'
ORDER BY created_at ASC, id ASC;

-- name: ListPausedSandboxes :many
SELECT
	id, namespace, state, pending_op, pending_meta_json, revision,
	source_kind, source_id, base_image_digest,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	labels_json, guest_json, on_expire, auto_renew, wake_on_access,
	allowed_hosts_json, sealed_blob, sleep_snapshot_id,
	ttl_seconds, expires_at, failure_reason, created_at, updated_at
FROM sandboxes
WHERE state = 'paused'
ORDER BY created_at ASC, id ASC;

-- name: SetSandboxPending :execrows
UPDATE sandboxes
SET
	pending_op = sqlc.arg(pending_op),
	pending_meta_json = sqlc.arg(pending_meta_json),
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND namespace = sqlc.arg(namespace)
	AND pending_op = ''
	AND state <> 'destroyed'
	AND (sqlc.arg(expected_revision) = 0 OR revision = sqlc.arg(expected_revision));

-- name: ClearSandboxPending :execrows
UPDATE sandboxes
SET
	pending_op = '',
	pending_meta_json = '{}',
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id);

-- name: RenewSandbox :execrows
UPDATE sandboxes
SET
	ttl_seconds = CASE WHEN sqlc.arg(ttl_seconds) > 0 THEN sqlc.arg(ttl_seconds) ELSE ttl_seconds END,
	expires_at = sqlc.arg(expires_at),
	revision = revision + 1,
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND namespace = sqlc.arg(namespace)
	AND state IN ('running', 'paused')
	AND pending_op = ''
	AND (sqlc.arg(expected_revision) = 0 OR revision = sqlc.arg(expected_revision));

-- name: SetSandboxEgress :execrows
UPDATE sandboxes
SET
	allowed_hosts_json = sqlc.arg(allowed_hosts_json),
	sealed_blob = sqlc.narg(sealed_blob),
	pending_op = '',
	pending_meta_json = '{}',
	revision = revision + 1,
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND namespace = sqlc.arg(namespace)
	AND state IN ('running', 'paused')
	AND pending_op IN ('', 'set_egress')
	AND (sqlc.arg(expected_revision) = 0 OR revision = sqlc.arg(expected_revision));

-- name: CommitSandboxTransition :execrows
UPDATE sandboxes
SET
	state = sqlc.arg(next_state),
	pending_op = '',
	pending_meta_json = '{}',
	sleep_snapshot_id = sqlc.narg(sleep_snapshot_id),
	failure_reason = sqlc.arg(failure_reason),
	revision = CASE WHEN state = 'creating' AND sqlc.arg(next_state) = 'running' THEN revision ELSE revision + 1 END,
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND namespace = sqlc.arg(namespace)
	AND (sqlc.arg(expected_revision) = 0 OR revision = sqlc.arg(expected_revision));

-- Instance queries (hidden internal carrier; strictly one-way Standby -> Sandbox -> releasing -> released).

-- name: CreateInstance :exec
INSERT INTO instances (
	id, state, sandbox_id, image_digest, source_snapshot_id,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	backing_bytes, cgroup_path, boot_id, receipt_json, created_at, updated_at
) VALUES (
	sqlc.arg(id), sqlc.arg(state), sqlc.narg(sandbox_id), sqlc.arg(image_digest), sqlc.narg(source_snapshot_id),
	sqlc.arg(shape_vcpus), sqlc.arg(shape_memory_mib), sqlc.arg(shape_disk_mib),
	sqlc.arg(backing_bytes), sqlc.arg(cgroup_path), sqlc.arg(boot_id), sqlc.arg(receipt_json), sqlc.arg(created_at), sqlc.arg(updated_at)
);

-- name: GetInstance :one
SELECT
	id, state, sandbox_id, image_digest, source_snapshot_id,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	backing_bytes, cgroup_path, boot_id, receipt_json, created_at, updated_at
FROM instances
WHERE id = sqlc.arg(id);

-- name: GetLiveInstanceForSandbox :one
SELECT
	id, state, sandbox_id, image_digest, source_snapshot_id,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	backing_bytes, cgroup_path, boot_id, receipt_json, created_at, updated_at
FROM instances
WHERE sandbox_id = sqlc.arg(sandbox_id) AND state IN ('starting', 'active');

-- name: ListUnreleasedInstances :many
SELECT
	id, state, sandbox_id, image_digest, source_snapshot_id,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	backing_bytes, cgroup_path, boot_id, receipt_json, created_at, updated_at
FROM instances
WHERE state <> 'released'
ORDER BY created_at ASC, id ASC;

-- name: ListReleasingInstances :many
SELECT
	id, state, sandbox_id, image_digest, source_snapshot_id,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	backing_bytes, cgroup_path, boot_id, receipt_json, created_at, updated_at
FROM instances
WHERE state = 'releasing'
ORDER BY updated_at ASC, id ASC
LIMIT sqlc.arg(max_rows);

-- name: ListStandbyInstancesForSource :many
SELECT
	id, state, sandbox_id, image_digest, source_snapshot_id,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	backing_bytes, cgroup_path, boot_id, receipt_json, created_at, updated_at
FROM instances
WHERE sandbox_id IS NULL
	AND state = 'standby'
	AND image_digest = sqlc.arg(image_digest)
	AND shape_vcpus = sqlc.arg(shape_vcpus)
	AND shape_memory_mib = sqlc.arg(shape_memory_mib)
	AND shape_disk_mib = sqlc.arg(shape_disk_mib)
ORDER BY created_at ASC, id ASC
LIMIT sqlc.arg(max_rows);

-- name: ListEvictableStandbyInstances :many
SELECT
	id, state, sandbox_id, image_digest, source_snapshot_id,
	shape_vcpus, shape_memory_mib, shape_disk_mib,
	backing_bytes, cgroup_path, boot_id, receipt_json, created_at, updated_at
FROM instances
WHERE sandbox_id IS NULL AND state IN ('starting', 'standby')
ORDER BY created_at ASC, id ASC
LIMIT sqlc.arg(max_rows);

-- name: MarkInstanceStandby :execrows
UPDATE instances
SET
	state = 'standby',
	receipt_json = sqlc.arg(receipt_json),
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND sandbox_id IS NULL
	AND state = 'starting';

-- name: ClaimStandbyInstanceByID :execrows
UPDATE instances
SET
	sandbox_id = sqlc.arg(sandbox_id),
	state = 'starting',
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND sandbox_id IS NULL
	AND state = 'standby';

-- name: MarkInstanceActive :execrows
UPDATE instances
SET
	state = 'active',
	receipt_json = sqlc.arg(receipt_json),
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id)
	AND sandbox_id IS NOT NULL
	AND state = 'starting';

-- name: MarkInstanceReleasing :execrows
UPDATE instances
SET
	state = 'releasing',
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id) AND state <> 'released';

-- name: MarkInstanceReleased :execrows
UPDATE instances
SET
	state = 'released',
	updated_at = sqlc.arg(updated_at)
WHERE id = sqlc.arg(id) AND state = 'releasing';

-- name: MarkStandbyReleasingForImage :execrows
UPDATE instances
SET
	state = 'releasing',
	updated_at = sqlc.arg(updated_at)
WHERE image_digest = sqlc.arg(image_digest)
	AND sandbox_id IS NULL
	AND state IN ('starting', 'standby');

-- name: MarkAllStandbyReleasing :execrows
UPDATE instances
SET
	state = 'releasing',
	updated_at = sqlc.arg(updated_at)
WHERE sandbox_id IS NULL AND state IN ('starting', 'standby');

-- name: DeleteReleasedInstancesBefore :execrows
DELETE FROM instances
WHERE state = 'released' AND updated_at < sqlc.arg(cutoff);

-- Hard capacity ledger aggregation queries.

-- name: AggregateInstanceCapacity :one
SELECT
	CAST(COALESCE(SUM(CASE WHEN NOT (sandbox_id IS NULL AND state IN ('starting', 'standby')) THEN shape_vcpus ELSE 0 END), 0) AS INTEGER) AS committed_vcpus,
	CAST(COALESCE(SUM(CASE WHEN NOT (sandbox_id IS NULL AND state IN ('starting', 'standby')) THEN shape_memory_mib ELSE 0 END), 0) AS INTEGER) AS committed_memory_mib,
	CAST(COALESCE(SUM(CASE WHEN NOT (sandbox_id IS NULL AND state IN ('starting', 'standby')) THEN shape_disk_mib ELSE 0 END), 0) AS INTEGER) AS committed_disk_mib,
	CAST(COALESCE(SUM(backing_bytes), 0) AS INTEGER) AS backing_bytes,
	CAST(COALESCE(SUM(CASE WHEN sandbox_id IS NULL AND state IN ('starting', 'standby') THEN shape_vcpus ELSE 0 END), 0) AS INTEGER) AS standby_vcpus,
	CAST(COALESCE(SUM(CASE WHEN sandbox_id IS NULL AND state IN ('starting', 'standby') THEN shape_memory_mib ELSE 0 END), 0) AS INTEGER) AS standby_memory_mib,
	CAST(COALESCE(SUM(CASE WHEN sandbox_id IS NULL AND state IN ('starting', 'standby') THEN shape_disk_mib ELSE 0 END), 0) AS INTEGER) AS standby_disk_mib
FROM instances
WHERE state <> 'released';

-- name: AggregateStaticDiskBytes :one
SELECT
	CAST(COALESCE((SELECT SUM(size_bytes) FROM images), 0) AS INTEGER) AS image_disk_bytes,
	CAST(COALESCE((SELECT SUM(size_bytes) FROM snapshots), 0) AS INTEGER) AS snapshot_disk_bytes;

-- Idempotency queries (partitioned by (namespace, idempotency_key)).

-- name: GetIdempotency :one
SELECT
	namespace, idempotency_key, op, request_hash, target_id,
	phase, response_json, error_code, created_at, updated_at
FROM idempotency_keys
WHERE namespace = sqlc.arg(namespace) AND idempotency_key = sqlc.arg(idempotency_key);

-- name: InsertIdempotency :exec
INSERT INTO idempotency_keys (
	namespace, idempotency_key, op, request_hash, target_id,
	phase, response_json, error_code, created_at, updated_at
) VALUES (
	sqlc.arg(namespace), sqlc.arg(idempotency_key), sqlc.arg(op), sqlc.arg(request_hash), sqlc.arg(target_id),
	sqlc.arg(phase), sqlc.arg(response_json), sqlc.arg(error_code), sqlc.arg(created_at), sqlc.arg(updated_at)
);

-- name: MarkIdempotencyCrossedEffect :execrows
UPDATE idempotency_keys
SET
	phase = 'crossed_effect',
	updated_at = sqlc.arg(updated_at)
WHERE namespace = sqlc.arg(namespace)
	AND idempotency_key = sqlc.arg(idempotency_key)
	AND phase = 'pre_effect';

-- name: CompleteIdempotency :execrows
UPDATE idempotency_keys
SET
	phase = 'completed',
	response_json = sqlc.arg(response_json),
	error_code = sqlc.arg(error_code),
	updated_at = sqlc.arg(updated_at)
WHERE namespace = sqlc.arg(namespace)
	AND idempotency_key = sqlc.arg(idempotency_key)
	AND phase IN ('pre_effect', 'crossed_effect');

-- name: DeletePreEffectIdempotency :execrows
DELETE FROM idempotency_keys
WHERE namespace = sqlc.arg(namespace)
	AND idempotency_key = sqlc.arg(idempotency_key)
	AND phase = 'pre_effect';

-- name: SealCrossedEffectIdempotency :execrows
UPDATE idempotency_keys
SET
	phase = 'outcome_unknown',
	error_code = 'OutcomeUnknown',
	updated_at = sqlc.arg(updated_at)
WHERE phase = 'crossed_effect';

-- name: DeleteAllPreEffectIdempotency :exec
DELETE FROM idempotency_keys WHERE phase = 'pre_effect';

-- name: DiscardCapturingSnapshots :exec
UPDATE snapshots SET state = 'deleting', updated_at = sqlc.arg(updated_at)
WHERE state = 'capturing';

-- name: SetInstanceBackingBytes :execrows
UPDATE instances SET backing_bytes = sqlc.arg(backing_bytes)
WHERE id = sqlc.arg(id) AND state = 'starting' AND backing_bytes > 0;
