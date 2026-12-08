-- Sandboxes

-- name: InsertSandbox :execrows
INSERT INTO sandboxes(
  id, tenant_id, state, vm_id, snapshot_id, image_digest,
  vcpus, memory_mib, disk_mib, provision_source, creation_epoch,
  token_digest, settings, config_revision, fenced, quarantine_reason, last_error, created_at
) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: GetSandbox :one
SELECT id, tenant_id, state, vm_id, snapshot_id, image_digest,
  vcpus, memory_mib, disk_mib, provision_source, creation_epoch,
  token_digest, settings, config_revision, fenced, quarantine_reason, last_error, created_at
FROM sandboxes WHERE id=?;

-- name: ListSandboxes :many
SELECT id, tenant_id, state, vm_id, snapshot_id, image_digest,
  vcpus, memory_mib, disk_mib, provision_source, creation_epoch,
  token_digest, settings, config_revision, fenced, quarantine_reason, last_error, created_at
FROM sandboxes ORDER BY created_at ASC, id ASC;

-- name: ListTenantSandboxes :many
SELECT id, tenant_id, state, vm_id, snapshot_id, image_digest,
  vcpus, memory_mib, disk_mib, provision_source, creation_epoch,
  token_digest, settings, config_revision, fenced, quarantine_reason, last_error, created_at
FROM sandboxes WHERE tenant_id=? ORDER BY created_at ASC, id ASC;

-- name: ListSandboxesByState :many
SELECT id, tenant_id, state, vm_id, snapshot_id, image_digest,
  vcpus, memory_mib, disk_mib, provision_source, creation_epoch,
  token_digest, settings, config_revision, fenced, quarantine_reason, last_error, created_at
FROM sandboxes WHERE state=? ORDER BY created_at ASC, id ASC;

-- name: SandboxForTokenDigest :one
SELECT id, tenant_id, state FROM sandboxes WHERE token_digest=?;

-- name: ListSandboxTokenDigests :many
SELECT id, token_digest FROM sandboxes WHERE token_digest<>'' ORDER BY id;

-- name: UpdateSandboxRunning :execrows
UPDATE sandboxes
SET state='running', vm_id=?, snapshot_id='', settings=?, config_revision=config_revision+1, fenced=0, last_error=''
WHERE id=?;

-- name: UpdateSandboxPaused :execrows
UPDATE sandboxes
SET state='paused', vm_id='', snapshot_id=?, settings=?, config_revision=config_revision+1, fenced=0, last_error=''
WHERE id=?;

-- name: UpdateSandboxSettings :execrows
UPDATE sandboxes
SET settings=?, config_revision=config_revision+1, fenced=?
WHERE id=? AND config_revision=?;

-- name: SetSandboxFence :execrows
UPDATE sandboxes SET fenced=? WHERE id=?;

-- name: MarkSandboxTerminated :execrows
UPDATE sandboxes
SET state='terminated', vm_id='', snapshot_id='', fenced=0, last_error=?
WHERE id=?;

-- name: MarkSandboxFailed :execrows
UPDATE sandboxes
SET state='failed', last_error=?
WHERE id=? AND state='running';

-- name: MarkSandboxQuarantined :execrows
UPDATE sandboxes
SET state='quarantined', quarantine_reason=?, last_error=?
WHERE id=?;

-- name: ListActiveSandboxSettings :many
SELECT id, tenant_id, settings FROM sandboxes WHERE state NOT IN ('terminated');

-- VMs

-- name: ListUsedSlots :many
SELECT slot FROM vms ORDER BY slot ASC;

-- name: InsertVM :execrows
INSERT INTO vms(
  id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: GetVM :one
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE id=?;

-- name: ListVMs :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms ORDER BY created_at ASC, id ASC;

-- name: ListVMsByState :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE state=? ORDER BY created_at ASC, id ASC;

-- name: ListCollectibleDeletingVMs :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms
WHERE state='deleting'
  AND quarantine_reason=''
  AND NOT EXISTS (
    SELECT 1 FROM sandboxes s
    WHERE s.vm_id = vms.id AND s.state = 'quarantined'
  )
ORDER BY created_at ASC, id ASC;

-- name: ListVMsBySandbox :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE sandbox_id=? AND state IN ('creating','running')
ORDER BY created_at DESC, id DESC;

-- name: ListQuarantinedVMs :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms
WHERE state='quarantined' OR (state='deleting' AND quarantine_reason<>'')
ORDER BY created_at ASC, id ASC;

-- name: ListQuarantinedVMsBySandbox :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms
WHERE sandbox_id=? AND (state='quarantined' OR (state='deleting' AND quarantine_reason<>''))
ORDER BY created_at ASC, id ASC;

-- name: ListWarmVMsForTarget :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms
WHERE purpose='warm' AND tenant_id=? AND pool_snapshot_id=? AND state IN ('creating','running')
ORDER BY created_at ASC, id ASC;

-- name: ListAllWarmVMs :many
SELECT id, slot, tenant_id, sandbox_id, pool_snapshot_id, purpose, state,
  generation, instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, host_vcpus, backing_snapshot_id, memory_path,
  memory_digest, network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE purpose='warm' AND state IN ('creating','running')
ORDER BY created_at ASC, id ASC;

-- name: ClaimWarmVM :execrows
UPDATE vms
SET purpose='sandbox', sandbox_id=?, pool_snapshot_id=''
WHERE id=? AND purpose='warm' AND state='running' AND sandbox_id='';

-- name: UpdateVMRunning :execrows
UPDATE vms
SET state='running', memory_path=?, memory_digest=?, network_mode=?, network_policy=?
WHERE id=?;

-- name: UpdateVMNetwork :execrows
UPDATE vms SET network_mode=?, network_policy=? WHERE id=?;

-- name: MarkVMState :execrows
UPDATE vms SET state=?, quarantine_reason=? WHERE id=?;

-- name: MarkVMDeleting :execrows
UPDATE vms SET state='deleting' WHERE id=? AND state<>'deleting';

-- name: DeleteVM :execrows
DELETE FROM vms WHERE id=? AND state='deleting';

-- name: DeleteQuarantinedVM :execrows
DELETE FROM vms
WHERE id=? AND (state='quarantined' OR (state='deleting' AND quarantine_reason<>''));

-- name: CountQuarantinedObjects :one
SELECT
  CAST((SELECT COUNT(*) FROM sandboxes WHERE state='quarantined') AS INTEGER) AS sandboxes,
  CAST((SELECT COUNT(*) FROM vms WHERE state='quarantined' OR (state='deleting' AND quarantine_reason<>'')) AS INTEGER) AS vms;

-- name: CountVMsBackingSnapshot :one
SELECT COUNT(*) FROM vms WHERE backing_snapshot_id=?;

-- Snapshots

-- name: InsertSnapshot :execrows
INSERT INTO snapshots(
  id, tenant_id, source_sandbox_id, state, published, directory, raw_dir,
  manifest, storage_mib, host_bytes, expires_at, created_at
) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: GetSnapshot :one
SELECT id, tenant_id, source_sandbox_id, state, published, directory, raw_dir,
  manifest, storage_mib, host_bytes, expires_at, created_at
FROM snapshots WHERE id=?;

-- name: ListPublishedSnapshots :many
SELECT id, tenant_id, source_sandbox_id, state, published, directory, raw_dir,
  manifest, storage_mib, host_bytes, expires_at, created_at
FROM snapshots WHERE state='ready' AND published=1 ORDER BY created_at ASC, id ASC;

-- name: ListTenantPublishedSnapshots :many
SELECT id, tenant_id, source_sandbox_id, state, published, directory, raw_dir,
  manifest, storage_mib, host_bytes, expires_at, created_at
FROM snapshots WHERE tenant_id=? AND state='ready' AND published=1 ORDER BY created_at ASC, id ASC;

-- name: ListAllSnapshots :many
SELECT id, tenant_id, source_sandbox_id, state, published, directory, raw_dir,
  manifest, storage_mib, host_bytes, expires_at, created_at
FROM snapshots ORDER BY created_at ASC, id ASC;

-- name: MarkSnapshotReady :execrows
UPDATE snapshots
SET state='ready', published=?, raw_dir='', manifest=?, host_bytes=?
WHERE id=? AND state='capturing';

-- name: SetSnapshotPublished :execrows
UPDATE snapshots SET published=?, expires_at=? WHERE id=? AND state='ready';

-- name: MarkSnapshotDeleting :execrows
UPDATE snapshots SET state='deleting', published=0, expires_at='' WHERE id=? AND state<>'deleting';

-- name: DeleteSnapshot :execrows
DELETE FROM snapshots WHERE id=? AND (state='deleting' OR published=0);

-- name: CountSandboxesUsingSnapshot :one
SELECT COUNT(*) FROM sandboxes WHERE snapshot_id=? AND state<>'terminated';

-- Idempotency Keys

-- name: GetIdempotencyKey :one
SELECT scope_id, idem_key, action, request_hash, status, response, created_at
FROM idempotency_keys WHERE scope_id=? AND idem_key=?;

-- name: InsertIdempotencyKey :execrows
INSERT INTO idempotency_keys(scope_id, idem_key, action, request_hash, status, created_at)
VALUES(?, ?, ?, ?, 'in_flight', ?);

-- name: CompleteIdempotencyKey :execrows
UPDATE idempotency_keys SET status='completed', response=?
WHERE scope_id=? AND idem_key=? AND status='in_flight';

-- name: MarkIdempotencyKeyOutcomeUnknown :execrows
UPDATE idempotency_keys SET status='outcome_unknown', response=NULL
WHERE scope_id=? AND idem_key=? AND status='in_flight';

-- name: DeleteIdempotencyKey :execrows
DELETE FROM idempotency_keys WHERE scope_id=? AND idem_key=? AND status='in_flight';

-- name: PurgeOldIdempotencyKeys :execrows
DELETE FROM idempotency_keys WHERE status IN ('completed','outcome_unknown') AND created_at<?;

-- name: MarkInFlightIdempotencyKeysOutcomeUnknown :execrows
UPDATE idempotency_keys SET status='outcome_unknown', response=NULL
WHERE status='in_flight';

-- name: MarkOverdueInFlightIdempotencyKeysOutcomeUnknown :execrows
UPDATE idempotency_keys SET status='outcome_unknown', response=NULL
WHERE status='in_flight' AND created_at<?;

-- Host Capacity

-- name: HostUsage :one
SELECT
  CAST(COALESCE(SUM(bytes),0) AS INTEGER) AS bytes,
  CAST(COALESCE(SUM(memory_mib),0) AS INTEGER) AS memory_mib,
  CAST(COALESCE(SUM(vcpus),0) AS INTEGER) AS vcpus
FROM (
  SELECT host_bytes AS bytes, host_memory_mib AS memory_mib, host_vcpus AS vcpus
  FROM vms
  UNION ALL
  SELECT host_bytes, 0, 0 FROM snapshots
  UNION ALL
  SELECT host_bytes, 0, 0 FROM images
  UNION ALL
  SELECT host_bytes, 0, 0 FROM image_caches
);
