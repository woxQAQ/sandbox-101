-- Sandboxes

-- name: InsertSandbox :execrows
INSERT INTO sandboxes(
  id, tenant_id, state, vm_id, suspended_snapshot_id, image_digest,
  vcpus, memory_mib, disk_mib, provision_source, creation_epoch,
  token_digest, settings, config_revision, fenced, quarantine_reason, last_error, created_at
) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: GetSandbox :one
SELECT * FROM sandboxes WHERE id=?;

-- name: ListSandboxes :many
SELECT * FROM sandboxes ORDER BY created_at ASC, id ASC;

-- name: ListTenantSandboxes :many
SELECT * FROM sandboxes WHERE tenant_id=? ORDER BY created_at ASC, id ASC;

-- name: ListSandboxesByState :many
SELECT * FROM sandboxes WHERE state=? ORDER BY created_at ASC, id ASC;

-- name: SandboxForTokenDigest :one
SELECT id, tenant_id, state FROM sandboxes WHERE token_digest=?;

-- name: ListSandboxTokenDigests :many
SELECT id, token_digest FROM sandboxes WHERE token_digest<>'' ORDER BY id;

-- name: UpdateSandboxRunning :execrows
UPDATE sandboxes
SET state='running', vm_id=?, suspended_snapshot_id=NULL, settings=?, config_revision=config_revision+1, fenced=0, last_error=''
WHERE id=?;

-- name: UpdateSandboxPaused :execrows
UPDATE sandboxes
SET state='paused', vm_id='', suspended_snapshot_id=?, settings=?, config_revision=config_revision+1, fenced=0, last_error=''
WHERE id=? AND tenant_id=? AND state='running' AND vm_id=? AND fenced=0;

-- name: UpdateSandboxSettings :execrows
UPDATE sandboxes
SET settings=?, config_revision=config_revision+1, fenced=?
WHERE id=? AND config_revision=?;

-- name: SetSandboxFence :execrows
UPDATE sandboxes SET fenced=?, settings=? WHERE id=?;

-- name: MarkSandboxTerminated :execrows
UPDATE sandboxes
SET state='terminated', vm_id='', suspended_snapshot_id=NULL, fenced=0, last_error=?
WHERE id=?;

-- name: MarkSandboxFailed :execrows
UPDATE sandboxes
SET state='failed', last_error=?
WHERE id=? AND state='running';

-- name: MarkSandboxQuarantined :execrows
UPDATE sandboxes
SET state='quarantined', quarantine_reason=?, last_error=?
WHERE id=?;

-- VMs

-- name: ListUsedSlots :many
SELECT slot FROM vms ORDER BY slot ASC;

-- name: InsertVM :execrows
INSERT INTO vms(
  id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: GetVM :one
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE id=?;

-- name: ListVMs :many
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms ORDER BY created_at ASC, id ASC;

-- name: ListVMsByState :many
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE state=? ORDER BY created_at ASC, id ASC;

-- name: ListCollectibleDeletingVMs :many
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms
WHERE state='deleting'
  AND quarantine_reason=''
  AND NOT EXISTS (
    SELECT 1 FROM sandboxes s
    WHERE s.vm_id = vms.id AND s.state = 'quarantined'
  )
ORDER BY created_at ASC, id ASC;

-- name: ListVMsBySandbox :many
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE sandbox_id=? AND state IN ('creating','running')
ORDER BY created_at DESC, id DESC;

-- name: ListQuarantinedVMs :many
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms
WHERE state='quarantined' OR (state='deleting' AND quarantine_reason<>'')
ORDER BY created_at ASC, id ASC;

-- name: ListQuarantinedVMsBySandbox :many
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms
WHERE sandbox_id=? AND (state='quarantined' OR (state='deleting' AND quarantine_reason<>''))
ORDER BY created_at ASC, id ASC;

-- name: ListWarmVMsForTarget :many
SELECT v.id, v.slot, v.tenant_id, v.sandbox_id, v.purpose, v.state,
  v.instance, v.directory, v.image_digest, v.vcpus, v.memory_mib, v.disk_mib,
  v.host_bytes, v.host_memory_mib, v.backing_snapshot_id, v.memory_path,
  v.network_mode, v.network_policy, v.quarantine_reason, v.created_at
FROM vms v
JOIN snapshots s ON s.id = v.backing_snapshot_id
WHERE v.purpose='warm' AND v.vcpus=? AND v.memory_mib=? AND v.disk_mib=? AND v.backing_snapshot_id=?
  AND v.state IN ('creating','running')
  AND s.state='ready' AND v.image_digest=s.image_digest AND v.sandbox_id=''
ORDER BY v.created_at ASC, v.id ASC;

-- name: ListAllWarmVMs :many
SELECT id, slot, tenant_id, sandbox_id, purpose, state,
  instance, directory, image_digest, vcpus, memory_mib, disk_mib,
  host_bytes, host_memory_mib, backing_snapshot_id, memory_path,
  network_mode, network_policy, quarantine_reason, created_at
FROM vms WHERE purpose='warm' AND state IN ('creating','running')
ORDER BY created_at ASC, id ASC;

-- name: ClaimWarmVM :execrows
UPDATE vms
SET purpose='sandbox', tenant_id=?, sandbox_id=?
WHERE id=? AND purpose='warm' AND state='running' AND sandbox_id='';

-- name: UpdateVMRunning :execrows
UPDATE vms
SET state='running', memory_path=?, network_mode=?, network_policy=?
WHERE id=?;

-- name: UpdateVMNetwork :execrows
UPDATE vms SET network_mode=?, network_policy=? WHERE id=?;

-- name: MarkVMState :execrows
UPDATE vms SET state=?, quarantine_reason=? WHERE id=?;

-- name: MarkVMDeleting :execrows
UPDATE vms SET state='deleting' WHERE id=? AND state<>'deleting';

-- name: MarkWarmVMDeleting :execrows
UPDATE vms SET state='deleting' WHERE id=? AND purpose='warm' AND sandbox_id='' AND state<>'deleting';

-- name: DeleteVM :execrows
DELETE FROM vms WHERE id=? AND state='deleting';

-- name: CountQuarantinedObjects :one
SELECT
  CAST((SELECT COUNT(*) FROM sandboxes WHERE state='quarantined') AS INTEGER) AS sandboxes,
  CAST((SELECT COUNT(*) FROM vms WHERE state='quarantined' OR (state='deleting' AND quarantine_reason<>'')) AS INTEGER) AS vms;

-- Snapshots

-- name: InsertSnapshot :execrows
INSERT INTO snapshots(
  id, tenant_id, state, raw_dir, manifest_sha256, storage_mib, host_bytes, created_at,
  image_digest, vcpus, memory_mib, disk_mib
) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: GetSnapshot :one
SELECT * FROM snapshots WHERE id=?;

-- name: ListAllSnapshots :many
SELECT * FROM snapshots ORDER BY created_at ASC, id ASC;

-- name: MarkSnapshotReady :one
UPDATE snapshots
SET state='ready', raw_dir='', manifest_sha256=?, host_bytes=?
WHERE id=? AND state='capturing'
RETURNING *;

-- name: AbortCapture :execrows
UPDATE snapshots SET state='deleting' WHERE id=? AND state='capturing';

-- name: DeleteSnapshot :execrows
DELETE FROM snapshots WHERE id=? AND state='deleting';

-- Templates

-- name: InsertTemplate :execrows
INSERT INTO templates(id, tenant_id, snapshot_id, created_at, expires_at) VALUES(?, ?, ?, ?, ?);

-- name: GetTemplate :one
SELECT sqlc.embed(t), sqlc.embed(s) FROM templates t
JOIN snapshots s ON s.id=t.snapshot_id AND s.tenant_id=t.tenant_id
WHERE t.id=? AND s.state='ready';

-- name: ListTemplates :many
SELECT sqlc.embed(t), sqlc.embed(s) FROM templates t
JOIN snapshots s ON s.id=t.snapshot_id AND s.tenant_id=t.tenant_id
WHERE s.state='ready' ORDER BY t.created_at, t.id;

-- name: ListTenantTemplates :many
SELECT sqlc.embed(t), sqlc.embed(s) FROM templates t
JOIN snapshots s ON s.id=t.snapshot_id AND s.tenant_id=t.tenant_id
WHERE t.tenant_id=? AND s.state='ready' ORDER BY t.created_at, t.id;

-- name: DeleteTemplate :execrows
DELETE FROM templates WHERE id=? AND tenant_id=?;

-- Checkpoints

-- name: InsertCheckpoint :execrows
INSERT INTO checkpoints(id, tenant_id, source_sandbox_id, snapshot_id, created_at, expires_at)
VALUES(?, ?, ?, ?, ?, ?);

-- name: GetCheckpoint :one
SELECT sqlc.embed(c), sqlc.embed(s) FROM checkpoints c
JOIN snapshots s ON s.id=c.snapshot_id AND s.tenant_id=c.tenant_id
WHERE c.id=? AND s.state='ready';

-- name: ListCheckpoints :many
SELECT sqlc.embed(c), sqlc.embed(s) FROM checkpoints c
JOIN snapshots s ON s.id=c.snapshot_id AND s.tenant_id=c.tenant_id
WHERE s.state='ready' ORDER BY c.created_at, c.id;

-- name: ListTenantCheckpoints :many
SELECT sqlc.embed(c), sqlc.embed(s) FROM checkpoints c
JOIN snapshots s ON s.id=c.snapshot_id AND s.tenant_id=c.tenant_id
WHERE c.tenant_id=? AND s.state='ready' ORDER BY c.created_at, c.id;

-- name: DeleteCheckpoint :execrows
DELETE FROM checkpoints WHERE id=? AND tenant_id=?;

-- Boot caches

-- name: InsertBootCache :execrows
INSERT INTO boot_caches(pool_key, snapshot_id) VALUES(?, ?);

-- name: GetBootCacheSnapshot :one
SELECT s.* FROM snapshots s JOIN boot_caches b ON b.snapshot_id=s.id WHERE b.pool_key=?;

-- name: ListBootCaches :many
SELECT * FROM boot_caches ORDER BY pool_key;

-- name: DeleteBootCache :execrows
DELETE FROM boot_caches WHERE pool_key=? AND snapshot_id=?;

-- Snapshot lifetime

-- name: ListExpiringResources :many
SELECT * FROM expiring_resources;

-- name: ListExpiringResourcesForSnapshot :many
SELECT * FROM expiring_resources WHERE snapshot_id=?;

-- name: RetireUnusedSnapshot :execrows
UPDATE snapshots SET state='deleting' WHERE id=? AND state='ready'
AND NOT EXISTS (SELECT 1 FROM snapshot_references WHERE snapshot_id=snapshots.id);

-- name: RetireInterruptedSnapshots :exec
UPDATE snapshots SET state='deleting' WHERE state='capturing'
OR (state='ready' AND NOT EXISTS (SELECT 1 FROM snapshot_references WHERE snapshot_id=snapshots.id));

-- name: ListSnapshotReferenceCounts :many
SELECT id, tenant_id, CAST((SELECT COUNT(*) FROM snapshot_references WHERE snapshot_id=snapshots.id) AS INTEGER) AS refs
FROM snapshots WHERE state IN ('ready','deleting') ORDER BY created_at, id;

-- name: GetSnapshotCleanup :one
SELECT raw_dir, CAST(state='deleting' AND NOT EXISTS (
  SELECT 1 FROM snapshot_references WHERE snapshot_id=snapshots.id
) AS INTEGER) AS eligible FROM snapshots WHERE id=?;

-- name: HasReadySnapshot :one
SELECT CAST(EXISTS(SELECT 1 FROM snapshots WHERE id=? AND tenant_id=? AND state='ready') AS INTEGER);

-- name: ListReadySnapshotsForVerification :many
SELECT sqlc.embed(s), CAST(EXISTS (SELECT 1 FROM snapshot_references WHERE snapshot_id=s.id) AS INTEGER) AS referenced
FROM snapshots s WHERE s.state='ready' ORDER BY s.created_at, s.id;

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

-- Host Capacity

-- name: HostUsage :one
SELECT
  CAST(COALESCE(SUM(bytes),0) AS INTEGER) AS bytes,
  CAST(COALESCE(SUM(memory_mib),0) AS INTEGER) AS memory_mib,
  CAST(COALESCE(SUM(vcpus),0) AS INTEGER) AS vcpus
FROM (
  SELECT host_bytes AS bytes, host_memory_mib AS memory_mib, vcpus
  FROM vms
  UNION ALL
  SELECT host_bytes, 0, 0 FROM snapshots
  UNION ALL
  SELECT host_bytes, 0, 0 FROM images
  UNION ALL
  SELECT host_bytes, 0, 0 FROM image_caches
);
