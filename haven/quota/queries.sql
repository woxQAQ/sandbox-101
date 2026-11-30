-- name: CountStorageCost :one
SELECT COUNT(*) FROM quota_resources WHERE deleted_at IS NULL AND tenant_id=? AND kind=? AND resource_key=? AND storage_mib=? AND source_operation_id=?;

-- Node host budget. Every bound below belongs to a durable business row; the
-- retired capacity ledger is not replaced by another registry.

-- name: HostUsage :one
-- Admission reads one consistent snapshot of every row that still owes host
-- space. A row stops contributing when its own lifetime ends: a live VM covers
-- its runtime once across generations, a step keeps its unlanded peak while it
-- is unfinished, while a generation it created is retained, or while a failed
-- attempt still owns a live candidate, and publications, image rows and landed
-- caches carry their own bytes.
SELECT
  CAST(COALESCE(SUM(bytes),0) AS INTEGER) AS bytes,
  CAST(COALESCE(SUM(memory_mib),0) AS INTEGER) AS memory_mib,
  CAST(COALESCE(SUM(vcpus),0) AS INTEGER) AS vcpus
FROM (
  SELECT host_bytes AS bytes,host_memory_mib AS memory_mib,host_vcpus AS vcpus
  FROM vms WHERE deleted_at IS NULL
  UNION ALL
  SELECT s.host_bytes,s.host_memory_mib,s.host_vcpus
  FROM operation_steps s
  WHERE (s.host_bytes>0 OR s.host_memory_mib>0 OR s.host_vcpus>0)
    AND (s.status IN ('pending','running')
      OR EXISTS (SELECT 1 FROM vm_generations g
        WHERE g.deleted_at IS NULL AND g.operation_id=s.operation_id AND g.step_key=s.step_key)
      OR (s.status='failed' AND EXISTS (SELECT 1 FROM vms v
        WHERE v.deleted_at IS NULL AND v.id=s.candidate_resource_id)))
  UNION ALL
  SELECT host_bytes,0,0 FROM snapshots WHERE deleted_at IS NULL
  UNION ALL
  SELECT host_bytes,0,0 FROM images
  UNION ALL
  SELECT host_bytes,0,0 FROM image_caches WHERE deleted_at IS NULL
);

-- name: SetStepHostCharge :execrows
-- The owning step freezes its own unlanded peak. Only an uncharged step is
-- accepted, so a resumed admission cannot replace a bound already recorded.
UPDATE operation_steps SET host_bytes=sqlc.arg(host_bytes),host_memory_mib=sqlc.arg(host_memory_mib),host_vcpus=sqlc.arg(host_vcpus)
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND host_bytes=0 AND host_memory_mib=0 AND host_vcpus=0;

-- name: ClearStepHostCharge :execrows
-- Responsibility handed over to the successor rows in the same transaction
-- retires the exact frozen peak; a changed amount refuses the handoff.
UPDATE operation_steps SET host_bytes=0,host_memory_mib=0,host_vcpus=0
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key)
  AND host_bytes=sqlc.arg(host_bytes) AND host_memory_mib=sqlc.arg(host_memory_mib) AND host_vcpus=sqlc.arg(host_vcpus);

-- name: CountStepHostCharge :one
SELECT COUNT(*) FROM operation_steps
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key)
  AND host_bytes=sqlc.arg(host_bytes) AND host_memory_mib=sqlc.arg(host_memory_mib) AND host_vcpus=sqlc.arg(host_vcpus);

-- name: CountCost :one
SELECT COUNT(*) FROM quota_resources WHERE deleted_at IS NULL AND kind=? AND resource_key=?;

-- name: CountMatchingCost :one
SELECT COUNT(*) FROM quota_resources WHERE deleted_at IS NULL AND tenant_id=? AND kind=? AND resource_key=?
AND storage_mib=? AND sandbox_slots=? AND source_operation_id=?;

-- name: GetFundedUsage :one
SELECT CAST(SUM(storage_mib) AS INTEGER) AS storage_mib,CAST(SUM(sandbox_slots) AS INTEGER) AS sandbox_slots FROM quota_resources WHERE deleted_at IS NULL AND tenant_id=?;

-- name: GetUsage :one
SELECT CAST(COALESCE(SUM(sandbox_slots),0) AS INTEGER) AS slots,
CAST(COALESCE(SUM(storage_mib),0) AS INTEGER) AS storage_mib
FROM quota_resources WHERE deleted_at IS NULL AND tenant_id=?;

-- name: InsertCost :execrows
INSERT INTO quota_resources(tenant_id,kind,resource_key,sandbox_slots,storage_mib,source_operation_id) VALUES(?,?,?,?,?,?);

-- name: ChargeWarmSlot :execrows
UPDATE quota_resources SET sandbox_slots=1 WHERE deleted_at IS NULL AND tenant_id=? AND kind='sandbox_slot' AND resource_key=? AND sandbox_slots=0 AND storage_mib=0 AND source_operation_id=?;

-- name: DeleteCostAtKey :execrows
UPDATE quota_resources SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND tenant_id=? AND kind=? AND resource_key=?;

-- name: DeleteMatchingCost :execrows
UPDATE quota_resources SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND tenant_id=? AND kind=? AND resource_key=? AND sandbox_slots=? AND storage_mib=? AND source_operation_id=?;

-- name: DeleteCost :execrows
UPDATE quota_resources SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND tenant_id=? AND kind=? AND resource_key=? AND source_operation_id=?;

