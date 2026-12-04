-- name: RecordDeletionClaim :execrows
INSERT INTO deletion_claims(path,operation_id,step_key,receipt_hash,receipt,ordinal)
VALUES(sqlc.arg(path),sqlc.arg(operation_id),sqlc.arg(step_key),sqlc.arg(receipt_hash),sqlc.arg(receipt),
 (SELECT COUNT(*) FROM deletion_claims WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key)));

-- name: LiveDeletionHash :one
SELECT receipt_hash FROM deletion_claims WHERE claimed=1 AND path=? AND operation_id=? AND step_key=?;

-- name: ReadDeletionReceipt :one
SELECT receipt_hash,receipt FROM deletion_claims WHERE path=? AND operation_id=? AND step_key=?;

-- name: SettleMatchingReceipt :execrows
UPDATE deletion_claims SET claimed=0 WHERE claimed=1 AND path=? AND operation_id=? AND step_key=? AND receipt_hash=?;

-- name: ListSandboxTokenDigests :many
SELECT id, token_digest FROM sandboxes WHERE token_digest<>'' ORDER BY id;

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
  FROM vms
  UNION ALL
  SELECT s.host_bytes,s.host_memory_mib,s.host_vcpus
  FROM operation_steps s
  WHERE (s.host_bytes>0 OR s.host_memory_mib>0 OR s.host_vcpus>0)
    AND (s.status IN ('pending','running')
      OR EXISTS (SELECT 1 FROM vm_generations g
        WHERE g.operation_id=s.operation_id AND g.step_key=s.step_key)
      OR (s.status='failed' AND EXISTS (SELECT 1 FROM vms v
        WHERE v.id=s.candidate_resource_id)))
  UNION ALL
  SELECT host_bytes,0,0 FROM snapshots
  UNION ALL
  SELECT host_bytes,0,0 FROM images
  UNION ALL
  SELECT host_bytes,0,0 FROM image_caches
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
