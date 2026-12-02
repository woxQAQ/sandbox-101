-- name: ListWarmHolders :many
SELECT member.refill_operation_id FROM unclaimed_warm_members AS member
JOIN operation_steps AS refill ON refill.operation_id=member.refill_operation_id AND refill.step_key='supply'
ORDER BY refill.rowid;

-- name: ListFailedRefillPools :many
SELECT operation_id, candidate_resource_id AS pool_key FROM operation_steps
WHERE step_key='supply' AND action='refill' AND status='failed' AND cleanup_status='pending'
ORDER BY rowid;

-- name: CountWarmHolder :one
SELECT COUNT(*) FROM unclaimed_warm_members WHERE refill_operation_id=sqlc.arg(refill_operation_id);

-- name: CountPoolTarget :one
-- In-flight refills reserve one place until they publish a ready clone or fail.
SELECT (SELECT COUNT(*) FROM unclaimed_warm_members WHERE pool_key=sqlc.arg(pool_key))
     + (SELECT COUNT(*) FROM operation_steps
        WHERE step_key='supply' AND action='refill' AND candidate_resource_id=sqlc.arg(pool_key)
          AND status IN ('pending','running'));

-- name: CountWarmVM :one
SELECT COUNT(*) FROM unclaimed_warm_members WHERE vm_id=sqlc.arg(vm_id);

-- name: CountWarmSnapshot :one
SELECT COUNT(*) FROM unclaimed_warm_members WHERE pool_key=sqlc.arg(pool_key);

-- name: CountWarmIdentity :one
SELECT COUNT(*) FROM unclaimed_warm_members
WHERE vm_id=sqlc.arg(vm_id) AND refill_operation_id=sqlc.arg(refill_operation_id) AND pool_key=sqlc.arg(pool_key);

-- name: CountWarmMembers :one
SELECT COUNT(*) FROM unclaimed_warm_members;
