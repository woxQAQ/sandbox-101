-- name: InsertSupply :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,input,candidate_resource_id,expected_instance,status,phase,completed_at,step_error,image_digest) VALUES(?,'supply',?,?,?,?,'',?,?,?,?,?);

-- name: TransitionSupply :execrows
UPDATE operation_steps SET status=CAST(sqlc.arg(next_status) AS TEXT),phase=sqlc.arg(next_phase),completed_at=sqlc.arg(completed_at),result_snapshot_id=sqlc.arg(result_snapshot_id),step_error=sqlc.arg(step_error),version=version+1,attempts=0,next_retry_at=''
WHERE operation_id=sqlc.arg(operation_id) AND step_key='supply' AND input_hash=sqlc.arg(input_hash) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND status IN ('pending','running') AND phase=sqlc.arg(previous_phase) AND completed_at=sqlc.arg(previous_completion) AND result_snapshot_id=sqlc.arg(previous_snapshot) AND step_error=sqlc.arg(previous_error);

-- name: GetStep :one
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance,phase,progress,completed_at,result_snapshot_id,step_error,image_digest,source_operation_id
FROM operation_steps WHERE operation_id=? AND step_key=?;

-- name: CountLiveResourceLinks :one
SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND action='resource_link' AND status IN ('pending','running');


-- name: GetFailedSupplyCleanupStatus :one
SELECT CAST(cleanup_status AS TEXT) AS status FROM operation_steps
WHERE operation_id=sqlc.arg(operation_id) AND step_key='supply' AND status='failed'
  AND cleanup_id='supply:' || operation_id AND cleanup_resource_kind='supply'
  AND cleanup_resource_id=sqlc.arg(sandbox_id) AND cleanup_witness_hash=sqlc.arg(input_hash)
  AND cleanup_status IN ('pending','done');

-- name: CompletePendingCleanupIfPresent :exec
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending';

-- name: CompletePendingCleanupKind :execrows
UPDATE operation_steps SET cleanup_status='done'
WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind)
  AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_witness_hash=sqlc.arg(witness_hash) AND cleanup_status='pending';
-- name: InsertCleanupIntent :execrows
UPDATE operation_steps SET cleanup_id=sqlc.arg(id),cleanup_resource_kind=sqlc.arg(resource_kind),cleanup_resource_id=sqlc.arg(resource_id),cleanup_status='pending',cleanup_witness_hash=sqlc.arg(witness_hash)
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND cleanup_id='';
-- name: ListRefillAttempts :many
SELECT s.input,s.completed_at,s.status FROM operation_steps s WHERE s.step_key='supply' AND s.action='refill' AND s.candidate_resource_id=? AND s.status IN ('failed','succeeded') ORDER BY s.rowid DESC LIMIT 10;


-- name: CountPendingCleanupIntent :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='pending';
-- name: CountWarmClaimAnchor :one
SELECT COUNT(*) FROM operation_steps
WHERE step_key='warm_claim' AND source_operation_id=sqlc.arg(refill_operation_id) AND source_operation_id<>'';

-- name: InsertWarmClaimStep :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,progress,candidate_resource_id,expected_instance,status,phase,source_operation_id) VALUES(?,'warm_claim','claim',?,?,?,?,'pending','selected',?);

-- name: GetWarmClaimSandboxID :one
SELECT candidate_resource_id FROM operation_steps WHERE operation_id=? AND step_key='warm_claim';

-- name: GetWarmClaimInputs :one
SELECT s.progress, a.input AS activation, a.input_hash AS activation_hash, o.scope_id
FROM operation_steps a
JOIN operations o ON o.id=a.operation_id AND o.scope_kind='tenant'
JOIN operation_steps s ON s.operation_id=a.operation_id AND s.step_key='warm_claim'
WHERE s.operation_id=? AND a.step_key='activation:warm' AND a.action='activate';

-- name: TransitionWarmClaim :execrows
UPDATE operation_steps SET phase=sqlc.arg(next_phase),status=CAST(sqlc.arg(next_status) AS TEXT),version=version+1,attempts=0,next_retry_at=''
WHERE operation_id=sqlc.arg(operation_id) AND step_key='warm_claim' AND input_hash=sqlc.arg(input_hash) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');
