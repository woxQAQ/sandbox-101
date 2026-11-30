-- name: InsertActivation :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,input,candidate_resource_id,expected_instance,status,phase) VALUES(?,?,'activate',?,?,?,?,'pending','admitted');

-- name: TransitionActivation :execrows
UPDATE operation_steps SET phase=sqlc.arg(next_phase),status=CAST(sqlc.arg(next_status) AS TEXT) WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND action='activate'
AND input_hash=sqlc.arg(input_hash) AND phase=sqlc.arg(previous_phase) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND status IN ('pending','running');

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
UPDATE operation_steps SET phase=sqlc.arg(next_phase),status=CAST(sqlc.arg(next_status) AS TEXT)
WHERE operation_id=sqlc.arg(operation_id) AND step_key='warm_claim' AND input_hash=sqlc.arg(input_hash) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');

-- name: TransitionFork :execrows
UPDATE operation_steps SET status=CAST(sqlc.arg(next_status) AS TEXT),phase=sqlc.arg(next_phase),progress=sqlc.arg(progress) WHERE operation_id=sqlc.arg(operation_id) AND step_key='fork_group' AND input_hash=sqlc.arg(input_hash) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');

-- name: GetStep :one
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance,phase,progress,result_snapshot_id,step_error,source_operation_id
FROM operation_steps WHERE operation_id=? AND step_key=?;

-- name: ListSuccessfulPauses :many
SELECT operation_id FROM operation_steps WHERE step_key='lifecycle' AND action='pause' AND candidate_resource_id=? AND status='succeeded' ORDER BY rowid DESC;


-- name: CountFailedLifecycleChildren :one
SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND status='failed' AND (action='resource_link' OR action='activate');


-- name: CountPendingCleanupResource :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='pending';
-- name: CompletePendingCleanupIfPresent :exec
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending';
-- name: CountForkBranchLinks :one
SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND step_key LIKE 'link:branch:%';


-- name: InsertCleanupIntent :execrows
UPDATE operation_steps SET cleanup_id=sqlc.arg(id),cleanup_resource_kind=sqlc.arg(resource_kind),cleanup_resource_id=sqlc.arg(resource_id),cleanup_status='pending',cleanup_witness_hash=sqlc.arg(witness_hash)
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND cleanup_id='';
-- name: GetLatestActivationStep :one
SELECT step_key,input_hash,input,status,phase,candidate_resource_id,expected_instance,action FROM operation_steps WHERE operation_id=? AND action='activate' ORDER BY rowid DESC LIMIT 1;

