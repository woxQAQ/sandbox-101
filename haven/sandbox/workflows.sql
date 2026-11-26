-- name: InsertActivation :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,input,candidate_resource_id,expected_instance,status,phase) VALUES(?,?,'activate',?,?,?,?,'pending','admitted');

-- name: TransitionActivation :execrows
UPDATE operation_steps SET phase=sqlc.arg(next_phase),status=sqlc.arg(next_status) WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND action='activate'
AND input_hash=sqlc.arg(input_hash) AND phase=sqlc.arg(previous_phase) AND status=sqlc.arg(previous_status) AND status IN ('pending','running');

-- name: InsertWarmClaimStep :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,progress,candidate_resource_id,expected_instance,status,phase) VALUES(?,'warm_claim','claim',?,?,?,?,'pending','selected');

-- name: GetWarmClaimSandboxID :one
SELECT candidate_resource_id FROM operation_steps WHERE operation_id=? AND step_key='warm_claim';

-- name: GetWarmClaimInputs :one
SELECT s.progress, a.input AS activation, a.input_hash AS activation_hash, o.scope_id
FROM operation_steps a
JOIN operations o ON o.id=a.operation_id AND o.scope_kind='tenant'
JOIN operation_steps s ON s.operation_id=a.operation_id AND s.step_key='warm_claim'
WHERE s.operation_id=? AND a.step_key='activation:warm' AND a.action='activate';

-- name: TransitionWarmClaim :execrows
UPDATE operation_steps SET phase=sqlc.arg(next_phase),status=sqlc.arg(next_status)
WHERE operation_id=sqlc.arg(operation_id) AND step_key='warm_claim' AND input_hash=sqlc.arg(input_hash) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');

-- name: TransitionFork :execrows
UPDATE operation_steps SET status=sqlc.arg(next_status),phase=sqlc.arg(next_phase),progress=sqlc.arg(progress) WHERE operation_id=sqlc.arg(operation_id) AND step_key='fork_group' AND input_hash=sqlc.arg(input_hash) AND status=sqlc.arg(previous_status) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');

-- name: GetStep :one
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance,phase,progress,result_snapshot_id,step_error
FROM operation_steps WHERE operation_id=? AND step_key=?;

-- name: ListSuccessfulPauses :many
SELECT operation_id FROM operation_steps WHERE step_key='lifecycle' AND action='pause' AND candidate_resource_id=? AND status='succeeded' ORDER BY rowid DESC;


-- name: CountFailedLifecycleChildren :one
SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND status='failed' AND (action='resource_link' OR action='activate');


-- name: CountPendingCleanupResource :one
SELECT COUNT(*) FROM cleanup_intents WHERE resource_kind=? AND resource_id=? AND status='pending';


-- name: CompletePendingCleanupIfPresent :exec
UPDATE cleanup_intents SET status='done' WHERE id=? AND operation_id=? AND resource_kind=? AND status='pending';


-- name: CountForkBranchLinks :one
SELECT COUNT(*) FROM operation_steps WHERE operation_id=? AND step_key LIKE 'link:branch:%';


-- name: InsertCleanupIntent :execrows
INSERT INTO cleanup_intents(id,operation_id,resource_kind,resource_id,status,step_key,witness_hash) VALUES(?,?,?,?,'pending',?,?);


-- name: GetLatestActivationStep :one
SELECT step_key,input_hash,input,status,phase,candidate_resource_id,expected_instance,action FROM operation_steps WHERE operation_id=? AND action='activate' ORDER BY rowid DESC LIMIT 1;

