-- name: InsertPhaseStep :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,input,candidate_resource_id,expected_instance,status,phase,result_snapshot_id,progress,image_digest,source_vm_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?);

-- name: AdvancePhase :execrows
UPDATE operation_steps
SET status=sqlc.arg(next_status),phase=sqlc.arg(next_phase),result_snapshot_id=sqlc.arg(next_snapshot),
    version=version+1,attempts=0,next_retry_at=''
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND input_hash=sqlc.arg(input_hash)
  AND status=sqlc.arg(previous_status) AND phase=sqlc.arg(previous_phase)
  AND result_snapshot_id=sqlc.arg(previous_snapshot) AND status IN ('pending','running');

-- name: UpdateLiveResult :execrows
UPDATE operations SET status=COALESCE(sqlc.narg(next_status),status),finished_at=sqlc.arg(finished_at),result=sqlc.arg(result) WHERE id=sqlc.arg(id) AND status IN ('pending','running');

-- name: GetStepTarget :one
SELECT candidate_resource_id,expected_instance FROM operation_steps WHERE operation_id=? AND step_key=? AND input_hash=?;

-- name: GetStepStatus :one
SELECT status FROM operation_steps WHERE operation_id=? AND step_key=?;

-- name: CompletePendingLink :execrows
UPDATE operation_steps SET status=?,version=version+1,attempts=0,next_retry_at='' WHERE operation_id=? AND step_key=? AND action='resource_link' AND status='pending';

-- name: MarkLiveOperationRunning :execrows
UPDATE operations SET status='running' WHERE id=? AND status IN ('pending','running');

-- name: InsertOperation :execrows
INSERT INTO operations(id,scope_kind,scope_id,idem_key,action,command_action,request_kind,status,caller_role,publishable,request,result,created_at,finished_at) VALUES(?,?,?,?,?,?,?,'pending',?,?,?,?,?,'');

-- name: MarkOperationPublishable :execrows
UPDATE operations SET publishable=1 WHERE id=? AND status IN ('pending','running');

-- name: MarkLiveOperationSucceeded :execrows
UPDATE operations SET status='succeeded',finished_at=? WHERE id=? AND status IN ('pending','running');

-- name: GetScopedRequest :one
SELECT * FROM operations WHERE scope_kind=? AND scope_id=? AND idem_key=?;

-- name: GetOperationIDByTenantKey :one
SELECT id FROM operations WHERE scope_kind='tenant' AND scope_id=? AND idem_key=?;

-- name: GetTenantScope :one
SELECT scope_id FROM operations WHERE id=? AND scope_kind='tenant';

-- name: GetCallerRole :one
SELECT caller_role FROM operations WHERE id=?;

-- name: GetScopedOperation :one
SELECT * FROM operations WHERE id=? AND scope_kind=? AND scope_id=?;

-- name: ListIDsWithUnfinishedSteps :many
SELECT DISTINCT operation_id FROM operation_steps
WHERE status IN ('pending','running') ORDER BY operation_id;

-- name: ListDueIDsWithUnfinishedSteps :many
SELECT DISTINCT operation_id FROM operation_steps
WHERE status IN ('pending','running') AND (next_retry_at='' OR next_retry_at<=sqlc.arg(now))
ORDER BY operation_id;

-- name: MaxUnfinishedStepAttempts :one
SELECT CAST(COALESCE(MAX(attempts),-1) AS INTEGER) AS attempts
FROM operation_steps WHERE operation_id=? AND status IN ('pending','running');

-- name: RecordOperationBackoff :exec
UPDATE operation_steps
SET attempts=attempts+1,next_retry_at=sqlc.arg(next_retry_at)
WHERE operation_id=sqlc.arg(operation_id) AND status IN ('pending','running');

-- name: ListUnfinishedStepKinds :many
SELECT step_key, action FROM operation_steps
WHERE operation_id=? AND status IN ('pending','running') ORDER BY rowid;

-- name: GetOperationTimes :one
SELECT created_at, finished_at FROM operations WHERE id=?;

-- name: GetOperationProjection :one
SELECT * FROM operations WHERE id=?;

-- name: GetPublicStatus :one
SELECT status FROM operations WHERE id=? AND scope_kind='tenant' AND caller_role<>'';

-- name: IsOperationPublishable :one
SELECT publishable FROM operations WHERE id=?;

-- name: FreezePublication :execrows
UPDATE operations SET publication=sqlc.arg(publication) WHERE id=sqlc.arg(id) AND publication IS NULL AND status IN ('succeeded','failed');

-- name: GetPublication :one
SELECT publication FROM operations WHERE id=?;

-- name: ListStepsForRecovery :many
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance
FROM operation_steps ORDER BY rowid;

-- name: ListUnpublishedOperations :many
SELECT * FROM operations WHERE publication IS NULL ORDER BY id;

-- name: ListPublicationIDs :many
SELECT id FROM operations WHERE publication IS NOT NULL ORDER BY id;

-- name: CountMissingPublications :one
SELECT COUNT(*) FROM operations o
WHERE o.status IN ('succeeded','failed') AND o.publication IS NULL
  AND (o.publishable=1 OR o.caller_role<>'');
