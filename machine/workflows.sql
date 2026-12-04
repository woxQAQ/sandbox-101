-- name: GetResourceLink :one
SELECT status,input_hash,candidate_resource_id,child_operation_id,child_kind
FROM operation_steps
WHERE operation_id=sqlc.arg(parent_operation_id) AND step_key=sqlc.arg(step_key) AND action='resource_link';

-- name: InsertResourceStep :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,input,progress,candidate_resource_id,expected_instance,status,phase,image_digest) VALUES(?,'resource',?,?,?,?,?,?,'pending','admitted',?);


-- name: TransitionResource :execrows
UPDATE operation_steps SET phase=sqlc.arg(next_phase),status=CAST(sqlc.arg(next_status) AS TEXT),progress=sqlc.arg(progress),version=version+1,attempts=0,next_retry_at='' WHERE operation_id=sqlc.arg(operation_id) AND step_key='resource' AND phase=sqlc.arg(previous_phase) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND input_hash=sqlc.arg(input_hash) AND status IN ('pending','running') AND (CAST(sqlc.arg(next_status) AS TEXT)<>'succeeded' OR status='running');

-- name: TransitionCapture :execrows
UPDATE operation_steps SET status=CAST(sqlc.arg(next_status) AS TEXT),phase=sqlc.arg(next_phase),progress=sqlc.arg(progress),version=version+1,attempts=0,next_retry_at='' WHERE operation_id=sqlc.arg(operation_id) AND step_key='capture' AND input_hash=sqlc.arg(input_hash) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');

-- name: TransitionDirectRetirement :execrows
UPDATE operation_steps SET status=CAST(sqlc.arg(next_status) AS TEXT),phase=sqlc.arg(next_phase),retired_by=sqlc.narg(retired_by),version=version+1,attempts=0,next_retry_at='' WHERE operation_id=sqlc.arg(operation_id) AND step_key='direct_retirement' AND input_hash=sqlc.arg(input_hash) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND phase=sqlc.arg(previous_phase) AND retired_by IS NULL AND status IN ('pending','running') AND (sqlc.arg(next_phase)<>'pending' OR status='pending') AND (sqlc.arg(next_phase)<>'replaced' OR status='pending') AND (sqlc.arg(next_phase)<>'complete' OR status='running');

-- name: GetStep :one
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance,phase,progress,step_error,retired_by,image_digest,source_vm_id,source_operation_id
FROM operation_steps WHERE operation_id=? AND step_key=?;

-- name: GetPendingCleanupBody :one
SELECT cleanup_witness_hash AS witness_hash FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='pending';
-- name: CountUnfinishedCleanupResource :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status IS NOT NULL AND cleanup_status!='done';
-- name: TransferPendingCleanup :execrows
UPDATE operation_steps SET cleanup_status='transferred' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='pending';
-- name: TransferBlockedCleanupResource :execrows
UPDATE operation_steps SET cleanup_status='transferred' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='blocked';
-- name: InsertArmedCleanup :execrows
UPDATE operation_steps SET cleanup_id=sqlc.arg(id),cleanup_resource_kind=sqlc.arg(resource_kind),cleanup_resource_id=sqlc.arg(resource_id),cleanup_status='armed',cleanup_witness_hash=sqlc.arg(witness_hash)
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND cleanup_id='';
-- name: TransitionDirectCleanup :execrows
UPDATE operation_steps SET cleanup_status=CAST(sqlc.arg(next_status) AS TEXT) WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind='direct_policy' AND cleanup_status=CAST(sqlc.arg(previous_status) AS TEXT);
-- name: CompleteLiveDirectCleanup :execrows
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind='direct_policy' AND cleanup_status IN ('armed','pending');
-- name: ListLiveDirectRetirements :many
SELECT operation_id FROM operation_steps WHERE step_key='direct_retirement' AND candidate_resource_id=? AND status IN ('pending','running');


-- name: InsertBlockedCleanup :execrows
UPDATE operation_steps SET cleanup_id=sqlc.arg(id),cleanup_resource_kind=sqlc.arg(resource_kind),cleanup_resource_id=sqlc.arg(resource_id),cleanup_status='blocked',cleanup_witness_hash=sqlc.arg(witness_hash)
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND cleanup_id='';
-- name: TransferPendingCleanupResource :execrows
UPDATE operation_steps SET cleanup_status='transferred' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='pending';
-- name: PendingCleanupResourceOwner :one
SELECT operation_id FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='pending';
-- name: CleanupResourceCount :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status=CAST(sqlc.arg(status) AS TEXT);
-- name: CleanupBody :one
SELECT cleanup_witness_hash AS witness_hash FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status=CAST(sqlc.arg(status) AS TEXT);
-- name: MatchingCleanupCount :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status=CAST(sqlc.arg(status) AS TEXT) AND cleanup_witness_hash=sqlc.arg(witness_hash);
-- name: CountPendingCleanupResource :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='pending';
-- name: CompletePendingCleanupKind :execrows
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending';
-- name: CountCompletedCleanup :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='done' AND cleanup_witness_hash=sqlc.arg(witness_hash);
-- name: CompleteRetainedCleanup :execrows
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='retained';
-- name: TransferBlockedCleanup :execrows
UPDATE operation_steps SET cleanup_status='transferred' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='blocked';
-- name: CompleteTransferredCleanup :execrows
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='transferred';
-- name: CompletePendingCleanup :execrows
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='pending';
-- name: RetireDeletionReceipt :execrows
UPDATE deletion_claims SET claimed=0 WHERE claimed=1 AND path=? AND operation_id=? AND step_key=?;


-- name: RetainCleanup :execrows
UPDATE operation_steps SET cleanup_status='retained' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_status='pending';
-- name: InsertLinkStep :execrows
INSERT INTO operation_steps(operation_id,step_key,action,input_hash,candidate_resource_id,expected_instance,status,child_operation_id,child_kind) VALUES(?,?,'resource_link',?,?,?,'pending',?,?);


-- name: InsertCleanupIntent :execrows
UPDATE operation_steps SET cleanup_id=sqlc.arg(id),cleanup_resource_kind=sqlc.arg(resource_kind),cleanup_resource_id=sqlc.arg(resource_id),cleanup_status='pending',cleanup_witness_hash=sqlc.arg(witness_hash)
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND cleanup_id='';
-- name: GetRetainedCleanup :one
SELECT operation_id,cleanup_witness_hash AS witness_hash FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='retained';
-- name: FindRestoreStepByBacking :many
SELECT operation_id FROM vm_generations WHERE memory_path<>''
AND source_snapshot_id=sqlc.arg(snapshot_id) AND (vm_id=sqlc.arg(backing_holder) OR operation_id=sqlc.arg(backing_holder));

