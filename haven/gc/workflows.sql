-- name: TransitionGC :execrows
UPDATE operation_steps SET status=CAST(sqlc.arg(next_status) AS TEXT),phase=sqlc.arg(next_phase),completed_at=sqlc.arg(completed_at),progress=sqlc.arg(progress) WHERE operation_id=sqlc.arg(operation_id) AND step_key='gc' AND input_hash=sqlc.arg(input_hash) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND status IN ('pending','running');

-- name: GetStep :one
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance,progress,completed_at
FROM operation_steps WHERE operation_id=? AND step_key=?;

-- name: CountPendingOwnedCleanup :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending';
-- name: ListGCStepInputs :many
SELECT operation_id,step_key,input_hash,input,status,action FROM operation_steps ORDER BY rowid;


-- name: ListFailedSupplySteps :many
SELECT operation_id,status FROM operation_steps WHERE step_key='supply' AND status='failed' ORDER BY operation_id;


-- name: ListCaptureLinks :many
SELECT operation_id AS parent_operation_id FROM operation_steps WHERE action='resource_link' AND child_operation_id=? AND step_key='link:capture';


-- name: ListPendingCleanupOperations :many
SELECT operation_id FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending' ORDER BY operation_id;
-- name: ListSuccessfulStops :many
SELECT operation_id FROM operation_steps WHERE step_key='stop' AND status='succeeded' AND candidate_resource_id=? AND expected_instance=? ORDER BY rowid DESC;


-- name: GetCleanupKindStatus :one
SELECT CAST(COALESCE(cleanup_status,'') AS TEXT) AS status FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind);

-- name: CountActiveSnapshotReferences :one
-- Everyone still using one snapshot outside the publication itself: paused
-- sleepers, reading source leases and an admitted deletion step.
SELECT COUNT(*) FROM (
  SELECT 1 FROM sandboxes WHERE sandboxes.state='paused' AND sandboxes.snapshot_id=sqlc.arg(snapshot_id)
  UNION ALL
  SELECT 1 FROM snapshot_source_leases WHERE snapshot_source_leases.deleted_at IS NULL AND snapshot_source_leases.snapshot_id=sqlc.arg(snapshot_id)
  UNION ALL
  SELECT 1 FROM operation_steps WHERE action='snapshot_delete' AND cleanup_resource_kind='snapshot' AND cleanup_resource_id=sqlc.arg(snapshot_id) AND cleanup_status IN ('armed','blocked','pending','transferred')
);
