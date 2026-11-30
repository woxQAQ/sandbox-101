-- name: ListWarmHolders :many
-- An unclaimed warm member is a succeeded refill whose clone produced the VM,
-- whose pooled sandbox is still provisioning and which has no warm_claim step
-- anchored to that refill. The clone link carries the exact VM identity.
SELECT link.candidate_resource_id AS vm_id, refill.operation_id AS refill_operation_id
FROM operation_steps refill
JOIN operation_steps link ON link.operation_id=refill.operation_id AND link.step_key='link:clone' AND link.action='resource_link' AND link.status='succeeded'
WHERE refill.step_key='supply' AND refill.action='refill' AND refill.status='succeeded'
AND EXISTS (SELECT 1 FROM sandboxes sb WHERE sb.vm_id=link.candidate_resource_id AND sb.state='provisioning')
AND NOT EXISTS (SELECT 1 FROM operation_steps claim WHERE claim.step_key='warm_claim' AND claim.source_operation_id=refill.operation_id)
AND NOT EXISTS (SELECT 1 FROM operation_steps sc WHERE sc.cleanup_resource_kind='supply_cleanup' AND sc.cleanup_resource_id=link.candidate_resource_id AND sc.cleanup_status IN ('armed','pending','blocked','transferred'))
ORDER BY refill.rowid;

-- name: CountWarmHolder :one
SELECT COUNT(*) FROM operation_steps refill
JOIN operation_steps link ON link.operation_id=refill.operation_id AND link.step_key='link:clone' AND link.status='succeeded'
WHERE refill.step_key='supply' AND refill.action='refill' AND refill.status='succeeded' AND refill.operation_id=sqlc.arg(refill_operation_id)
AND EXISTS (SELECT 1 FROM sandboxes sb WHERE sb.vm_id=link.candidate_resource_id AND sb.state='provisioning')
AND NOT EXISTS (SELECT 1 FROM operation_steps claim WHERE claim.step_key='warm_claim' AND claim.source_operation_id=refill.operation_id)
AND NOT EXISTS (SELECT 1 FROM operation_steps sc WHERE sc.cleanup_resource_kind='supply_cleanup' AND sc.cleanup_resource_id=link.candidate_resource_id AND sc.cleanup_status IN ('armed','pending','blocked','transferred'));

-- name: CountPoolTarget :one
SELECT
  (SELECT COUNT(*) FROM operation_steps refill
   JOIN operation_steps link ON link.operation_id=refill.operation_id AND link.step_key='link:clone' AND link.status='succeeded'
   WHERE refill.step_key='supply' AND refill.action='refill' AND refill.status='succeeded'
   AND refill.candidate_resource_id=sqlc.arg(pool_key)
   AND EXISTS (SELECT 1 FROM sandboxes sb WHERE sb.vm_id=link.candidate_resource_id AND sb.state='provisioning')
   AND NOT EXISTS (SELECT 1 FROM operation_steps claim WHERE claim.step_key='warm_claim' AND claim.source_operation_id=refill.operation_id)
AND NOT EXISTS (SELECT 1 FROM operation_steps sc WHERE sc.cleanup_resource_kind='supply_cleanup' AND sc.cleanup_resource_id=link.candidate_resource_id AND sc.cleanup_status IN ('armed','pending','blocked','transferred')))
  +
  (SELECT COUNT(*) FROM operation_steps s
   WHERE s.step_key='supply' AND s.candidate_resource_id=sqlc.arg(pool_key)
   AND s.status NOT IN ('succeeded','failed'));

-- name: CountWarmVM :one
SELECT COUNT(*) FROM operation_steps refill
JOIN operation_steps link ON link.operation_id=refill.operation_id AND link.step_key='link:clone' AND link.status='succeeded'
WHERE refill.step_key='supply' AND refill.action='refill' AND refill.status='succeeded'
AND link.candidate_resource_id=sqlc.arg(vm_id)
AND EXISTS (SELECT 1 FROM sandboxes sb WHERE sb.vm_id=link.candidate_resource_id AND sb.state='provisioning')
AND NOT EXISTS (SELECT 1 FROM operation_steps claim WHERE claim.step_key='warm_claim' AND claim.source_operation_id=refill.operation_id)
AND NOT EXISTS (SELECT 1 FROM operation_steps sc WHERE sc.cleanup_resource_kind='supply_cleanup' AND sc.cleanup_resource_id=link.candidate_resource_id AND sc.cleanup_status IN ('armed','pending','blocked','transferred'));

-- name: CountWarmSnapshot :one
SELECT COUNT(*) FROM operation_steps refill
JOIN operation_steps link ON link.operation_id=refill.operation_id AND link.step_key='link:clone' AND link.status='succeeded'
WHERE refill.step_key='supply' AND refill.action='refill' AND refill.status='succeeded'
AND refill.candidate_resource_id=sqlc.arg(pool_key)
AND EXISTS (SELECT 1 FROM sandboxes sb WHERE sb.vm_id=link.candidate_resource_id AND sb.state='provisioning')
AND NOT EXISTS (SELECT 1 FROM operation_steps claim WHERE claim.step_key='warm_claim' AND claim.source_operation_id=refill.operation_id)
AND NOT EXISTS (SELECT 1 FROM operation_steps sc WHERE sc.cleanup_resource_kind='supply_cleanup' AND sc.cleanup_resource_id=link.candidate_resource_id AND sc.cleanup_status IN ('armed','pending','blocked','transferred'));

-- name: CountWarmIdentity :one
SELECT COUNT(*) FROM operation_steps refill
JOIN operation_steps link ON link.operation_id=refill.operation_id AND link.step_key='link:clone' AND link.status='succeeded'
WHERE refill.step_key='supply' AND refill.action='refill' AND refill.status='succeeded'
AND link.candidate_resource_id=sqlc.arg(vm_id) AND refill.operation_id=sqlc.arg(refill_operation_id)
AND refill.candidate_resource_id=sqlc.arg(pool_key)
AND EXISTS (SELECT 1 FROM sandboxes sb WHERE sb.vm_id=link.candidate_resource_id AND sb.state='provisioning')
AND NOT EXISTS (SELECT 1 FROM operation_steps claim WHERE claim.step_key='warm_claim' AND claim.source_operation_id=refill.operation_id)
AND NOT EXISTS (SELECT 1 FROM operation_steps sc WHERE sc.cleanup_resource_kind='supply_cleanup' AND sc.cleanup_resource_id=link.candidate_resource_id AND sc.cleanup_status IN ('armed','pending','blocked','transferred'));

-- name: CountWarmMembers :one
-- Ready, unclaimed warm members in the caller's whole database scope.
SELECT COUNT(*) FROM operation_steps refill
JOIN operation_steps link ON link.operation_id=refill.operation_id AND link.step_key='link:clone' AND link.status='succeeded'
WHERE refill.step_key='supply' AND refill.action='refill' AND refill.status='succeeded'
AND EXISTS (SELECT 1 FROM sandboxes sb WHERE sb.vm_id=link.candidate_resource_id AND sb.state='provisioning')
AND NOT EXISTS (SELECT 1 FROM operation_steps claim WHERE claim.step_key='warm_claim' AND claim.source_operation_id=refill.operation_id)
AND NOT EXISTS (SELECT 1 FROM operation_steps sc WHERE sc.cleanup_resource_kind='supply_cleanup' AND sc.cleanup_resource_id=link.candidate_resource_id AND sc.cleanup_status IN ('armed','pending','blocked','transferred'));
