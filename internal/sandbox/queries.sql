-- name: ClearSettings :execrows
UPDATE sandboxes SET settings=NULL,settings_generation=NULL WHERE id=? AND settings_generation=?;

-- name: ListRunningSubjects :many
SELECT id,tenant FROM sandboxes WHERE settings IS NOT NULL AND state='running' ORDER BY id;

-- name: ListLeaseCandidates :many
SELECT id,tenant,state FROM sandboxes WHERE settings IS NOT NULL AND state IN ('running','paused') ORDER BY id;

-- name: InsertSandbox :execrows
INSERT INTO sandboxes(id,tenant,state,image,vcpus,memory_mib,disk_mib,creation_epoch,created_at,provision_source,last_error,operation_id,vm_id,instance,snapshot_id,source_operation_id,slot_operation_id,slot_input_hash)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?);

-- name: ReplaceSandbox :execrows
UPDATE sandboxes SET state=sqlc.arg(state),image=sqlc.arg(image),vcpus=sqlc.arg(vcpus),memory_mib=sqlc.arg(memory_mib),disk_mib=sqlc.arg(disk_mib),
 creation_epoch=sqlc.arg(creation_epoch),created_at=sqlc.arg(created_at),provision_source=sqlc.arg(provision_source),last_error=sqlc.arg(last_error),
 operation_id=sqlc.narg(operation_id),vm_id=sqlc.arg(vm_id),instance=sqlc.arg(instance),snapshot_id=sqlc.arg(snapshot_id),source_operation_id=sqlc.narg(source_operation_id),slot_operation_id=sqlc.narg(slot_operation_id),slot_input_hash=sqlc.narg(slot_input_hash)
WHERE id=sqlc.arg(id) AND tenant=sqlc.arg(tenant) AND state=sqlc.arg(previous_state) AND source_operation_id IS sqlc.narg(previous_source) AND instance=sqlc.arg(previous_instance) AND operation_id IS sqlc.narg(previous_operation);

-- name: AssignWarmSandbox :execrows
UPDATE sandboxes SET operation_id=sqlc.narg(claim_id),slot_operation_id=sqlc.narg(claim_id),slot_input_hash=sqlc.narg(slot_input_hash),creation_epoch=sqlc.arg(creation_epoch),created_at=sqlc.arg(created_at),provision_source='warm'
WHERE id=sqlc.arg(id) AND tenant=sqlc.arg(tenant) AND state='provisioning' AND source_operation_id=sqlc.narg(source_operation_id) AND vm_id=sqlc.arg(vm_id) AND instance=sqlc.arg(instance) AND slot_operation_id IS NULL AND image=sqlc.arg(image) AND vcpus=sqlc.arg(vcpus) AND memory_mib=sqlc.arg(memory_mib) AND disk_mib=sqlc.arg(disk_mib);

-- name: PublishRunningSandbox :execrows
-- Publishing running retires the sleep binding: a running sandbox holds no
-- paused snapshot identity of its own.
UPDATE sandboxes SET state='running', last_error='', operation_id=NULL, snapshot_id='' WHERE id=? AND tenant=? AND state IN ('provisioning','running') AND source_operation_id=? AND instance=?;

-- name: SetSandboxTokenDigest :execrows
UPDATE sandboxes SET token_digest=sqlc.arg(token_digest) WHERE id=sqlc.arg(id) AND tenant=sqlc.arg(tenant) AND token_digest='';

-- name: GetSandboxTokenDigest :one
SELECT token_digest FROM sandboxes WHERE id=? AND tenant=?;

-- name: SetSandboxError :execrows
UPDATE sandboxes SET last_error=? WHERE id=? AND tenant=? AND source_operation_id=? AND instance=?;

-- name: PublishSandboxInstance :execrows
UPDATE sandboxes SET instance=? WHERE id=? AND tenant=? AND state='provisioning' AND source_operation_id=? AND vm_id=?;

-- name: TerminateLiveSandbox :execrows
UPDATE sandboxes SET state='terminated',operation_id=sqlc.narg(operation_id) WHERE id=sqlc.arg(id) AND tenant=sqlc.arg(tenant) AND state!='terminated' AND source_operation_id IS sqlc.narg(source_operation_id) AND instance=sqlc.arg(instance);

-- name: InsertSandboxSettings :execrows
UPDATE sandboxes SET settings=?,settings_generation=? WHERE id=? AND settings IS NULL;
-- name: GetSettings :one
SELECT CAST(settings_generation AS TEXT) AS generation,settings FROM sandboxes WHERE id=? AND settings IS NOT NULL;
-- name: ReplaceSettings :execrows
UPDATE sandboxes SET settings=?,settings_generation=? WHERE id=? AND settings_generation=?;

-- name: InsertFence :execrows
UPDATE sandboxes SET fence_operation_id=? WHERE id=? AND fence_operation_id IS NULL;

-- name: CountSandboxSettings :one
SELECT COUNT(*) FROM sandboxes WHERE settings IS NOT NULL AND id=sqlc.arg(sandbox_id);

-- name: GetSandbox :one
SELECT * FROM sandboxes WHERE id=? AND tenant=?;

-- name: SandboxOwner :one
SELECT tenant FROM sandboxes WHERE id=?;


-- name: UpsertFence :execrows
UPDATE sandboxes SET fence_operation_id=? WHERE id=?;

-- name: GetFence :one
SELECT CAST(fence_operation_id AS TEXT) AS operation_id FROM sandboxes WHERE id=? AND fence_operation_id IS NOT NULL;

-- name: ListSandboxIDs :many
SELECT id,tenant FROM sandboxes ORDER BY id;

-- name: ListCapabilitySubjects :many
SELECT tenant,id FROM sandboxes WHERE state<>'terminated' OR CAST(sqlc.arg(include_retired) AS BOOLEAN);

-- name: GetSandboxByTokenDigest :one
SELECT tenant,id,state FROM sandboxes WHERE token_digest=sqlc.arg(token_digest);

-- name: DeleteFence :execrows
UPDATE sandboxes SET fence_operation_id=NULL WHERE id=? AND fence_operation_id=?;

-- name: CountSleepHolder :one
-- A sandbox row names its sleep snapshot from the pause capture until the
-- release tombstone or the running publication retires that binding.
SELECT COUNT(*) FROM sandboxes WHERE id=sqlc.arg(sandbox_id) AND snapshot_id=sqlc.arg(snapshot_id) AND snapshot_id<>'';

-- name: CountVMOwnerHolders :one
-- The current VM responsibility is exactly one of: a sandbox that still owns
-- the VM, or the armed/pending cleanup step that took it over. Any other count
-- keeps the unknown state visible to the caller.
SELECT COUNT(*) FROM (
  SELECT 1 FROM sandboxes WHERE vm_id=sqlc.arg(vm_id) AND state<>'terminated'
  UNION ALL
  SELECT 1 FROM operation_steps WHERE cleanup_resource_kind='vm' AND cleanup_resource_id=sqlc.arg(vm_id) AND cleanup_status IN ('armed','pending')
);

-- name: CountSlotCostHolders :one
-- A sandbox or build slot belongs to its sandbox row while that row still runs,
-- provisions or sleeps, or to the live release/discard step that took the
-- sandbox's VM over. A terminated, unclaimed row holds nothing.
SELECT
  (SELECT COUNT(*) FROM sandboxes sb
     WHERE sb.id=sqlc.arg(sandbox_id) AND sb.tenant=sqlc.arg(tenant_id) AND sb.state<>'terminated')
  + (SELECT COUNT(*) FROM operation_steps c JOIN sandboxes s ON s.id=sqlc.arg(sandbox_id)
     WHERE c.action IN ('release','discard') AND c.cleanup_resource_kind='vm'
       AND s.vm_id<>'' AND c.cleanup_resource_id=s.vm_id
       AND c.cleanup_status IN ('armed','blocked','pending'));

-- name: CountSlotCostHolder :one
SELECT
  (SELECT COUNT(*) FROM sandboxes sb
     WHERE sb.id=sqlc.arg(sandbox_id) AND sb.tenant=sqlc.arg(tenant_id)
       AND ((sqlc.arg(holder_kind)='active_use' AND sqlc.arg(holder_id)='sandbox:'||sb.id AND sb.state IN ('provisioning','running'))
         OR (sqlc.arg(holder_kind)='active_use' AND sqlc.arg(holder_id)='sleep:'||sb.id AND sb.state='paused')))
  + (SELECT COUNT(*) FROM operation_steps c JOIN sandboxes s ON s.id=sqlc.arg(sandbox_id)
     WHERE sqlc.arg(holder_kind)='cleanup' AND sqlc.arg(holder_id)=c.operation_id||':'||c.step_key
       AND c.action IN ('release','discard') AND c.cleanup_resource_kind='vm'
       AND s.vm_id<>'' AND c.cleanup_resource_id=s.vm_id
       AND c.cleanup_status IN ('armed','blocked','pending'));

-- name: CountDiskCostHolders :one
-- A vm_disk charge belongs to the sandbox that still owns the VM of its
-- original resource step, or to the live release/discard step that took that VM
-- over. The resource step carries the key as its candidate or its own id.
SELECT
  (SELECT COUNT(*) FROM operation_steps g
     JOIN sandboxes s ON s.vm_id=g.candidate_resource_id AND s.state IN ('provisioning','running')
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key='resource')
  + (SELECT COUNT(*) FROM operation_steps g
     JOIN operation_steps c ON c.cleanup_resource_kind='vm' AND c.cleanup_resource_id=g.candidate_resource_id
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key='resource'
       AND c.operation_id<>g.operation_id AND c.action IN ('release','discard')
       AND c.cleanup_status IN ('armed','blocked','pending'));

-- name: CountDiskCostHolder :one
SELECT
  (SELECT COUNT(*) FROM operation_steps g
     JOIN sandboxes s ON s.vm_id=g.candidate_resource_id
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key='resource'
       AND sqlc.arg(holder_kind)='active_use' AND sqlc.arg(holder_id)='sandbox:'||s.id
       AND s.state IN ('provisioning','running'))
  + (SELECT COUNT(*) FROM operation_steps g
     JOIN operation_steps c ON c.cleanup_resource_kind='vm' AND c.cleanup_resource_id=g.candidate_resource_id
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key='resource'
       AND sqlc.arg(holder_kind)='cleanup' AND sqlc.arg(holder_id)=c.operation_id||':'||c.step_key
       AND c.operation_id<>g.operation_id AND c.action IN ('release','discard')
       AND c.cleanup_status IN ('armed','blocked','pending'));
