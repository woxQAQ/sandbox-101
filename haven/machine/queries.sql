-- name: GetNetworkPolicy :one
SELECT network_operation_id AS operation_id,network_instance AS instance,network_policy_hash AS policy_hash FROM vms WHERE deleted_at IS NULL AND id=sqlc.arg(vm_id) AND network_operation_id IS NOT NULL;

-- name: UpsertNetworkPolicy :execrows
UPDATE vms SET network_instance=sqlc.arg(instance),network_operation_id=sqlc.arg(operation_id),network_policy_hash=sqlc.narg(policy_hash),network_retirement_step=CASE WHEN sqlc.narg(policy_hash) IS NOT NULL THEN 'direct_retirement' END
WHERE deleted_at IS NULL AND id=sqlc.arg(vm_id);

-- name: DeleteNetworkPolicy :execrows
UPDATE vms SET network_instance='',network_operation_id=NULL,network_policy_hash=NULL,network_retirement_step=NULL
WHERE deleted_at IS NULL AND id=? AND network_instance=? AND network_operation_id=?;

-- name: DeleteMatchingNetworkPolicy :execrows
UPDATE vms SET network_instance='',network_operation_id=NULL,network_policy_hash=NULL,network_retirement_step=NULL
WHERE deleted_at IS NULL AND id=sqlc.arg(vm_id) AND network_instance=sqlc.arg(instance) AND network_operation_id=sqlc.arg(operation_id) AND network_policy_hash IS sqlc.narg(policy_hash);

-- name: CreateCandidate :execrows
INSERT INTO vms(id,slot,current_instance,state,operation_id,generation_operation_id,directory,resource_hash,host_bytes,host_memory_mib,host_vcpus) VALUES(?,?,'','creating',?,?,?,?,?,?,?);

-- name: ListSlots :many
SELECT slot FROM vms WHERE deleted_at IS NULL ORDER BY slot;

-- name: CountCurrent :one
SELECT COUNT(*) FROM vms WHERE deleted_at IS NULL AND id=?;

-- name: ListCurrentBodies :many
SELECT id,directory FROM vms WHERE deleted_at IS NULL ORDER BY id;

-- name: RecordCreatedInstance :execrows
UPDATE vms SET state='created',current_instance=? WHERE deleted_at IS NULL AND id=? AND operation_id=?;

-- name: RecordStopped :execrows
UPDATE vms SET state='stopped',verified=1,agent_ready=0,observation_hash=NULL WHERE deleted_at IS NULL AND id=? AND current_instance=? AND operation_id=?;

-- name: CompleteStop :execrows
UPDATE vms SET state='stopped',operation_id=NULL,verified=1,agent_ready=0,observation_hash=NULL WHERE deleted_at IS NULL AND id=? AND operation_id=? AND current_instance=?;

-- name: CompleteStart :execrows
UPDATE vms SET state='running',operation_id=NULL,verified=1,agent_ready=1,observation_hash=? WHERE deleted_at IS NULL AND id=? AND operation_id=? AND current_instance=? AND state='created';

-- name: ClaimForDeletion :execrows
UPDATE vms SET operation_id=sqlc.arg('owner'),deleting=1
WHERE deleted_at IS NULL AND id=sqlc.arg('id') AND current_instance=sqlc.arg('instance') AND operation_id IS NULL;

-- name: ClaimRestoreGeneration :execrows
UPDATE vms SET operation_id=sqlc.arg(owner),generation_operation_id=sqlc.arg(generation_operation_id),directory=sqlc.arg(directory),resource_hash=sqlc.arg(resource_hash),verified=0,agent_ready=0,deleting=0,observation_hash=NULL
WHERE deleted_at IS NULL AND id=sqlc.arg('id') AND operation_id IS NULL AND current_instance=sqlc.arg('instance') AND state='stopped';

-- name: TransferOwnership :execrows
UPDATE vms SET operation_id=sqlc.arg('next_owner'),deleting=1
WHERE deleted_at IS NULL AND id=sqlc.arg('id') AND operation_id=sqlc.arg('previous_owner') AND current_instance=sqlc.arg('instance');

-- name: DeleteStopped :execrows
UPDATE vms SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND id=? AND operation_id=? AND current_instance=? AND state='stopped';

-- name: InsertGeneration :execrows
INSERT INTO vm_generations(vm_id,operation_id,step_key,instance,resource_hash) VALUES(?,?,'resource',?,?);

-- name: PublishInstanceObservation :execrows
UPDATE vm_generations SET observation_hash=? WHERE deleted_at IS NULL AND instance=? AND vm_id=? AND operation_id=? AND resource_hash=? AND observation_hash IS NULL;

-- name: ListVersionIDs :many
SELECT operation_id FROM vm_generations WHERE deleted_at IS NULL ORDER BY operation_id;

-- name: CountInstances :one
SELECT COUNT(*) FROM vm_generations WHERE deleted_at IS NULL AND vm_id=?;

-- name: CountVersions :one
SELECT COUNT(*) FROM vm_generations WHERE deleted_at IS NULL AND vm_id=?;

-- name: DeleteVersion :execrows
UPDATE vm_generations SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND vm_id=? AND operation_id=? AND step_key=? AND instance=?;

-- name: RecordVersionDisk :execrows
UPDATE vm_generations SET disk_device=?,disk_inode=?,disk_mode=?
WHERE deleted_at IS NULL AND vm_id=? AND operation_id=? AND step_key='resource' AND instance=? AND resource_hash=? AND disk_device IS NULL;

-- name: ClaimStopped :execrows
UPDATE vms SET operation_id=sqlc.arg('owner')
WHERE deleted_at IS NULL AND id=sqlc.arg('id') AND operation_id IS NULL AND state='stopped' AND current_instance=sqlc.arg('instance');

-- name: ReleaseStoppedOwnership :execrows
UPDATE vms SET operation_id=NULL WHERE deleted_at IS NULL AND id=? AND current_instance=? AND operation_id=? AND state='stopped';

-- name: ClaimRunning :execrows
UPDATE vms SET operation_id=sqlc.arg('owner')
WHERE deleted_at IS NULL AND id=sqlc.arg('id') AND current_instance=sqlc.arg('instance') AND operation_id IS NULL AND state='running';

-- name: ReleaseOwnership :execrows
UPDATE vms SET operation_id=NULL WHERE deleted_at IS NULL AND id=? AND current_instance=? AND operation_id=?;

-- name: GetCurrent :one
SELECT sqlc.embed(v),s.input,s.input_hash,s.progress FROM vms v LEFT JOIN operation_steps s ON s.operation_id=v.generation_operation_id AND s.step_key='resource' WHERE v.deleted_at IS NULL AND v.id=?;

-- name: GetInstance :one
SELECT resource_hash,observation_hash FROM vm_generations WHERE deleted_at IS NULL AND instance = ? AND vm_id = ? AND operation_id = ?;

-- name: GetVersion :one
SELECT instance,resource_hash,disk_device,disk_inode,disk_mode FROM vm_generations WHERE deleted_at IS NULL AND vm_id = ? AND operation_id = ? AND step_key = ?;

-- name: InsertSourceLease :execrows
INSERT INTO snapshot_source_leases(snapshot_id,operation_id,step_key) VALUES(?,?,?);

-- name: DeleteSourceLease :execrows
UPDATE snapshot_source_leases SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND snapshot_id=? AND operation_id=? AND step_key=?;

-- name: CountStepLease :one
SELECT COUNT(*) FROM snapshot_source_leases WHERE deleted_at IS NULL AND operation_id=? AND step_key=?;

-- name: CountSourceLease :one
SELECT COUNT(*) FROM snapshot_source_leases WHERE deleted_at IS NULL AND snapshot_id=? AND operation_id=? AND step_key=?;

-- name: ListSourceLeases :many
SELECT snapshot_id,operation_id,step_key FROM snapshot_source_leases WHERE deleted_at IS NULL ORDER BY operation_id;

-- name: InsertBacking :execrows
UPDATE vm_generations SET memory_path=sqlc.arg(path),memory_digest=sqlc.arg(file_digest),source_snapshot_id=sqlc.arg(source_snapshot_id)
WHERE deleted_at IS NULL AND vm_id=sqlc.arg(vm_id) AND operation_id=sqlc.arg(operation_id) AND step_key='resource' AND memory_path='';

-- name: DeleteBacking :execrows
UPDATE vm_generations SET memory_path='',memory_digest='',source_snapshot_id=''
WHERE deleted_at IS NULL AND memory_path=? AND vm_id=? AND memory_digest=?;

-- name: CountBacking :one
SELECT COUNT(*) FROM vm_generations WHERE deleted_at IS NULL AND memory_path=?;

-- name: CountVMBackings :one
SELECT COUNT(*) FROM vm_generations WHERE deleted_at IS NULL AND vm_id=? AND memory_path<>'';

-- name: CountMatchingBacking :one
SELECT COUNT(*) FROM vm_generations WHERE deleted_at IS NULL AND memory_path=? AND vm_id=? AND memory_digest=?;

-- name: ListBackingPaths :many
SELECT memory_path AS path FROM vm_generations WHERE deleted_at IS NULL AND memory_path<>'' ORDER BY memory_path;

-- name: GetSnapshotRecordHash :one
SELECT record_hash FROM snapshots WHERE deleted_at IS NULL AND id=? AND tenant_id=? AND capture_operation_id=?;

-- name: CountSnapshotPublication :one
SELECT COUNT(*) FROM snapshots WHERE deleted_at IS NULL AND id=? AND published=1;

-- name: CountSnapshotRecordProof :one
SELECT COUNT(*) FROM snapshots WHERE deleted_at IS NULL AND id=? AND tenant_id=? AND capture_operation_id=? AND record_hash=?;

-- name: InsertSnapshot :execrows
INSERT INTO snapshots(id,source_vm_id,tenant_id,capture_operation_id,source_instance,directory,published,deleting,host_bytes) VALUES(?,?,?,?,?,?,0,0,?);

-- name: RecordCapturePublication :execrows
UPDATE snapshots SET manifest_hash=?,record_hash=? WHERE deleted_at IS NULL AND id=? AND source_vm_id=? AND capture_operation_id=? AND tenant_id=? AND source_instance=? AND directory=? AND published=0 AND manifest_hash IS NULL AND deleting=0;

-- name: PublishSnapshot :execrows
UPDATE snapshots SET published=1 WHERE deleted_at IS NULL AND id=? AND tenant_id=? AND published=0 AND manifest_hash IS NOT NULL AND deleting=0;

-- name: UnpublishSnapshot :execrows
UPDATE snapshots SET published=0 WHERE deleted_at IS NULL AND id=? AND tenant_id=? AND published=1 AND deleting=0;

-- name: CountPublishedSnapshot :one
SELECT COUNT(*) FROM snapshots WHERE deleted_at IS NULL AND id=? AND tenant_id=? AND published=1;

-- name: MarkFailedDeleting :execrows
UPDATE snapshots SET deleting=1 WHERE deleted_at IS NULL AND id=? AND published=0 AND deleting=0;

-- name: MarkCaptureDeleting :execrows
UPDATE snapshots SET deleting=1 WHERE deleted_at IS NULL AND id=? AND published=0 AND deleting=0 AND capture_operation_id=? AND tenant_id=? AND source_vm_id=? AND source_instance=? AND directory=? AND manifest_hash=?;

-- name: DeleteSnapshot :execrows
UPDATE snapshots SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND id=sqlc.arg(id) AND deleting=1 AND capture_operation_id=sqlc.arg(capture_operation_id) AND tenant_id=sqlc.arg(tenant_id) AND source_vm_id=sqlc.arg(source_vm_id) AND source_instance=sqlc.arg(source_instance) AND directory=sqlc.arg(directory) AND manifest_hash IS sqlc.narg(manifest_hash);

-- name: GetTenantSnapshotWithOwner :one
SELECT * FROM snapshots WHERE deleted_at IS NULL AND id=? AND tenant_id=?;

-- name: GetCapture :one
SELECT * FROM snapshots WHERE deleted_at IS NULL AND id=? AND source_vm_id=?;

-- name: ListSnapshots :many
SELECT * FROM snapshots WHERE deleted_at IS NULL ORDER BY id;

-- name: GetPublishedBody :one
SELECT * FROM snapshots WHERE deleted_at IS NULL AND id=? AND deleting=? AND source_vm_id=?;

-- name: CountSnapshot :one
SELECT COUNT(*) FROM snapshots WHERE deleted_at IS NULL AND id=?;

-- name: GetSnapshot :one
SELECT * FROM snapshots WHERE deleted_at IS NULL AND id=?;

-- name: CountCaptureOwner :one
SELECT COUNT(*) FROM snapshots WHERE id=? AND tenant_id=? AND capture_operation_id=? AND source_kind='capture';

-- name: CountSnapshotSourceLeases :one
SELECT COUNT(*) FROM snapshot_source_leases WHERE deleted_at IS NULL AND snapshot_id=?;

-- name: CountVMHostCharge :one
-- The live VM row owns the logical runtime budget; a release or discard can
-- only proceed while that exact frozen bound is still the row's record.
SELECT COUNT(*) FROM vms WHERE deleted_at IS NULL AND id=sqlc.arg(vm_id) AND host_bytes=sqlc.arg(host_bytes) AND host_memory_mib=sqlc.arg(host_memory_mib) AND host_vcpus=sqlc.arg(host_vcpus);

-- name: CountSnapshotHostCharge :one
-- The publication row owns its capture peak until the row itself is retired.
SELECT COUNT(*) FROM snapshots WHERE deleted_at IS NULL AND id=sqlc.arg(snapshot_id) AND host_bytes=sqlc.arg(host_bytes);

-- name: CountStepImageHolder :one
-- One step keeps one image publication alive while its row exists; the typed
-- digest is compared with the same frozen identity the step was admitted from.
SELECT COUNT(*) FROM operation_steps WHERE operation_id=sqlc.arg(operation_id) AND image_digest=sqlc.arg(image_digest) AND image_digest<>'';

-- name: CountVMImageHolder :one
-- A VM keeps its current generation's image alive; the current generation is
-- the row its ownership row points at, so exactly one row can answer.
SELECT COUNT(*) FROM vms v
JOIN operation_steps s ON s.operation_id=v.generation_operation_id AND s.step_key='resource'
WHERE v.deleted_at IS NULL AND v.id=sqlc.arg(vm_id) AND s.image_digest=sqlc.arg(image_digest) AND s.image_digest<>'';

-- name: CountSnapshotImageHolder :one
-- A completed snapshot publication keeps its capture's image alive.
SELECT COUNT(*) FROM snapshots sn
JOIN operation_steps c ON c.operation_id=sn.capture_operation_id AND c.step_key='capture'
WHERE sn.deleted_at IS NULL AND sn.id=sqlc.arg(snapshot_id) AND sn.manifest_hash IS NOT NULL AND c.image_digest=sqlc.arg(image_digest) AND c.image_digest<>'';

-- name: CountVMOwnerHolders :one
-- The current VM responsibility is exactly one of: a sandbox that still owns
-- the VM, or the armed/pending cleanup step that took it over. Any other count
-- keeps the unknown state visible to the caller.
SELECT COUNT(*) FROM (
  SELECT 1 FROM sandboxes WHERE vm_id=sqlc.arg(vm_id) AND state<>'terminated'
  UNION ALL
  SELECT 1 FROM operation_steps WHERE cleanup_resource_kind='vm' AND cleanup_resource_id=sqlc.arg(vm_id) AND cleanup_status IN ('armed','pending')
);

-- name: ListVMCaptureSteps :many
-- A capture still uses its source VM until its own raw-output cleanup is done;
-- discard, raw cleanup and release all converge on that step column.
SELECT operation_id FROM operation_steps WHERE step_key='capture' AND source_vm_id=sqlc.arg(vm_id) AND source_vm_id<>'' AND (cleanup_status IS NULL OR cleanup_status<>'done') ORDER BY rowid;

-- name: CountSnapshotHolders :one
-- Every durable holder of one snapshot identity: the publication it retains,
-- the deletion step that took it over, memory backings, active source leases
-- and paused sandboxes that sleep on it.
SELECT COUNT(*) FROM (
  SELECT 1 FROM snapshots WHERE snapshots.deleted_at IS NULL AND snapshots.id=sqlc.arg(snapshot_id) AND snapshots.manifest_hash IS NOT NULL AND snapshots.deleting=0
  UNION ALL
  SELECT 1 FROM operation_steps WHERE action='snapshot_delete' AND cleanup_resource_kind='snapshot' AND cleanup_resource_id=sqlc.arg(snapshot_id) AND cleanup_status IN ('armed','blocked','pending','transferred')
  UNION ALL
  SELECT 1 FROM vm_generations WHERE deleted_at IS NULL AND source_snapshot_id=sqlc.arg(snapshot_id) AND memory_path<>''
  UNION ALL
  SELECT 1 FROM snapshot_source_leases WHERE deleted_at IS NULL AND snapshot_id=sqlc.arg(snapshot_id)
  UNION ALL
  SELECT 1 FROM sandboxes WHERE state='paused' AND snapshot_id=sqlc.arg(snapshot_id)
);

-- name: ListSnapshotBackingHolders :many
SELECT operation_id FROM vm_generations WHERE deleted_at IS NULL AND memory_path<>'' AND source_snapshot_id=sqlc.arg(snapshot_id) ORDER BY operation_id;

-- name: CountSnapshotPublicationHolder :one
-- The snapshot row itself retains the publication until an admitted deletion
-- moves it to the cleanup step.
SELECT COUNT(*) FROM snapshots WHERE deleted_at IS NULL AND id=sqlc.arg(snapshot_id) AND manifest_hash IS NOT NULL AND deleting=0;

-- name: CountSnapshotDeletionHolder :one
-- The admitted snapshot deletion step owns the snapshot once the publication
-- row is marked deleting; retained fees keep the same step until they retire.
SELECT COUNT(*) FROM operation_steps WHERE action='snapshot_delete' AND cleanup_resource_kind='snapshot' AND cleanup_resource_id=sqlc.arg(snapshot_id) AND cleanup_status IN ('armed','blocked','pending','transferred');

-- name: CountVMSourceCaptureStep :one
SELECT COUNT(*) FROM operation_steps WHERE step_key='capture' AND source_vm_id=sqlc.arg(vm_id) AND operation_id=sqlc.arg(operation_id) AND (cleanup_status IS NULL OR cleanup_status<>'done');

-- name: CountSnapshotBackingHolder :one
SELECT COUNT(*) FROM vm_generations WHERE deleted_at IS NULL AND memory_path<>'' AND source_snapshot_id=sqlc.arg(snapshot_id) AND operation_id=sqlc.arg(operation_id);

-- name: CountGenerationHolder :one
SELECT COUNT(*) FROM vm_generations WHERE deleted_at IS NULL AND vm_id=sqlc.arg(vm_id) AND operation_id=sqlc.arg(operation_id) AND step_key='resource';

-- name: CountSnapshotLiveHolders :one
-- Holders of one snapshot identity other than its own catalog row: admitted
-- deletions, memory backings and paused sandboxes that sleep on it.
SELECT COUNT(*) FROM (
  SELECT 1 FROM operation_steps WHERE action='snapshot_delete' AND cleanup_resource_kind='snapshot' AND cleanup_resource_id=sqlc.arg(snapshot_id) AND cleanup_status IN ('armed','blocked','pending','transferred')
  UNION ALL
  SELECT 1 FROM vm_generations WHERE deleted_at IS NULL AND source_snapshot_id=sqlc.arg(snapshot_id) AND memory_path<>''
  UNION ALL
  SELECT 1 FROM sandboxes WHERE state='paused' AND snapshot_id=sqlc.arg(snapshot_id)
);

-- Cost custody. A charged row is only retired after the caller proves who
-- holds it; every holder below is a concrete business row or operation step,
-- never an entry in a separate dependency registry. Holder identities keep the
-- shape recorded by the retired registry: `sandbox:<id>`, `sleep:<id>`,
-- `checkpoint:<snapshot>`, `backing:<holder>`, `<operation>:<step>`.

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

-- name: CountPendingStorageCostHolders :one
-- A pending_storage charge belongs to the step whose frozen budget created it
-- until that step's own cleanup is handed over, and then to the exact cleanup
-- step that continued it: discard for a resource step, capture_discard for a
-- capture step. A bare forecast (`:<step>_group`) has no successor.
SELECT
  (SELECT COUNT(*) FROM operation_steps g
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key=sqlc.arg(step_key)
       AND (g.cleanup_status IS NULL OR g.cleanup_status IN ('armed','blocked','pending')))
  + (SELECT COUNT(*) FROM operation_steps g
     JOIN operation_steps c ON c.operation_id<>g.operation_id
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key=sqlc.arg(step_key)
       AND c.cleanup_status IN ('armed','blocked','pending')
       AND ((g.step_key='resource' AND c.action='discard' AND c.cleanup_resource_kind='vm' AND c.cleanup_resource_id=g.candidate_resource_id)
         OR (g.step_key='capture' AND c.action='capture_discard' AND c.cleanup_resource_kind='snapshot' AND c.cleanup_resource_id=g.candidate_resource_id)));

-- name: CountPendingStorageCostHolder :one
SELECT
  (SELECT COUNT(*) FROM operation_steps g
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key=sqlc.arg(step_key)
       AND sqlc.arg(holder_kind)='engine_dependency'
       AND sqlc.arg(holder_id)=g.operation_id||':'||g.step_key
       AND (g.cleanup_status IS NULL OR g.cleanup_status IN ('armed','blocked','pending')))
  + (SELECT COUNT(*) FROM operation_steps g
     JOIN operation_steps c ON c.operation_id<>g.operation_id
     WHERE g.operation_id=sqlc.arg(source_operation_id) AND g.step_key=sqlc.arg(step_key)
       AND sqlc.arg(holder_kind)='cleanup' AND sqlc.arg(holder_id)=c.operation_id||':'||c.step_key
       AND c.cleanup_status IN ('armed','blocked','pending')
       AND ((g.step_key='resource' AND c.action='discard' AND c.cleanup_resource_kind='vm' AND c.cleanup_resource_id=g.candidate_resource_id)
         OR (g.step_key='capture' AND c.action='capture_discard' AND c.cleanup_resource_kind='snapshot' AND c.cleanup_resource_id=g.candidate_resource_id)));

-- name: CountSnapshotCostHolders :one
-- A snapshot charge belongs to its publication or admitted deletion step, to
-- every generation whose memory backing still reads it, to every source lease
-- and to every sandbox that still names it as its sleep source.
SELECT COUNT(*) FROM (
  SELECT 1 FROM snapshots WHERE snapshots.deleted_at IS NULL AND snapshots.id=sqlc.arg(snapshot_id) AND snapshots.manifest_hash IS NOT NULL AND snapshots.deleting=0
  UNION ALL
  SELECT 1 FROM operation_steps WHERE action='snapshot_delete' AND cleanup_resource_kind='snapshot' AND cleanup_resource_id=sqlc.arg(snapshot_id) AND cleanup_status IN ('armed','blocked','pending','transferred')
  UNION ALL
  SELECT 1 FROM vm_generations WHERE deleted_at IS NULL AND source_snapshot_id=sqlc.arg(snapshot_id) AND memory_path<>''
  UNION ALL
  SELECT 1 FROM snapshot_source_leases WHERE deleted_at IS NULL AND snapshot_id=sqlc.arg(snapshot_id)
  UNION ALL
  SELECT 1 FROM sandboxes WHERE snapshot_id=sqlc.arg(snapshot_id) AND snapshot_id<>''
);

-- name: CountSnapshotCostHolder :one
SELECT COUNT(*) FROM (
  SELECT 1 FROM snapshots WHERE snapshots.deleted_at IS NULL AND snapshots.id=sqlc.arg(snapshot_id) AND snapshots.manifest_hash IS NOT NULL AND snapshots.deleting=0
    AND sqlc.arg(holder_kind)='active_use' AND sqlc.arg(holder_id)='checkpoint:'||snapshots.id
  UNION ALL
  SELECT 1 FROM operation_steps WHERE action='snapshot_delete' AND cleanup_resource_kind='snapshot' AND cleanup_resource_id=sqlc.arg(snapshot_id) AND cleanup_status IN ('armed','blocked','pending','transferred')
    AND sqlc.arg(holder_kind)='cleanup' AND sqlc.arg(holder_id)=operation_id||':'||step_key
  UNION ALL
  SELECT 1 FROM vm_generations WHERE deleted_at IS NULL AND source_snapshot_id=sqlc.arg(snapshot_id) AND memory_path<>''
    AND sqlc.arg(holder_kind)='active_use' AND (sqlc.arg(holder_id)='backing:'||vm_id OR sqlc.arg(holder_id)='backing:'||operation_id)
  UNION ALL
  SELECT 1 FROM snapshot_source_leases WHERE deleted_at IS NULL AND snapshot_id=sqlc.arg(snapshot_id)
    AND sqlc.arg(holder_kind)='engine_dependency' AND sqlc.arg(holder_id)=operation_id||':'||step_key
  UNION ALL
  SELECT 1 FROM sandboxes WHERE snapshot_id=sqlc.arg(snapshot_id) AND snapshot_id<>''
    AND sqlc.arg(holder_kind)='active_use' AND sqlc.arg(holder_id)='sleep:'||id
);
