CREATE TABLE operations (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	scope_kind TEXT NOT NULL CHECK(scope_kind IN ('tenant','node')),
	scope_id TEXT NOT NULL CHECK((scope_kind='tenant') = (scope_id<>'')),
	idem_key TEXT NOT NULL CHECK(idem_key<>''),
	action TEXT NOT NULL CHECK(action<>''),
	command_action TEXT NOT NULL DEFAULT '',
	request_kind TEXT NOT NULL CHECK(request_kind IN ('command','resource','resource_command','image_import','gc')),
	status TEXT NOT NULL CHECK(status IN ('pending','running','succeeded','failed')),
	caller_role TEXT NOT NULL DEFAULT '' CHECK(caller_role IN ('','root','tenant','sandbox')),
	publishable INTEGER NOT NULL DEFAULT 0 CHECK(publishable IN (0,1)),
	request BLOB,
	result BLOB,
	publication BLOB,
	created_at TEXT NOT NULL CHECK(created_at<>''),
	finished_at TEXT NOT NULL,
	CHECK((status IN ('succeeded','failed')) = (finished_at<>'')),
	UNIQUE(scope_kind,scope_id,idem_key)
);
CREATE INDEX operations_by_command_action ON operations(command_action) WHERE command_action<>'';

CREATE TABLE operation_steps (
	operation_id TEXT NOT NULL REFERENCES operations(id),
	step_key TEXT NOT NULL CHECK(step_key<>''),
	action TEXT NOT NULL CHECK(action<>''),
	input_hash TEXT NOT NULL,
	input BLOB,
	candidate_resource_id TEXT NOT NULL CHECK((action='gc') = (candidate_resource_id='')),
	expected_instance TEXT NOT NULL,
	-- image_digest denormalizes the frozen image identity of a step that keeps
	-- the publication alive (resource, supply, supply_cleanup, fork, capture,
	-- discard). Loaders compare it with the immutable input so it stays a
	-- checked copy rather than a second registry.
	image_digest TEXT NOT NULL DEFAULT '',
	-- source_vm_id is the frozen source VM of a capture step. It outlives the
	-- captured generation and lets holders be enumerated without a generic
	-- reference row.
	source_vm_id TEXT NOT NULL DEFAULT '',
	-- source_operation_id anchors a claim step to the operation it continues
	-- (warm_claim to its refill). It is the only warm ownership anchor.
	source_operation_id TEXT NOT NULL DEFAULT '',
	-- host_bytes/host_memory_mib/host_vcpus freeze the host upper bound of the
	-- step's own unlanded effect (a restore copy peak or a fork batch forecast).
	-- They are a checked copy of the bound the step's immutable input was
	-- admitted with, and they are only charged while the step is unfinished,
	-- while a generation it created is still retained, or while a failed
	-- attempt still owns its live candidate. A landed effect shrinks the
	-- owning resource row, never this bound, so unknown results keep the full
	-- upper bound.
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	host_memory_mib INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_memory_mib)='integer' AND host_memory_mib>=0),
	host_vcpus INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_vcpus)='integer' AND host_vcpus>=0),
	status TEXT NOT NULL CHECK(status IN ('pending','running','succeeded','failed')),
	version INTEGER NOT NULL DEFAULT 1 CHECK(typeof(version)='integer' AND version>=1),
	attempts INTEGER NOT NULL DEFAULT 0 CHECK(typeof(attempts)='integer' AND attempts>=0),
	next_retry_at TEXT NOT NULL DEFAULT '',
	phase TEXT,
	progress BLOB,
	completed_at TEXT NOT NULL DEFAULT '',
	result_snapshot_id TEXT NOT NULL DEFAULT '',
	receipts_hash TEXT,
	retired_by TEXT REFERENCES operations(id),
	step_error TEXT NOT NULL DEFAULT '',
	child_operation_id TEXT REFERENCES operations(id) DEFERRABLE INITIALLY DEFERRED,
	child_kind TEXT,
	cleanup_id TEXT NOT NULL DEFAULT '',
	cleanup_resource_kind TEXT NOT NULL DEFAULT '',
	cleanup_resource_id TEXT NOT NULL DEFAULT '',
	cleanup_status TEXT CHECK(cleanup_status IN ('armed','blocked','pending','retained','transferred','done')),
	cleanup_witness_hash TEXT NOT NULL DEFAULT '',
	PRIMARY KEY(operation_id,step_key),
	CHECK((source_vm_id='') OR (action='snapshot')),
	CHECK((action='resource_link') = (child_operation_id IS NOT NULL)),
	CHECK((child_operation_id IS NULL) = (child_kind IS NULL)),
	CHECK((cleanup_id='') = (cleanup_status IS NULL)),
	CHECK(cleanup_status IS NULL OR (cleanup_resource_kind<>'' AND cleanup_resource_id<>'' AND cleanup_witness_hash<>''))
);

CREATE INDEX unfinished_steps_by_operation ON operation_steps(operation_id) WHERE status IN ('pending','running');
CREATE INDEX link_steps_by_child ON operation_steps(child_operation_id) WHERE action='resource_link';
CREATE UNIQUE INDEX current_cleanup_id ON operation_steps(cleanup_id) WHERE cleanup_id<>'';
CREATE INDEX cleanup_steps_by_resource ON operation_steps(cleanup_resource_kind,cleanup_resource_id,cleanup_status);
CREATE INDEX capture_steps_by_source_vm ON operation_steps(source_vm_id) WHERE source_vm_id<>'';
CREATE INDEX steps_by_image ON operation_steps(image_digest) WHERE image_digest<>'';
CREATE INDEX claim_steps_by_source ON operation_steps(source_operation_id) WHERE source_operation_id<>'';
CREATE UNIQUE INDEX active_image_collector ON operation_steps(cleanup_resource_kind,cleanup_resource_id)
WHERE cleanup_status='pending' AND cleanup_resource_kind IN ('import_work','image_cache');
CREATE UNIQUE INDEX active_supply_collector ON operation_steps(cleanup_resource_id)
WHERE cleanup_status='pending' AND cleanup_resource_kind='supply_cleanup';
CREATE INDEX steps_by_key_action_status ON operation_steps(step_key,action,status);
CREATE INDEX steps_with_host_charge ON operation_steps(operation_id,step_key)
WHERE host_bytes>0 OR host_memory_mib>0 OR host_vcpus>0;


CREATE TABLE tenants (
	id TEXT PRIMARY KEY NOT NULL,
	token_hash TEXT NOT NULL UNIQUE,
	max_sandboxes INTEGER NOT NULL CHECK(typeof(max_sandboxes)='integer' AND max_sandboxes>=0),
	max_storage_mib INTEGER NOT NULL CHECK(typeof(max_storage_mib)='integer' AND max_storage_mib>=0)
);

CREATE TABLE sandboxes (
	id TEXT PRIMARY KEY NOT NULL,
	tenant TEXT NOT NULL,
	state TEXT NOT NULL CHECK(state IN ('provisioning','running','paused','terminated')),
	image TEXT NOT NULL,
	vcpus INTEGER NOT NULL,
	memory_mib INTEGER NOT NULL,
	disk_mib INTEGER NOT NULL,
	creation_epoch TEXT NOT NULL,
	created_at TEXT NOT NULL,
	provision_source TEXT NOT NULL,
	last_error TEXT NOT NULL,
	operation_id TEXT REFERENCES operations(id) DEFERRABLE INITIALLY DEFERRED,
	vm_id TEXT NOT NULL,
	instance TEXT NOT NULL,
	snapshot_id TEXT NOT NULL,
	source_operation_id TEXT REFERENCES operations(id) DEFERRABLE INITIALLY DEFERRED,
	slot_operation_id TEXT REFERENCES operations(id) DEFERRABLE INITIALLY DEFERRED,
	slot_input_hash TEXT,
	token_digest TEXT NOT NULL DEFAULT '',
	settings BLOB,
	settings_generation TEXT REFERENCES operations(id) DEFERRABLE INITIALLY DEFERRED,
	fence_operation_id TEXT REFERENCES operations(id) DEFERRABLE INITIALLY DEFERRED,
	CHECK((slot_operation_id IS NULL)=(slot_input_hash IS NULL)),
	CHECK((settings IS NULL) = (settings_generation IS NULL))
);

CREATE UNIQUE INDEX sandbox_token_digests
ON sandboxes(token_digest)
WHERE token_digest<>'';
CREATE INDEX sandboxes_by_vm ON sandboxes(vm_id) WHERE vm_id<>'';
CREATE INDEX sandboxes_by_snapshot ON sandboxes(snapshot_id) WHERE snapshot_id<>'';
CREATE INDEX sandboxes_by_tenant_state ON sandboxes(tenant,state);

-- A completed refill owns its clone until a warm claim or cleanup takes custody.
-- All warm occupancy, GC and recovery reads select from this same relation.
CREATE VIEW unclaimed_warm_members AS
SELECT refill.operation_id AS refill_operation_id, refill.candidate_resource_id AS pool_key,
       link.candidate_resource_id AS vm_id
FROM operation_steps AS refill
JOIN operation_steps AS link ON link.operation_id = refill.operation_id
  AND link.step_key = 'link:clone' AND link.action = 'resource_link' AND link.status = 'succeeded'
WHERE refill.step_key = 'supply' AND refill.action = 'refill' AND refill.status = 'succeeded'
  AND EXISTS (SELECT 1 FROM sandboxes AS sb
              WHERE sb.vm_id = link.candidate_resource_id AND sb.state = 'provisioning')
  AND NOT EXISTS (SELECT 1 FROM operation_steps AS claim
                  WHERE claim.step_key = 'warm_claim' AND claim.source_operation_id = refill.operation_id)
  AND NOT EXISTS (SELECT 1 FROM operation_steps AS cleanup
                  WHERE cleanup.cleanup_resource_kind = 'supply_cleanup'
                    AND cleanup.cleanup_resource_id = link.candidate_resource_id
                    AND cleanup.cleanup_status IN ('armed','pending','blocked','transferred'));

CREATE TABLE vms (
	id TEXT NOT NULL UNIQUE,
	slot INTEGER NOT NULL CHECK(slot>=0),
	current_instance TEXT NOT NULL,
	state TEXT NOT NULL CHECK(state IN ('creating','created','running','stopped')),
	operation_id TEXT REFERENCES operations(id),
	generation_operation_id TEXT NOT NULL REFERENCES operations(id),
	directory TEXT NOT NULL,
	resource_hash TEXT NOT NULL,
	-- The logical VM runtime budget is charged once per live row and covers
	-- every retained generation. host_bytes is the frozen start spec's runtime
	-- allocation, host_memory_mib adds the runtime margin, host_vcpus is the
	-- shape's vCPU count; loaders recheck them against the frozen resource step.
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	host_memory_mib INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_memory_mib)='integer' AND host_memory_mib>=0),
	host_vcpus INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_vcpus)='integer' AND host_vcpus>=0),
	verified INTEGER NOT NULL DEFAULT 0 CHECK(verified IN (0,1)),
	agent_ready INTEGER NOT NULL DEFAULT 0 CHECK(agent_ready IN (0,1)),
	deleting INTEGER NOT NULL DEFAULT 0 CHECK(deleting IN (0,1)),
	observation_hash TEXT,
	network_instance TEXT NOT NULL DEFAULT '',
	network_operation_id TEXT REFERENCES operations(id),
	network_policy_hash TEXT,
	network_retirement_step TEXT CHECK(network_retirement_step='direct_retirement'),
	CHECK((network_operation_id IS NULL) = (network_instance='')),
	CHECK((network_policy_hash IS NULL) = (network_retirement_step IS NULL))
);
CREATE UNIQUE INDEX vm_slots ON vms(slot);

-- vm_generations merges the former instances, resource_versions and
-- vm_memory_backings rows: one active row per original resource step fixes the
-- execution instance, birth observation, disk proof and the optional
-- memory-ranges backing, together with the restore source snapshot for
-- reverse dependency lookups.
CREATE TABLE vm_generations (
	vm_id TEXT NOT NULL,
	operation_id TEXT NOT NULL,
	step_key TEXT NOT NULL,
	instance TEXT NOT NULL CHECK(instance<>''),
	resource_hash TEXT NOT NULL,
	observation_hash TEXT,
	disk_device INTEGER,
	disk_inode INTEGER,
	disk_mode INTEGER,
	memory_path TEXT NOT NULL DEFAULT '',
	memory_digest TEXT NOT NULL DEFAULT '',
	source_snapshot_id TEXT NOT NULL DEFAULT '',
	CHECK((disk_device IS NULL)=(disk_inode IS NULL) AND (disk_device IS NULL)=(disk_mode IS NULL)),
	CHECK((memory_path='') = (memory_digest='')),
	CHECK((memory_path='') OR (source_snapshot_id<>'')),
	PRIMARY KEY(operation_id,step_key),
	FOREIGN KEY(operation_id,step_key) REFERENCES operation_steps(operation_id,step_key)
);

CREATE UNIQUE INDEX generation_instances ON vm_generations(instance);

CREATE UNIQUE INDEX memory_backings ON vm_generations(memory_path) WHERE memory_path<>'';

CREATE INDEX generations_by_vm ON vm_generations(vm_id);

CREATE INDEX generations_by_snapshot ON vm_generations(source_snapshot_id) WHERE source_snapshot_id<>'';

CREATE TABLE images (
	digest TEXT PRIMARY KEY NOT NULL,
	manifest_hash TEXT NOT NULL DEFAULT '',
	manifest BLOB,
	operation_id TEXT,
	layout TEXT NOT NULL DEFAULT '',
	input_hash TEXT NOT NULL DEFAULT '',
	-- host_bytes is the unlanded import upper bound minus the layer bytes that
	-- already landed as image_caches rows; a published image keeps the remainder
	-- on this same row instead of transferring it to a second ledger.
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	CHECK((manifest IS NULL) = (manifest_hash='')),
	CHECK((operation_id IS NULL) = ((layout='') AND (input_hash=''))),
	CHECK((manifest IS NULL) OR (operation_id IS NULL))
);

CREATE INDEX published_images ON images(manifest_hash) WHERE manifest IS NOT NULL;

CREATE TABLE image_caches (
	builder TEXT NOT NULL,
	diff_id TEXT NOT NULL,
	witness_hash TEXT NOT NULL,
	witness BLOB NOT NULL,
	source_operation_id TEXT NOT NULL REFERENCES operations(id),
	-- host_bytes repeats the witness's physical bytes so the node host budget
	-- can be summed from durable rows without decoding the cache witness.
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0)
);
CREATE UNIQUE INDEX image_cache_keys
ON image_caches(builder,diff_id);

CREATE INDEX image_caches_by_source
ON image_caches(source_operation_id);

CREATE TABLE snapshots (
	id TEXT NOT NULL UNIQUE,
	source_vm_id TEXT NOT NULL,
	tenant_id TEXT NOT NULL,
	capture_operation_id TEXT NOT NULL REFERENCES operations(id),
	source_instance TEXT NOT NULL,
	directory TEXT NOT NULL,
	source_kind TEXT NOT NULL DEFAULT 'capture' CHECK(source_kind IN ('capture','root_import')),
	record_hash TEXT NOT NULL DEFAULT '',
	published INTEGER NOT NULL CHECK(published IN (0,1)),
	deleting INTEGER NOT NULL CHECK(deleting IN (0,1)),
	manifest_hash TEXT,
	-- host_bytes is the conservative capture/publication peak frozen by the
	-- capture admission; it stays charged until the row itself is retired.
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	CHECK((manifest_hash IS NULL) = (record_hash=''))
);
CREATE INDEX snapshots_by_tenant ON snapshots(tenant_id);

CREATE TABLE snapshot_source_leases (
	snapshot_id TEXT NOT NULL,
	operation_id TEXT NOT NULL,
	step_key TEXT NOT NULL,
	FOREIGN KEY(operation_id,step_key) REFERENCES operation_steps(operation_id,step_key)
);
CREATE UNIQUE INDEX snapshot_source_steps ON snapshot_source_leases(operation_id,step_key);

CREATE INDEX source_leases_by_snapshot ON snapshot_source_leases(snapshot_id);

-- Unified snapshot custody view shared by machine reclamation, cost custody and GC.
CREATE VIEW snapshot_holders AS
SELECT id AS snapshot_id, 'publication' AS role, 'active_use' AS holder_kind,
       'checkpoint:' || id AS holder_id, '' AS alt_holder_id
FROM snapshots WHERE manifest_hash IS NOT NULL AND deleting = 0
UNION ALL
SELECT cleanup_resource_id AS snapshot_id, 'deletion' AS role, 'cleanup' AS holder_kind,
       operation_id || ':' || step_key AS holder_id, '' AS alt_holder_id
FROM operation_steps
WHERE action = 'snapshot_delete' AND cleanup_resource_kind = 'snapshot'
  AND cleanup_status IN ('armed', 'blocked', 'pending', 'transferred')
UNION ALL
SELECT source_snapshot_id AS snapshot_id, 'backing' AS role, 'active_use' AS holder_kind,
       'backing:' || vm_id AS holder_id, 'backing:' || operation_id AS alt_holder_id
FROM vm_generations WHERE memory_path <> ''
UNION ALL
SELECT snapshot_id, 'lease' AS role, 'engine_dependency' AS holder_kind,
       operation_id || ':' || step_key AS holder_id, '' AS alt_holder_id
FROM snapshot_source_leases
UNION ALL
SELECT snapshot_id,
       CASE WHEN state = 'paused' THEN 'sleep' ELSE 'sleep_resuming' END AS role,
       'active_use' AS holder_kind,
       'sleep:' || id AS holder_id, '' AS alt_holder_id
FROM sandboxes WHERE snapshot_id <> '';

CREATE TABLE quota_resources (
	tenant_id TEXT NOT NULL,
	kind TEXT NOT NULL CHECK(kind IN ('sandbox_slot','build_slot','vm_disk','snapshot','pending_storage')),
	resource_key TEXT NOT NULL,
	sandbox_slots INTEGER NOT NULL CHECK(typeof(sandbox_slots)='integer' AND sandbox_slots>=0),
	storage_mib INTEGER NOT NULL CHECK(typeof(storage_mib)='integer' AND storage_mib>=0),
	source_operation_id TEXT NOT NULL REFERENCES operations(id),
	UNIQUE(tenant_id,kind,resource_key)
);
CREATE INDEX quota_by_kind_key ON quota_resources(kind,resource_key);

-- deletion_claims is an append-only receipt ledger: rows are never deleted.
-- claimed=1 marks the path's current exclusive claim; settling the claim
-- (claimed=0) keeps the verified receipt as historical proof.
CREATE TABLE deletion_claims (
	path TEXT NOT NULL,
	operation_id TEXT NOT NULL,
	step_key TEXT NOT NULL,
	ordinal INTEGER NOT NULL CHECK(ordinal>=0),
	receipt_hash TEXT NOT NULL,
	receipt BLOB NOT NULL,
	claimed INTEGER NOT NULL DEFAULT 1 CHECK(claimed IN (0,1)),
	PRIMARY KEY(operation_id,step_key,path),
	FOREIGN KEY(operation_id,step_key) REFERENCES operation_steps(operation_id,step_key)
);
CREATE UNIQUE INDEX current_deletion_paths ON deletion_claims(path) WHERE claimed=1;
