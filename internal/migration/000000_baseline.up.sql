CREATE TABLE tenants (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	token_hash TEXT NOT NULL UNIQUE,
	max_sandboxes INTEGER NOT NULL CHECK(typeof(max_sandboxes)='integer' AND max_sandboxes>=0),
	max_storage_mib INTEGER NOT NULL CHECK(typeof(max_storage_mib)='integer' AND max_storage_mib>=0)
);

CREATE TABLE images (
	digest TEXT PRIMARY KEY NOT NULL CHECK(digest<>''),
	layout TEXT NOT NULL CHECK(layout<>''),
	state TEXT NOT NULL CHECK(state IN ('importing','ready','deleting')),
	manifest BLOB,
	work_dir TEXT NOT NULL DEFAULT '',
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	created_at TEXT NOT NULL CHECK(created_at<>''),
	CHECK((state='ready') = (manifest IS NOT NULL))
);

CREATE TABLE image_caches (
	builder TEXT NOT NULL CHECK(builder<>''),
	diff_id TEXT NOT NULL CHECK(diff_id<>''),
	witness BLOB NOT NULL,
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	PRIMARY KEY(builder, diff_id)
);

CREATE TABLE snapshots (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	tenant_id TEXT NOT NULL DEFAULT '',
	source_sandbox_id TEXT NOT NULL DEFAULT '',
	pool_key TEXT NOT NULL DEFAULT '',
	state TEXT NOT NULL CHECK(state IN ('capturing','ready','deleting')),
	published INTEGER NOT NULL DEFAULT 0 CHECK(published IN (0,1)),
	raw_dir TEXT NOT NULL DEFAULT '',
	manifest_sha256 TEXT NOT NULL DEFAULT '',
	storage_mib INTEGER NOT NULL DEFAULT 0 CHECK(typeof(storage_mib)='integer' AND storage_mib>=0),
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	expires_at TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK(created_at<>''),
	CHECK(state<>'ready' OR manifest_sha256<>'')
);
CREATE INDEX snapshots_by_tenant ON snapshots(tenant_id);
CREATE UNIQUE INDEX snapshots_by_pool_key
ON snapshots(pool_key)
WHERE pool_key<>'' AND state IN ('capturing','ready');

CREATE TABLE vms (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	slot INTEGER NOT NULL UNIQUE CHECK(slot>=0),
	tenant_id TEXT NOT NULL DEFAULT '',
	sandbox_id TEXT NOT NULL DEFAULT '',
	purpose TEXT NOT NULL DEFAULT 'sandbox' CHECK(purpose IN ('sandbox','warm','build')),
	state TEXT NOT NULL CHECK(state IN ('creating','running','stopped','deleting','quarantined')),
	instance TEXT NOT NULL CHECK(instance<>''),
	directory TEXT NOT NULL CHECK(directory<>''),
	image_digest TEXT NOT NULL CHECK(image_digest<>''),
	vcpus INTEGER NOT NULL CHECK(vcpus>=1),
	memory_mib INTEGER NOT NULL CHECK(memory_mib>=1),
	disk_mib INTEGER NOT NULL CHECK(disk_mib>=1),
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	host_memory_mib INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_memory_mib)='integer' AND host_memory_mib>=0),
	backing_snapshot_id TEXT NOT NULL DEFAULT '',
	memory_path TEXT NOT NULL DEFAULT '',
	network_mode TEXT NOT NULL DEFAULT 'none' CHECK(network_mode IN ('none','proxy','direct')),
	network_policy BLOB,
	quarantine_reason TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK(created_at<>''),
	CHECK(
		(purpose='warm' AND tenant_id='' AND sandbox_id='' AND backing_snapshot_id<>'') OR
		(purpose='build' AND sandbox_id='') OR
		(purpose='sandbox' AND tenant_id<>'')
	)
);
CREATE INDEX vms_by_sandbox ON vms(sandbox_id) WHERE sandbox_id<>'';
CREATE INDEX vms_by_pool ON vms(vcpus, memory_mib, disk_mib, backing_snapshot_id) WHERE purpose='warm';
CREATE INDEX vms_by_pool_image ON vms(image_digest, vcpus, memory_mib, disk_mib) WHERE purpose='warm';

CREATE TABLE sandboxes (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	tenant_id TEXT NOT NULL REFERENCES tenants(id),
	state TEXT NOT NULL CHECK(state IN ('provisioning','running','paused','failed','deleting','terminated','quarantined')),
	vm_id TEXT NOT NULL DEFAULT '',
	snapshot_id TEXT NOT NULL DEFAULT '',
	image_digest TEXT NOT NULL CHECK(image_digest<>''),
	vcpus INTEGER NOT NULL CHECK(vcpus>=1),
	memory_mib INTEGER NOT NULL CHECK(memory_mib>=1),
	disk_mib INTEGER NOT NULL CHECK(disk_mib>=1),
	provision_source TEXT NOT NULL CHECK(provision_source IN ('cold','golden','warm','fork')),
	creation_epoch TEXT NOT NULL CHECK(creation_epoch<>''),
	token_digest TEXT NOT NULL DEFAULT '',
	settings BLOB NOT NULL,
	config_revision INTEGER NOT NULL DEFAULT 1 CHECK(typeof(config_revision)='integer' AND config_revision>=1),
	fenced INTEGER NOT NULL DEFAULT 0 CHECK(fenced IN (0,1)),
	quarantine_reason TEXT NOT NULL DEFAULT '',
	last_error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK(created_at<>'')
);
CREATE UNIQUE INDEX sandbox_token_digests ON sandboxes(token_digest) WHERE token_digest<>'';
CREATE INDEX sandboxes_by_tenant_state ON sandboxes(tenant_id, state);
CREATE INDEX sandboxes_by_vm ON sandboxes(vm_id) WHERE vm_id<>'';
CREATE INDEX sandboxes_by_snapshot ON sandboxes(snapshot_id) WHERE snapshot_id<>'';

CREATE TABLE idempotency_keys (
	scope_id TEXT NOT NULL CHECK(scope_id<>''),
	idem_key TEXT NOT NULL CHECK(idem_key<>''),
	action TEXT NOT NULL CHECK(action<>''),
	request_hash TEXT NOT NULL CHECK(request_hash<>''),
	status TEXT NOT NULL CHECK(status IN ('in_flight','completed','outcome_unknown')),
	response BLOB,
	created_at TEXT NOT NULL CHECK(created_at<>''),
	PRIMARY KEY(scope_id, idem_key)
);
