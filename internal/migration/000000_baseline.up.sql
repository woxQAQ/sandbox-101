CREATE TABLE tenants (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	token_hash TEXT NOT NULL UNIQUE,
	max_sandboxes INTEGER NOT NULL CHECK(max_sandboxes>=0),
	max_storage_mib INTEGER NOT NULL CHECK(max_storage_mib>=0)
) STRICT;

CREATE TABLE images (
	digest TEXT PRIMARY KEY NOT NULL CHECK(digest<>''),
	layout TEXT NOT NULL CHECK(layout<>''),
	state TEXT NOT NULL CHECK(state IN ('importing','ready','deleting')),
	manifest BLOB,
	work_dir TEXT NOT NULL DEFAULT '',
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(host_bytes>=0),
	created_at TEXT NOT NULL CHECK(created_at<>'')
) STRICT;

CREATE TABLE image_references (
	name TEXT PRIMARY KEY NOT NULL CHECK(name<>''),
	digest TEXT NOT NULL REFERENCES images(digest) ON DELETE CASCADE
) STRICT;
CREATE INDEX image_references_by_digest ON image_references(digest);

CREATE TABLE image_caches (
	builder TEXT NOT NULL CHECK(builder<>''),
	diff_id TEXT NOT NULL CHECK(diff_id<>''),
	witness BLOB NOT NULL,
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(host_bytes>=0),
	PRIMARY KEY(builder, diff_id)
) STRICT;

CREATE TABLE snapshots (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	tenant_id TEXT NOT NULL DEFAULT '',
	state TEXT NOT NULL CHECK(state IN ('capturing','ready','deleting')),
	raw_dir TEXT NOT NULL DEFAULT '',
	manifest_sha256 TEXT NOT NULL DEFAULT '',
	storage_mib INTEGER NOT NULL DEFAULT 0 CHECK(storage_mib>=0),
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(host_bytes>=0),
	created_at TEXT NOT NULL CHECK(created_at<>''),
	image_digest TEXT NOT NULL CHECK(image_digest<>''),
	vcpus INTEGER NOT NULL CHECK(vcpus>=1),
	memory_mib INTEGER NOT NULL CHECK(memory_mib>=1),
	disk_mib INTEGER NOT NULL CHECK(disk_mib>=1)
) STRICT;
CREATE INDEX snapshots_by_tenant ON snapshots(tenant_id) WHERE tenant_id<>'';

CREATE TABLE templates (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	tenant_id TEXT NOT NULL CHECK(tenant_id<>''),
	snapshot_id TEXT NOT NULL REFERENCES snapshots(id) ON DELETE RESTRICT,
	created_at TEXT NOT NULL CHECK(created_at<>''),
	expires_at TEXT NOT NULL DEFAULT ''
) STRICT;
CREATE INDEX templates_by_snapshot ON templates(snapshot_id);
CREATE INDEX templates_by_tenant ON templates(tenant_id, created_at, id);
CREATE INDEX templates_by_expiry ON templates(expires_at) WHERE expires_at<>'';

CREATE TABLE checkpoints (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	tenant_id TEXT NOT NULL CHECK(tenant_id<>''),
	source_sandbox_id TEXT NOT NULL CHECK(source_sandbox_id<>''),
	snapshot_id TEXT NOT NULL REFERENCES snapshots(id) ON DELETE RESTRICT,
	created_at TEXT NOT NULL CHECK(created_at<>''),
	expires_at TEXT NOT NULL DEFAULT ''
) STRICT;
CREATE INDEX checkpoints_by_snapshot ON checkpoints(snapshot_id);
CREATE INDEX checkpoints_by_tenant ON checkpoints(tenant_id, created_at, id);
CREATE INDEX checkpoints_by_expiry ON checkpoints(expires_at) WHERE expires_at<>'';

CREATE TABLE boot_caches (
	pool_key TEXT PRIMARY KEY NOT NULL CHECK(pool_key<>''),
	snapshot_id TEXT NOT NULL REFERENCES snapshots(id) ON DELETE RESTRICT
) STRICT;
CREATE INDEX boot_caches_by_snapshot ON boot_caches(snapshot_id);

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
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(host_bytes>=0),
	host_memory_mib INTEGER NOT NULL DEFAULT 0 CHECK(host_memory_mib>=0),
	backing_snapshot_id TEXT NOT NULL DEFAULT '',
	memory_path TEXT NOT NULL DEFAULT '',
	network_mode TEXT NOT NULL DEFAULT 'none' CHECK(network_mode IN ('none','proxy','direct')),
	network_policy BLOB,
	quarantine_reason TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK(created_at<>'')
) STRICT;
CREATE INDEX vms_by_sandbox ON vms(sandbox_id) WHERE sandbox_id<>'';
CREATE INDEX vms_by_pool ON vms(vcpus, memory_mib, disk_mib, backing_snapshot_id) WHERE purpose='warm';
CREATE INDEX vms_by_pool_image ON vms(image_digest, vcpus, memory_mib, disk_mib) WHERE purpose='warm';

CREATE TABLE sandboxes (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	tenant_id TEXT NOT NULL REFERENCES tenants(id),
	state TEXT NOT NULL CHECK(state IN ('provisioning','running','paused','failed','deleting','terminated','quarantined')),
	vm_id TEXT NOT NULL DEFAULT '',
	suspended_snapshot_id TEXT REFERENCES snapshots(id) ON DELETE RESTRICT,
	image_digest TEXT NOT NULL CHECK(image_digest<>''),
	vcpus INTEGER NOT NULL CHECK(vcpus>=1),
	memory_mib INTEGER NOT NULL CHECK(memory_mib>=1),
	disk_mib INTEGER NOT NULL CHECK(disk_mib>=1),
	provision_source TEXT NOT NULL CHECK(provision_source IN ('cold','clone','warm','fork')),
	creation_epoch TEXT NOT NULL CHECK(creation_epoch<>''),
	token_digest TEXT NOT NULL DEFAULT '',
	settings BLOB NOT NULL,
	config_revision INTEGER NOT NULL DEFAULT 1 CHECK(config_revision>=1),
	fenced INTEGER NOT NULL DEFAULT 0 CHECK(fenced IN (0,1)),
	quarantine_reason TEXT NOT NULL DEFAULT '',
	last_error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK(created_at<>'')
) STRICT;
CREATE UNIQUE INDEX sandbox_token_digests ON sandboxes(token_digest) WHERE token_digest<>'';
CREATE INDEX sandboxes_by_tenant_state ON sandboxes(tenant_id, state);
CREATE INDEX sandboxes_by_vm ON sandboxes(vm_id) WHERE vm_id<>'';
-- Cover suspended snapshot lookups during ON DELETE RESTRICT checks on snapshots.
CREATE INDEX sandboxes_by_snapshot ON sandboxes(suspended_snapshot_id);

-- Physical references only. VM backing IDs record provenance. UNION ALL keeps
-- the full reference count when multiple checkpoints share one capture.
CREATE VIEW snapshot_references AS
SELECT snapshot_id FROM templates
UNION ALL SELECT snapshot_id FROM checkpoints
UNION ALL SELECT snapshot_id FROM boot_caches
UNION ALL SELECT suspended_snapshot_id FROM sandboxes WHERE suspended_snapshot_id IS NOT NULL;

CREATE VIEW expiring_resources AS
SELECT 'template' AS kind, id, tenant_id, snapshot_id, expires_at FROM templates WHERE expires_at<>''
UNION ALL SELECT 'checkpoint', id, tenant_id, snapshot_id, expires_at FROM checkpoints WHERE expires_at<>'';

CREATE TABLE idempotency_keys (
	scope_id TEXT NOT NULL CHECK(scope_id<>''),
	idem_key TEXT NOT NULL CHECK(idem_key<>''),
	action TEXT NOT NULL CHECK(action<>''),
	request_hash TEXT NOT NULL CHECK(request_hash<>''),
	status TEXT NOT NULL CHECK(status IN ('in_flight','completed','outcome_unknown')),
	response BLOB,
	created_at TEXT NOT NULL CHECK(created_at<>''),
	PRIMARY KEY(scope_id, idem_key)
) STRICT;
