-- Baseline STRICT SQLite schema for Silo's single-store state authority.

CREATE TABLE node_state (
	id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
	draining INTEGER NOT NULL DEFAULT 0 CHECK (draining IN (0, 1)),
	boot_id TEXT NOT NULL DEFAULT '',
	updated_at TEXT NOT NULL CHECK (updated_at <> '')
) STRICT;

CREATE TABLE images (
	digest TEXT PRIMARY KEY NOT NULL CHECK (digest <> ''),
	state TEXT NOT NULL CHECK (state IN ('importing', 'ready', 'deleting')),
	arch TEXT NOT NULL DEFAULT '',
	default_guest_json TEXT NOT NULL DEFAULT '{}',
	storage_meta_json TEXT NOT NULL DEFAULT '{}',
	size_bytes INTEGER NOT NULL DEFAULT 0 CHECK (size_bytes >= 0),
	created_at TEXT NOT NULL CHECK (created_at <> ''),
	updated_at TEXT NOT NULL CHECK (updated_at <> ''),
	CHECK (json_valid(default_guest_json)),
	CHECK (json_valid(storage_meta_json))
) STRICT;
CREATE INDEX images_by_state ON images(state, created_at, digest);

CREATE TABLE image_references (
	reference TEXT PRIMARY KEY NOT NULL CHECK (reference <> ''),
	digest TEXT NOT NULL CHECK (digest <> '') REFERENCES images(digest) ON DELETE CASCADE,
	updated_at TEXT NOT NULL CHECK (updated_at <> '')
) STRICT;
CREATE INDEX image_references_by_digest ON image_references(digest);

CREATE TABLE snapshots (
	id TEXT PRIMARY KEY NOT NULL CHECK (id <> ''),
	namespace TEXT NOT NULL CHECK (namespace <> ''),
	state TEXT NOT NULL CHECK (state IN ('capturing', 'ready', 'deleting')),
	source_sandbox_id TEXT NOT NULL DEFAULT '',
	image_digest TEXT NOT NULL CHECK (image_digest <> '') REFERENCES images(digest) ON DELETE RESTRICT,
	shape_vcpus INTEGER NOT NULL CHECK (shape_vcpus >= 1),
	shape_memory_mib INTEGER NOT NULL CHECK (shape_memory_mib >= 1),
	shape_disk_mib INTEGER NOT NULL CHECK (shape_disk_mib >= 1),
	compat_fingerprint TEXT NOT NULL DEFAULT '',
	storage_meta_json TEXT NOT NULL DEFAULT '{}',
	size_bytes INTEGER NOT NULL DEFAULT 0 CHECK (size_bytes >= 0),
	internal_sandbox_id TEXT,
	created_at TEXT NOT NULL CHECK (created_at <> ''),
	updated_at TEXT NOT NULL CHECK (updated_at <> ''),
	CHECK (json_valid(storage_meta_json)),
	CHECK (internal_sandbox_id IS NULL OR internal_sandbox_id <> '')
) STRICT;
CREATE INDEX snapshots_by_namespace
	ON snapshots(namespace, created_at, id)
	WHERE internal_sandbox_id IS NULL;
CREATE INDEX snapshots_by_image ON snapshots(image_digest);
CREATE INDEX snapshots_by_state ON snapshots(state, created_at, id);
CREATE UNIQUE INDEX snapshots_by_internal_sandbox
	ON snapshots(internal_sandbox_id)
	WHERE internal_sandbox_id IS NOT NULL AND state <> 'deleting';

CREATE TABLE sandboxes (
	id TEXT PRIMARY KEY NOT NULL CHECK (id <> ''),
	namespace TEXT NOT NULL CHECK (namespace <> ''),
	state TEXT NOT NULL CHECK (state IN ('creating', 'running', 'paused', 'failed', 'destroyed')),
	pending_op TEXT NOT NULL DEFAULT '' CHECK (pending_op IN ('', 'create', 'fork', 'set_egress', 'pause', 'resume', 'destroy')),
	pending_meta_json TEXT NOT NULL DEFAULT '{}',
	revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
	source_kind TEXT NOT NULL CHECK (source_kind IN ('image', 'snapshot')),
	source_id TEXT NOT NULL CHECK (source_id <> ''),
	base_image_digest TEXT NOT NULL CHECK (base_image_digest <> ''),
	shape_vcpus INTEGER NOT NULL CHECK (shape_vcpus >= 1),
	shape_memory_mib INTEGER NOT NULL CHECK (shape_memory_mib >= 1),
	shape_disk_mib INTEGER NOT NULL CHECK (shape_disk_mib >= 1),
	labels_json TEXT NOT NULL DEFAULT '{}',
	guest_json TEXT NOT NULL DEFAULT '{}',
	on_expire TEXT NOT NULL CHECK (on_expire IN ('pause', 'destroy')),
	auto_renew INTEGER NOT NULL DEFAULT 0 CHECK (auto_renew IN (0, 1)),
	wake_on_access INTEGER NOT NULL DEFAULT 0 CHECK (wake_on_access IN (0, 1)),
	allowed_hosts_json TEXT NOT NULL DEFAULT '[]',
	sealed_blob BLOB,
	sleep_snapshot_id TEXT REFERENCES snapshots(id) ON DELETE RESTRICT,
	ttl_seconds INTEGER NOT NULL CHECK (ttl_seconds >= 1),
	expires_at TEXT NOT NULL CHECK (expires_at <> ''),
	failure_reason TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK (created_at <> ''),
	updated_at TEXT NOT NULL CHECK (updated_at <> ''),
	CHECK (json_valid(pending_meta_json)),
	CHECK (json_valid(labels_json) AND json_valid(guest_json) AND json_valid(allowed_hosts_json)),
	CHECK (sleep_snapshot_id IS NULL OR sleep_snapshot_id <> ''),
	CHECK ((state = 'paused') = (sleep_snapshot_id IS NOT NULL))
) STRICT;
CREATE INDEX sandboxes_by_namespace ON sandboxes(namespace, created_at, id);
CREATE INDEX sandboxes_by_base_image
	ON sandboxes(base_image_digest)
	WHERE state <> 'destroyed';
CREATE INDEX sandboxes_by_source_snapshot
	ON sandboxes(source_id)
	WHERE source_kind = 'snapshot' AND state <> 'destroyed';
CREATE INDEX sandboxes_by_sleep_snapshot
	ON sandboxes(sleep_snapshot_id)
	WHERE sleep_snapshot_id IS NOT NULL;
CREATE INDEX sandboxes_by_expiry
	ON sandboxes(expires_at)
	WHERE state IN ('running', 'paused', 'failed');
CREATE INDEX sandboxes_by_pending_op
	ON sandboxes(pending_op)
	WHERE pending_op <> '';

CREATE TABLE instances (
	id TEXT PRIMARY KEY NOT NULL CHECK (id <> ''),
	state TEXT NOT NULL CHECK (state IN ('starting', 'standby', 'active', 'releasing', 'released')),
	sandbox_id TEXT REFERENCES sandboxes(id) ON DELETE RESTRICT,
	image_digest TEXT NOT NULL CHECK (image_digest <> ''),
	source_snapshot_id TEXT,
	shape_vcpus INTEGER NOT NULL CHECK (shape_vcpus >= 1),
	shape_memory_mib INTEGER NOT NULL CHECK (shape_memory_mib >= 1),
	shape_disk_mib INTEGER NOT NULL CHECK (shape_disk_mib >= 1),
	backing_bytes INTEGER NOT NULL DEFAULT 0 CHECK (backing_bytes >= 0),
	cgroup_path TEXT NOT NULL UNIQUE CHECK (cgroup_path <> ''),
	boot_id TEXT NOT NULL DEFAULT '',
	receipt_json TEXT NOT NULL DEFAULT '{}',
	created_at TEXT NOT NULL CHECK (created_at <> ''),
	updated_at TEXT NOT NULL CHECK (updated_at <> ''),
	CHECK (json_valid(receipt_json)),
	CHECK (sandbox_id IS NULL OR sandbox_id <> ''),
	CHECK (source_snapshot_id IS NULL OR source_snapshot_id <> ''),
	CHECK (NOT (state = 'standby' AND sandbox_id IS NOT NULL)),
	CHECK (NOT (state = 'active' AND sandbox_id IS NULL))
) STRICT;
CREATE UNIQUE INDEX instances_one_live_per_sandbox
	ON instances(sandbox_id)
	WHERE sandbox_id IS NOT NULL AND state IN ('starting', 'active');
CREATE INDEX instances_by_sandbox
	ON instances(sandbox_id)
	WHERE sandbox_id IS NOT NULL;
CREATE INDEX instances_standby_pool
	ON instances(image_digest, shape_vcpus, shape_memory_mib, shape_disk_mib, created_at, id)
	WHERE sandbox_id IS NULL AND state IN ('starting', 'standby');
CREATE INDEX instances_by_state ON instances(state, updated_at, id);
CREATE INDEX instances_by_image
	ON instances(image_digest)
	WHERE state <> 'released';
CREATE INDEX instances_by_snapshot
	ON instances(source_snapshot_id)
	WHERE source_snapshot_id IS NOT NULL AND state <> 'released';

CREATE TRIGGER instances_ownership_irreversible
BEFORE UPDATE OF sandbox_id ON instances
WHEN OLD.sandbox_id IS NOT NULL AND (NEW.sandbox_id IS NULL OR NEW.sandbox_id <> OLD.sandbox_id)
BEGIN
	SELECT RAISE(ABORT, 'instance sandbox ownership is irreversible');
END;

CREATE TRIGGER instances_released_terminal
BEFORE UPDATE OF state ON instances
WHEN OLD.state = 'released' AND NEW.state <> 'released'
BEGIN
	SELECT RAISE(ABORT, 'released instance state is terminal');
END;

CREATE TABLE idempotency_keys (
	namespace TEXT NOT NULL CHECK (namespace <> ''),
	idempotency_key TEXT NOT NULL CHECK (idempotency_key <> ''),
	op TEXT NOT NULL CHECK (op <> ''),
	request_hash BLOB NOT NULL CHECK (length(request_hash) > 0),
	target_id TEXT NOT NULL DEFAULT '',
	phase TEXT NOT NULL CHECK (phase IN ('pre_effect', 'crossed_effect', 'completed', 'outcome_unknown')),
	response_json TEXT NOT NULL DEFAULT '',
	error_code TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK (created_at <> ''),
	updated_at TEXT NOT NULL CHECK (updated_at <> ''),
	PRIMARY KEY (namespace, idempotency_key)
) STRICT;
CREATE INDEX idempotency_keys_by_phase ON idempotency_keys(phase, updated_at);
