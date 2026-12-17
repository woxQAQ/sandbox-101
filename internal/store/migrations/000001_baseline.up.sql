-- Baseline schema placeholder for our single-store SQLite authority.
-- Domain tables for images, snapshots, sandboxes, instances, and idempotency
-- are introduced when the store contract is finalized.
CREATE TABLE node_metadata (
	key TEXT PRIMARY KEY NOT NULL CHECK(key <> ''),
	value TEXT NOT NULL
) STRICT;
