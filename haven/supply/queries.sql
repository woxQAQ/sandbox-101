-- name: GetIntent :one
SELECT tenant_id,candidate_operation_id FROM templates WHERE id=?;

-- name: CountOwnedIntent :one
SELECT COUNT(*) FROM templates WHERE id=? AND tenant_id=?;

-- name: ReservePublication :execrows
INSERT INTO templates(id,tenant_id,candidate_operation_id) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET candidate_operation_id=excluded.candidate_operation_id WHERE tenant_id=excluded.tenant_id;

-- name: CountSnapshotUsers :one
SELECT COUNT(*) FROM templates t JOIN template_versions v ON v.version_id=t.published_version WHERE v.snapshot_id=?;

-- name: GetTemplate :one
SELECT published_version FROM templates WHERE id=? AND published_version<>'';

-- name: GetTemplateVersion :one
SELECT template_id,snapshot_id,record FROM template_versions WHERE version_id=?;

-- name: InsertTemplateVersion :execrows
INSERT INTO template_versions(version_id,template_id,snapshot_id,record) VALUES(?,?,?,?);

-- name: GetPublisher :one
SELECT t.tenant_id,o.scope_kind,o.scope_id,o.status
FROM templates t JOIN operations o ON o.id=sqlc.arg('published_operation_id') WHERE t.id=sqlc.arg('template_id');

-- name: ListTemplateIDs :many
SELECT id,tenant_id AS tenant FROM templates WHERE published_version<>'' ORDER BY id;

-- name: PublishTemplate :execrows
UPDATE templates SET published_version=sqlc.arg(next_version) WHERE id=sqlc.arg(id) AND published_version=sqlc.arg(previous_version);

-- name: GetReservation :one
SELECT * FROM pool_slots WHERE deleted_at IS NULL AND operation_id=?;

-- name: ListReady :many
SELECT operation_id FROM pool_slots WHERE deleted_at IS NULL AND status='ready' ORDER BY operation_id;

-- name: CountTemplateReservations :one
SELECT COUNT(*) FROM pool_slots WHERE deleted_at IS NULL AND template_id=?;

-- name: CountReservation :one
SELECT COUNT(*) FROM pool_slots WHERE deleted_at IS NULL AND operation_id=?;

-- name: GetReservationForVM :one
SELECT operation_id FROM pool_slots WHERE deleted_at IS NULL AND vm_id=?;

-- name: FirstReady :one
SELECT p.operation_id FROM pool_slots p WHERE p.deleted_at IS NULL AND p.template_id=? AND p.template_version=? AND p.status='ready'
ORDER BY p.created_at_unix_ns,p.vm_id LIMIT 1;

-- name: InsertReservation :execrows
INSERT INTO pool_slots(operation_id,template_id,template_version,vm_id,sandbox_id,source_operation_id,source_input_hash,created_at_unix_ns,status) VALUES(?,?,?,?,?,?,?,?,'pending');

-- name: ListWarmVMs :many
SELECT vm_id FROM pool_slots WHERE deleted_at IS NULL AND template_id=? AND status='ready' ORDER BY vm_id;

-- name: CountWarmVM :one
SELECT COUNT(*) FROM pool_slots WHERE deleted_at IS NULL AND vm_id=? AND status='ready';

-- name: CountWarmSnapshot :one
SELECT COUNT(*) FROM pool_slots p JOIN template_versions v ON v.version_id=p.template_version WHERE p.deleted_at IS NULL AND p.status='ready' AND v.snapshot_id=?;

-- name: CountWarmIdentity :one
SELECT COUNT(*) FROM pool_slots p JOIN template_versions v ON v.version_id=p.template_version WHERE p.deleted_at IS NULL AND p.status='ready' AND p.vm_id=? AND p.template_id=? AND v.snapshot_id=?;

-- name: MarkReady :execrows
UPDATE pool_slots SET status='ready',instance=? WHERE deleted_at IS NULL AND operation_id=? AND status='pending' AND instance='' AND source_input_hash=?;

-- name: MarkSelected :execrows
UPDATE pool_slots SET status='selected' WHERE deleted_at IS NULL AND operation_id=? AND status='ready' AND vm_id=? AND instance=? AND source_input_hash=? AND template_version=?;

-- name: MarkPendingCleanup :execrows
UPDATE pool_slots SET status='cleanup' WHERE deleted_at IS NULL AND operation_id=? AND status='pending';

-- name: MarkReadyCleanup :execrows
UPDATE pool_slots SET status='cleanup' WHERE deleted_at IS NULL AND operation_id=? AND status='ready' AND instance=? AND source_input_hash=?;

-- name: DeleteReservation :execrows
UPDATE pool_slots SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND operation_id=? AND status=? AND instance=? AND source_input_hash=?;
