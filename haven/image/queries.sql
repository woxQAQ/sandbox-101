-- name: PublishedManifestHash :one
SELECT manifest_hash FROM images WHERE digest=? AND manifest IS NOT NULL;

-- name: GetManifestDoc :one
SELECT digest,manifest FROM images WHERE manifest_hash=? AND manifest IS NOT NULL;

-- name: ListManifestDigests :many
SELECT digest FROM images WHERE manifest IS NOT NULL ORDER BY digest;

-- name: CountManifest :one
SELECT COUNT(*) FROM images WHERE digest=? AND manifest IS NOT NULL;

-- name: PublishImage :execrows
UPDATE images SET manifest_hash=sqlc.arg(manifest_hash),manifest=sqlc.arg(manifest),operation_id=NULL,layout='',input_hash=''
WHERE digest=sqlc.arg(digest) AND operation_id=sqlc.arg(operation_id) AND input_hash=sqlc.arg(input_hash) AND layout=sqlc.arg(layout) AND manifest IS NULL;

-- name: GetImportIntent :one
SELECT operation_id,layout,input_hash FROM images WHERE digest=? AND manifest IS NULL AND operation_id IS NOT NULL;

-- name: CountImportIntent :one
SELECT COUNT(*) FROM images WHERE digest=? AND manifest IS NULL AND operation_id IS NOT NULL;

-- name: InsertImportIntent :execrows
INSERT INTO images(digest,operation_id,layout,input_hash,host_bytes) VALUES(?,?,?,?,?);

-- name: DeductImportHostBytes :execrows
-- A landed layer replaces that part of the unlanded import upper bound: the
-- cache row inserted below carries the physical bytes from here on.
UPDATE images SET host_bytes=host_bytes-sqlc.arg(amount)
WHERE digest=sqlc.arg(digest) AND operation_id=sqlc.arg(operation_id) AND manifest IS NULL AND host_bytes>=sqlc.arg(amount);

-- name: GetImportHostCharge :one
SELECT host_bytes FROM images WHERE digest=? AND operation_id IS NOT NULL AND manifest IS NULL;

-- name: SumImportCacheBytes :one
-- Every layer this import created, retired or live: retirement keeps the row's
-- witness, so the deduction history stays auditable after the bytes are gone.
SELECT CAST(COALESCE(SUM(host_bytes),0) AS INTEGER) FROM image_caches WHERE source_operation_id=?;

-- name: CountImportHostCharge :one
SELECT COUNT(*) FROM images WHERE digest=sqlc.arg(digest) AND operation_id=sqlc.arg(operation_id) AND manifest IS NULL AND host_bytes=sqlc.arg(host_bytes);

-- name: DeleteImportIntent :execrows
DELETE FROM images WHERE digest=? AND operation_id=? AND input_hash=? AND layout=? AND manifest IS NULL;

-- name: GetCache :one
SELECT source_operation_id,witness,witness_hash FROM image_caches WHERE deleted_at IS NULL AND builder=? AND diff_id=?;

-- name: InsertCache :execrows
INSERT INTO image_caches(builder,diff_id,witness_hash,witness,source_operation_id,host_bytes) VALUES(?,?,?,?,?,?);

-- name: CountCacheHostCharge :one
SELECT COUNT(*) FROM image_caches WHERE deleted_at IS NULL AND builder=sqlc.arg(builder) AND diff_id=sqlc.arg(diff_id) AND host_bytes=sqlc.arg(host_bytes);

-- name: DeleteCache :execrows
UPDATE image_caches SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND builder=? AND diff_id=? AND source_operation_id=?;

-- name: ListCacheKeys :many
SELECT builder,diff_id FROM image_caches WHERE deleted_at IS NULL ORDER BY builder,diff_id;

-- name: ListFundedCaches :many
SELECT source_operation_id,witness,witness_hash FROM image_caches WHERE deleted_at IS NULL AND source_operation_id=? ORDER BY builder,diff_id;

-- name: ListStepOperations :many
SELECT operation_id FROM operation_steps WHERE step_key=?;


-- name: ListStepAdmissions :many
SELECT operation_id FROM operation_steps WHERE step_key=? ORDER BY rowid;


-- name: CountPendingOwnedCleanup :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending';
-- name: CountPendingCleanupResource :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='pending';
-- name: CountPendingCleanupID :one
SELECT COUNT(*) FROM operation_steps WHERE cleanup_id=sqlc.arg(id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending';
-- name: CompletePendingCleanupKind :execrows
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_status='pending';
-- name: CompletePendingCleanupResource :execrows
UPDATE operation_steps SET cleanup_status='done' WHERE cleanup_id=sqlc.arg(id) AND operation_id=sqlc.arg(operation_id) AND cleanup_resource_kind=sqlc.arg(resource_kind) AND cleanup_resource_id=sqlc.arg(resource_id) AND cleanup_status='pending';
-- name: InsertCleanupIntent :execrows
UPDATE operation_steps SET cleanup_id=sqlc.arg(id),cleanup_resource_kind=sqlc.arg(resource_kind),cleanup_resource_id=sqlc.arg(resource_id),cleanup_status='pending',cleanup_witness_hash=sqlc.arg(witness_hash)
WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key) AND cleanup_id='';
-- name: CleanupHistoryPaths :many
SELECT path FROM deletion_claims WHERE operation_id=? AND step_key='image_cleanup' ORDER BY ordinal;

-- name: BindCleanupReceipts :execrows
UPDATE operation_steps SET receipts_hash=? WHERE operation_id=? AND step_key='image_cleanup' AND receipts_hash IS NULL;

-- name: TransitionImport :execrows
UPDATE operation_steps SET status=CAST(sqlc.arg(next_status) AS TEXT),phase=sqlc.arg(next_phase),progress=sqlc.arg(progress) WHERE operation_id=sqlc.arg(operation_id) AND step_key='image_import' AND input_hash=sqlc.arg(input_hash) AND status=CAST(sqlc.arg(previous_status) AS TEXT) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');

-- name: GetStep :one
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance,phase,progress,step_error,receipts_hash
FROM operation_steps WHERE operation_id=? AND step_key=?;
