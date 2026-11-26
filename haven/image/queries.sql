-- name: PublishedManifestHash :one
SELECT manifest_hash FROM images WHERE digest=?;

-- name: GetManifestDoc :one
SELECT digest,manifest FROM image_manifests WHERE manifest_hash=?;

-- name: InsertManifestDoc :execrows
INSERT INTO image_manifests(manifest_hash,digest,manifest) VALUES(?,?,?);

-- name: ListManifestDigests :many
SELECT digest FROM images ORDER BY digest;

-- name: CountManifest :one
SELECT COUNT(*) FROM images WHERE digest=?;

-- name: PublishImage :execrows
INSERT INTO images(digest,manifest_hash) VALUES(?,?);

-- name: GetImportIntent :one
SELECT operation_id,layout,input_hash FROM image_intents WHERE deleted_at IS NULL AND digest=?;

-- name: CountImportIntent :one
SELECT COUNT(*) FROM image_intents WHERE deleted_at IS NULL AND digest=?;

-- name: InsertImportIntent :execrows
INSERT INTO image_intents(digest,operation_id,layout,input_hash) VALUES(?,?,?,?);

-- name: DeleteImportIntent :execrows
UPDATE image_intents SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND digest=? AND operation_id=? AND input_hash=? AND layout=?;

-- name: GetCache :one
SELECT source_operation_id,witness,witness_hash FROM image_caches WHERE deleted_at IS NULL AND builder=? AND diff_id=?;

-- name: InsertCache :execrows
INSERT INTO image_caches(builder,diff_id,witness_hash,witness,source_operation_id) VALUES(?,?,?,?,?);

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
SELECT COUNT(*) FROM cleanup_intents WHERE id=? AND operation_id=? AND resource_kind=? AND status='pending';


-- name: CountPendingCleanupResource :one
SELECT COUNT(*) FROM cleanup_intents WHERE resource_kind=? AND resource_id=? AND status='pending';


-- name: CountPendingCleanupID :one
SELECT COUNT(*) FROM cleanup_intents WHERE id=? AND resource_kind=? AND status='pending';


-- name: CompletePendingCleanupKind :execrows
UPDATE cleanup_intents SET status='done' WHERE id=? AND operation_id=? AND resource_kind=? AND status='pending';


-- name: CompletePendingCleanupResource :execrows
UPDATE cleanup_intents SET status='done' WHERE id=? AND operation_id=? AND resource_kind=? AND resource_id=? AND status='pending';


-- name: InsertCleanupIntent :execrows
INSERT INTO cleanup_intents(id,operation_id,resource_kind,resource_id,status,step_key,witness_hash) VALUES(?,?,?,?,'pending',?,?);


-- name: CleanupHistoryPaths :many
SELECT path FROM deletion_history WHERE operation_id=? AND step_key='image_cleanup' ORDER BY ordinal;

-- name: BindCleanupReceipts :execrows
UPDATE operation_steps SET receipts_hash=? WHERE operation_id=? AND step_key='image_cleanup' AND receipts_hash IS NULL;

-- name: TransitionImport :execrows
UPDATE operation_steps SET status=sqlc.arg(next_status),phase=sqlc.arg(next_phase),progress=sqlc.arg(progress) WHERE operation_id=sqlc.arg(operation_id) AND step_key='image_import' AND input_hash=sqlc.arg(input_hash) AND status=sqlc.arg(previous_status) AND phase=sqlc.arg(previous_phase) AND status IN ('pending','running');

-- name: GetStep :one
SELECT operation_id,step_key,action,status,input_hash,input,candidate_resource_id,expected_instance,phase,progress,step_error,receipts_hash
FROM operation_steps WHERE operation_id=? AND step_key=?;
