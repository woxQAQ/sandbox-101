-- name: ResolveImageReference :one
SELECT r.digest FROM image_references r JOIN images i ON i.digest=r.digest
WHERE r.name=? AND i.state='ready';

-- name: BindImageReference :exec
INSERT INTO image_references(name, digest) VALUES (?, ?)
ON CONFLICT(name) DO UPDATE SET digest=excluded.digest;

-- name: GetImage :one
SELECT digest, layout, state, manifest, work_dir, host_bytes, created_at
FROM images WHERE digest=?;

-- name: ListReadyImages :many
SELECT digest, layout, manifest, host_bytes, created_at
FROM images WHERE state='ready' ORDER BY digest;

-- name: ListImagesByState :many
SELECT digest, layout, state, work_dir, host_bytes, created_at
FROM images WHERE state=? ORDER BY digest;

-- name: InsertImportingImage :execrows
INSERT INTO images(digest, layout, state, work_dir, host_bytes, created_at)
VALUES(?, ?, 'importing', ?, ?, ?);

-- name: PublishImage :execrows
UPDATE images SET state='ready', manifest=?, work_dir='', host_bytes=?
WHERE digest=? AND state='importing';

-- name: MarkImageDeleting :execrows
UPDATE images SET state='deleting', manifest=NULL WHERE digest=? AND state<>'deleting';

-- name: MarkImportingImagesDeleting :execrows
UPDATE images SET state='deleting' WHERE state='importing';

-- name: DeleteImage :execrows
DELETE FROM images WHERE digest=? AND state='deleting';

-- name: UpsertCache :execrows
INSERT INTO image_caches(builder, diff_id, witness, host_bytes)
VALUES(?, ?, ?, ?)
ON CONFLICT(builder, diff_id) DO UPDATE SET
  witness=excluded.witness,
  host_bytes=excluded.host_bytes;

-- name: ListCaches :many
SELECT builder, diff_id, witness, host_bytes
FROM image_caches ORDER BY builder, diff_id;

-- name: DeleteCache :execrows
DELETE FROM image_caches WHERE builder=? AND diff_id=?;
