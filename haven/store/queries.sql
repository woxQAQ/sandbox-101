-- name: RecordDeletionClaim :execrows
INSERT INTO deletion_claims(path,operation_id,step_key,receipt_hash,receipt,ordinal)
VALUES(sqlc.arg(path),sqlc.arg(operation_id),sqlc.arg(step_key),sqlc.arg(receipt_hash),sqlc.arg(receipt),
 (SELECT COUNT(*) FROM deletion_claims WHERE operation_id=sqlc.arg(operation_id) AND step_key=sqlc.arg(step_key)));

-- name: LiveDeletionHash :one
SELECT receipt_hash FROM deletion_claims WHERE deleted_at IS NULL AND path=? AND operation_id=? AND step_key=?;

-- name: ReadDeletionReceipt :one
SELECT receipt_hash,receipt FROM deletion_claims WHERE path=? AND operation_id=? AND step_key=?;

-- name: DeleteMatchingReceipt :execrows
UPDATE deletion_claims SET deleted_at=CURRENT_TIMESTAMP WHERE deleted_at IS NULL AND path=? AND operation_id=? AND step_key=? AND receipt_hash=?;

-- name: ListSandboxTokenDigests :many
SELECT id, token_digest FROM sandboxes WHERE token_digest<>'' ORDER BY id;
