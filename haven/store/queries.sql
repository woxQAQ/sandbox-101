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

-- name: InsertNodeKeyFingerprint :exec
INSERT INTO node_key_fingerprint(singleton,node_key_sha256) VALUES(1,?);

-- name: GetNodeKeyFingerprint :one
SELECT node_key_sha256 FROM node_key_fingerprint WHERE singleton=1;

-- name: GetJournalTail :one
SELECT hash FROM journal ORDER BY seq DESC LIMIT 1;

-- name: AppendJournal :execrows
INSERT INTO journal(signed_payload,hash) VALUES(?,?);

-- name: ListJournal :many
SELECT signed_payload,hash FROM journal ORDER BY seq;
