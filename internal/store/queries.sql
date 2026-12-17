-- name: GetNodeMetadata :one
SELECT value
FROM node_metadata
WHERE key = sqlc.arg(key);
