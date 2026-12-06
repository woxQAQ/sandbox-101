-- name: ListSandboxTokenDigests :many
SELECT id, token_digest FROM sandboxes WHERE token_digest<>'' ORDER BY id;

-- name: HostUsage :one
SELECT
  CAST(COALESCE(SUM(bytes),0) AS INTEGER) AS bytes,
  CAST(COALESCE(SUM(memory_mib),0) AS INTEGER) AS memory_mib,
  CAST(COALESCE(SUM(vcpus),0) AS INTEGER) AS vcpus
FROM (
  SELECT host_bytes AS bytes, host_memory_mib AS memory_mib, host_vcpus AS vcpus
  FROM vms
  UNION ALL
  SELECT host_bytes, 0, 0 FROM snapshots
  UNION ALL
  SELECT host_bytes, 0, 0 FROM images
  UNION ALL
  SELECT host_bytes, 0, 0 FROM image_caches
);
