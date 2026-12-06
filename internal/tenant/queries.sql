-- name: TenantForToken :one
SELECT id FROM tenants WHERE token_hash=?;

-- name: GetTenantLimits :one
SELECT max_sandboxes, max_storage_mib FROM tenants WHERE id=?;

-- name: PutTenant :execrows
INSERT INTO tenants(id, token_hash, max_sandboxes, max_storage_mib) VALUES(?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
  token_hash=excluded.token_hash,
  max_sandboxes=excluded.max_sandboxes,
  max_storage_mib=excluded.max_storage_mib;

-- name: GetUsage :one
SELECT
  CAST(
    (SELECT COUNT(*) FROM sandboxes s WHERE s.tenant_id=sqlc.arg(tenant_id) AND s.state<>'terminated') +
    (SELECT COUNT(*) FROM vms v WHERE v.tenant_id=sqlc.arg(tenant_id) AND v.purpose='build' AND v.state<>'deleting')
  AS INTEGER) AS slots,
  CAST(
    COALESCE((SELECT SUM(s.disk_mib) FROM sandboxes s WHERE s.tenant_id=sqlc.arg(tenant_id) AND s.state<>'terminated'), 0) +
    COALESCE((SELECT SUM(v.disk_mib) FROM vms v WHERE v.tenant_id=sqlc.arg(tenant_id) AND v.purpose='build' AND v.state<>'deleting'), 0) +
    COALESCE((SELECT SUM(sn.storage_mib) FROM snapshots sn WHERE sn.tenant_id=sqlc.arg(tenant_id) AND sn.state<>'deleting'), 0)
  AS INTEGER) AS storage_mib;
