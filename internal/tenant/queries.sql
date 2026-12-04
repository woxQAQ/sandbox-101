-- name: TenantForToken :one
SELECT id FROM tenants WHERE token_hash=?;

-- name: GetTenantLimits :one
SELECT max_sandboxes,max_storage_mib FROM tenants WHERE id=?;

-- name: PutTenant :execrows
INSERT INTO tenants (id,token_hash,max_sandboxes,max_storage_mib) VALUES(?,?,?,?)
ON CONFLICT(id) DO UPDATE SET token_hash=excluded.token_hash,max_sandboxes=excluded.max_sandboxes,max_storage_mib=excluded.max_storage_mib;

-- name: CountStorageCost :one
SELECT COUNT(*) FROM quota_resources WHERE tenant_id=? AND kind=? AND resource_key=? AND storage_mib=? AND source_operation_id=?;

-- name: CountCost :one
SELECT COUNT(*) FROM quota_resources WHERE kind=? AND resource_key=?;

-- name: CountMatchingCost :one
SELECT COUNT(*) FROM quota_resources WHERE tenant_id=? AND kind=? AND resource_key=?
AND storage_mib=? AND sandbox_slots=? AND source_operation_id=?;

-- name: GetFundedUsage :one
SELECT CAST(SUM(storage_mib) AS INTEGER) AS storage_mib,CAST(SUM(sandbox_slots) AS INTEGER) AS sandbox_slots FROM quota_resources WHERE tenant_id=?;

-- name: GetUsage :one
SELECT CAST(COALESCE(SUM(sandbox_slots),0) AS INTEGER) AS slots,
CAST(COALESCE(SUM(storage_mib),0) AS INTEGER) AS storage_mib
FROM quota_resources WHERE tenant_id=?;

-- name: InsertCost :execrows
INSERT INTO quota_resources(tenant_id,kind,resource_key,sandbox_slots,storage_mib,source_operation_id) VALUES(?,?,?,?,?,?);

-- name: ChargeWarmSlot :execrows
UPDATE quota_resources SET sandbox_slots=1 WHERE tenant_id=? AND kind='sandbox_slot' AND resource_key=? AND sandbox_slots=0 AND storage_mib=0 AND source_operation_id=?;

-- name: DeleteCostAtKey :execrows
DELETE FROM quota_resources WHERE tenant_id=? AND kind=? AND resource_key=?;

-- name: DeleteMatchingCost :execrows
DELETE FROM quota_resources WHERE tenant_id=? AND kind=? AND resource_key=? AND sandbox_slots=? AND storage_mib=? AND source_operation_id=?;

-- name: DeleteCost :execrows
DELETE FROM quota_resources WHERE tenant_id=? AND kind=? AND resource_key=? AND source_operation_id=?;
