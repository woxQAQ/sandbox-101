# `internal/image` 契约

`internal/image` 拥有 `images` 与 `image_caches` 表，同步编排 `internal/host/erofs` 完成 OCI 镜像导入、层缓存复用、目录查询与安全清理。

- 导入前写入 `images(state='importing')`，产物校验并原子发布后置为 `ready`；失败或崩溃残留标记为 `deleting`，由统一清理器经 `SafeRemoveTree` 幂等回收。
