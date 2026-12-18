from __future__ import annotations

import httpx

from .types import (
    CallOptions,
    DeleteImageRequest,
    Image,
    ImportImageRequest,
    ListImagesRequest,
    ListImagesResponse,
    NodeStatus,
    SetDrainingRequest,
)


class AdminClient:
    """Synchronous local Unix domain socket administration client (SO_PEERCRED)."""

    def __init__(
        self,
        socket_path: str,
        *,
        timeout: float = 30.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")

    def close(self) -> None:
        raise NotImplementedError("unimplemented")

    def __enter__(self) -> AdminClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def get_node_status(self, options: CallOptions | None = None) -> NodeStatus:
        raise NotImplementedError("unimplemented")

    def set_draining(
        self,
        req: SetDrainingRequest,
        options: CallOptions | None = None,
    ) -> NodeStatus:
        raise NotImplementedError("unimplemented")

    def import_image(
        self,
        req: ImportImageRequest,
        options: CallOptions | None = None,
    ) -> Image:
        raise NotImplementedError("unimplemented")

    def get_image(
        self,
        digest: str,
        options: CallOptions | None = None,
    ) -> Image:
        raise NotImplementedError("unimplemented")

    def list_images(
        self,
        req: ListImagesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListImagesResponse:
        raise NotImplementedError("unimplemented")

    def delete_image(
        self,
        req: DeleteImageRequest,
        options: CallOptions | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")


class AsyncAdminClient:
    """Asynchronous local Unix domain socket administration client (SO_PEERCRED)."""

    def __init__(
        self,
        socket_path: str,
        *,
        timeout: float = 30.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")

    async def aclose(self) -> None:
        raise NotImplementedError("unimplemented")

    async def __aenter__(self) -> AsyncAdminClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def get_node_status(self, options: CallOptions | None = None) -> NodeStatus:
        raise NotImplementedError("unimplemented")

    async def set_draining(
        self,
        req: SetDrainingRequest,
        options: CallOptions | None = None,
    ) -> NodeStatus:
        raise NotImplementedError("unimplemented")

    async def import_image(
        self,
        req: ImportImageRequest,
        options: CallOptions | None = None,
    ) -> Image:
        raise NotImplementedError("unimplemented")

    async def get_image(
        self,
        digest: str,
        options: CallOptions | None = None,
    ) -> Image:
        raise NotImplementedError("unimplemented")

    async def list_images(
        self,
        req: ListImagesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListImagesResponse:
        raise NotImplementedError("unimplemented")

    async def delete_image(
        self,
        req: DeleteImageRequest,
        options: CallOptions | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")
