from __future__ import annotations

from typing import Self

import httpx

from ._http import HTTP, AsyncHTTP, list_query, segment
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

_IMAGES = "/v1/admin/images"


class AdminClient:
    """Synchronous local Unix domain socket administration client (SO_PEERCRED)."""

    def __init__(
        self,
        socket_path: str,
        *,
        timeout: float = 30.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._http = HTTP(timeout, uds=socket_path)

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def get_node_status(self, options: CallOptions | None = None) -> NodeStatus:
        return self._http.call("GET", "/v1/admin/status", NodeStatus, options)

    def set_draining(
        self,
        req: SetDrainingRequest,
        options: CallOptions | None = None,
    ) -> NodeStatus:
        return self._http.call("POST", "/v1/admin/drain", NodeStatus, options, body=req)

    def import_image(
        self,
        req: ImportImageRequest,
        options: CallOptions | None = None,
    ) -> Image:
        """Import a local OCI artifact (.tar/.tar.gz/.tar.zst or layout dir) or refresh a remote OCI reference."""
        return self._http.call("POST", _IMAGES, Image, options, body=req)

    def get_image(
        self,
        digest: str,
        options: CallOptions | None = None,
    ) -> Image:
        return self._http.call("GET", f"{_IMAGES}/{segment(digest)}", Image, options)

    def list_images(
        self,
        req: ListImagesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListImagesResponse:
        return self._http.call(
            "GET", _IMAGES, ListImagesResponse, options, query=list_query(req)
        )

    def delete_image(
        self,
        req: DeleteImageRequest,
        options: CallOptions | None = None,
    ) -> None:
        return self._http.call(
            "DELETE", f"{_IMAGES}/{segment(req.digest)}", None, options
        )


class AsyncAdminClient:
    """Asynchronous local Unix domain socket administration client (SO_PEERCRED)."""

    def __init__(
        self,
        socket_path: str,
        *,
        timeout: float = 30.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._http = AsyncHTTP(timeout, uds=socket_path)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def get_node_status(self, options: CallOptions | None = None) -> NodeStatus:
        return await self._http.call("GET", "/v1/admin/status", NodeStatus, options)

    async def set_draining(
        self,
        req: SetDrainingRequest,
        options: CallOptions | None = None,
    ) -> NodeStatus:
        return await self._http.call(
            "POST", "/v1/admin/drain", NodeStatus, options, body=req
        )

    async def import_image(
        self,
        req: ImportImageRequest,
        options: CallOptions | None = None,
    ) -> Image:
        return await self._http.call("POST", _IMAGES, Image, options, body=req)

    async def get_image(
        self,
        digest: str,
        options: CallOptions | None = None,
    ) -> Image:
        return await self._http.call(
            "GET", f"{_IMAGES}/{segment(digest)}", Image, options
        )

    async def list_images(
        self,
        req: ListImagesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListImagesResponse:
        return await self._http.call(
            "GET", _IMAGES, ListImagesResponse, options, query=list_query(req)
        )

    async def delete_image(
        self,
        req: DeleteImageRequest,
        options: CallOptions | None = None,
    ) -> None:
        return await self._http.call(
            "DELETE", f"{_IMAGES}/{segment(req.digest)}", None, options
        )
