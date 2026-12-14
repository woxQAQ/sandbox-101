from __future__ import annotations

import json
import socket
import threading
from typing import Any

import pytest

from silo import (
    AsyncSiloClient,
    ClaimSandboxRequest,
    Policy,
    RetryPolicy,
    Shape,
    SiloAPIError,
    SiloClient,
    StreamOverflowError,
)
from silo.wire import Frame, FrameDecoder, encode_frame


class _FakeSiloServer:
    """Minimal raw TCP HTTP/1.1 + Upgrade: sandbox-v1 test server."""

    def __init__(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self.port = self._sock.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self.claim_attempts = 0
        self.files: dict[str, bytes] = {}
        self.sticky_head = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn: socket.socket) -> None:
        try:
            buf = bytearray()
            while b"\r\n\r\n" not in buf:
                chunk = conn.recv(4096)
                if not chunk:
                    return
                buf.extend(chunk)
            sep = buf.index(b"\r\n\r\n")
            head = bytes(buf[:sep]).decode("iso-8859-1")
            rest = bytes(buf[sep + 4 :])
            lines = head.split("\r\n")
            method, path, _ = lines[0].split(" ", 2)
            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            if path.endswith("/connect") and headers.get("upgrade", "").lower() == "sandbox-v1":
                self._serve_upgrade(conn, rest)
                return

            content_len = int(headers.get("content-length", "0"))
            body = bytearray(rest)
            while len(body) < content_len:
                chunk = conn.recv(content_len - len(body))
                if not chunk:
                    break
                body.extend(chunk)
            self._serve_http(conn, method, path, headers, bytes(body[:content_len]))
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _send_http(self, conn: socket.socket, status: int, payload: Any, extra_headers: dict[str, str] | None = None) -> None:
        body = b"" if payload is None else json.dumps(payload).encode("utf-8")
        hdrs = [
            f"HTTP/1.1 {status} OK",
            "Content-Type: application/json",
            f"Content-Length: {len(body)}",
            "Connection: close",
        ]
        for k, v in (extra_headers or {}).items():
            hdrs.append(f"{k}: {v}")
        conn.sendall(("\r\n".join(hdrs) + "\r\n\r\n").encode("ascii") + body)

    def _serve_http(self, conn: socket.socket, method: str, path: str, headers: dict[str, str], body: bytes) -> None:
        if method == "POST" and path == "/v1/claim":
            self.claim_attempts += 1
            if headers.get("idempotency-key") == "retry-me" and self.claim_attempts == 1:
                self._send_http(
                    conn,
                    429,
                    {"code": "resource_exhausted", "message": "busy"},
                    {"Should-Retry": "true", "Retry-After": "0.01"},
                )
                return
            if headers.get("idempotency-key") == "unknown-outcome":
                self._send_http(
                    conn,
                    503,
                    {"code": "result_unknown", "message": "uncertain"},
                    {"Should-Retry": "false"},
                )
                return
            if headers.get("idempotency-key") == "unclassified-500":
                self._send_http(conn, 500, {"code": "internal", "message": "boom"})
                return
            req = json.loads(body.decode("utf-8"))
            self._send_http(
                conn,
                201,
                {
                    "sandbox": {
                        "id": "sb-1",
                        "tenant_id": "t1",
                        "state": "running",
                        "image": req.get("image", "img"),
                        "shape": req.get("shape", {"vcpus": 1, "memory_mib": 128, "disk_mib": 64}),
                        "deadline": "2030-01-01T00:00:00Z",
                        "paused_until": "0001-01-01T00:00:00Z",
                        "ttl_seconds": 300,
                        "on_expire": "kill",
                        "auto_renew": False,
                        "metadata": req.get("metadata") or {},
                        "policy": req.get("policy") or {"mode": "none"},
                        "config_revision": 1,
                        "creation_epoch": "ep-1",
                        "created_at": "2026-01-01T00:00:00Z",
                    },
                    "token": "sb_tok_1",
                },
            )
            return
        if method == "POST" and "/preview" in path:
            self._send_http(conn, 200, {"url": "/preview/signed.sig/"})
            return
        self._send_http(conn, 404, {"code": "not_found", "message": "not found"}, {"Should-Retry": "false"})

    def _serve_upgrade(self, conn: socket.socket, initial: bytes) -> None:
        resp = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: sandbox-v1\r\n\r\n"
        if self.sticky_head:
            # Send 101 + extra raw head bytes in the exact same TCP packet.
            conn.sendall(resp + b"STICKY_HEAD_BYTES")
            return
        conn.sendall(resp)
        dec = FrameDecoder(initial)
        write_bufs: dict[str, tuple[str, bytearray]] = {}
        while True:
            frames = dec.drain()
            if not frames:
                chunk = conn.recv(65536)
                if not chunk:
                    return
                frames = dec.feed(chunk)
            for frame in frames:
                if frame.method == "port_forward":
                    # Glue ready frame + initial raw banner in one TCP packet to test leftover head preservation.
                    conn.sendall(encode_frame(Frame(id=frame.id, method="port_forward", params={"ready": True}, eof=False)) + b"banner:")
                    # Echo after client half-closes write side.
                    incoming = bytearray()
                    while True:
                        c = conn.recv(4096)
                        if not c:
                            break
                        incoming.extend(c)
                    conn.sendall(b"echo:" + bytes(incoming))
                    conn.shutdown(socket.SHUT_WR)
                    return
                if frame.method == "info":
                    conn.sendall(encode_frame(Frame(id=frame.id, method="info", params={"protocol": 1, "active": True}, eof=True)))
                elif frame.method == "flood":
                    for i in range(12):
                        conn.sendall(encode_frame(Frame(id=frame.id, method="flood", params={"stream": "stdout", "sequence": i}, data=b"x" * 16, eof=False)))
                    conn.sendall(encode_frame(Frame(id=frame.id, method="flood", params={"exit_code": 0}, eof=True)))
                elif frame.method == "exec":
                    conn.sendall(encode_frame(Frame(id=frame.id, method="exec", params={"started": True, "process_id": "p1", "pid": 123}, eof=False)))
                    conn.sendall(encode_frame(Frame(id=frame.id, method="exec", params={"stream": "stdout", "sequence": 1}, data=b"hello\n", eof=False)))
                    conn.sendall(encode_frame(Frame(id=frame.id, method="exec", params={"exit_code": 0, "process_id": "p1"}, eof=True)))
                elif frame.method == "fs_write":
                    target = str((frame.params or {})["path"])
                    buf = bytearray(frame.data)
                    if frame.eof:
                        self.files[target] = bytes(buf)
                        conn.sendall(encode_frame(Frame(id=frame.id, method="fs_write", params={"bytes": str(len(buf))}, eof=True)))
                    else:
                        write_bufs[frame.id] = (target, buf)
                elif frame.method == "" and frame.id in write_bufs:
                    target, buf = write_bufs[frame.id]
                    buf.extend(frame.data)
                    if frame.eof:
                        del write_bufs[frame.id]
                        self.files[target] = bytes(buf)
                        conn.sendall(encode_frame(Frame(id=frame.id, method="fs_write", params={"bytes": str(len(buf))}, eof=True)))
                elif frame.method == "fs_read":
                    target = str((frame.params or {})["path"])
                    data = self.files[target]
                    conn.sendall(encode_frame(Frame(id=frame.id, method="fs_read", data=data, eof=False)))
                    conn.sendall(encode_frame(Frame(id=frame.id, method="fs_read", params={"bytes": str(len(data))}, eof=True)))
                elif frame.method == "fs_stat":
                    target = str((frame.params or {})["path"])
                    conn.sendall(
                        encode_frame(
                            Frame(
                                id=frame.id,
                                method="fs_stat",
                                params={
                                    "path": target,
                                    "size": "9007199254740995",
                                    "mode": 420,
                                    "uid": 1000,
                                    "gid": 1000,
                                    "mtime_seconds": 1700000000,
                                    "directory": False,
                                    "symlink": False,
                                },
                                eof=True,
                            )
                        )
                    )


def test_sync_client_retries_wire_files_overflow_and_port_forward() -> None:
    srv = _FakeSiloServer()
    try:
        with SiloClient(srv.url, token="tenant_tok", retry_policy=RetryPolicy(max_attempts=3, base_delay=0.01)) as client:
            req = ClaimSandboxRequest(
                image="team/guest:v1",
                shape=Shape(1, 128, 64),
                metadata={"env": "test"},
                policy=Policy(mode="none"),
            )
            delivery = client.claim(req, idempotency_key="retry-me")
            assert delivery.sandbox.id == "sb-1"
            assert delivery.sandbox.metadata == {"env": "test"}
            assert srv.claim_attempts == 2

            # result_unknown must NEVER be retried.
            srv.claim_attempts = 0
            with pytest.raises(SiloAPIError) as ei:
                client.claim(req, idempotency_key="unknown-outcome")
            assert ei.value.code == "result_unknown"
            assert ei.value.should_retry is False
            assert srv.claim_attempts == 1

            # 500 without Should-Retry preserves None and never retries.
            srv.claim_attempts = 0
            with pytest.raises(SiloAPIError) as ei2:
                client.claim(req, idempotency_key="unclassified-500")
            assert ei2.value.should_retry is None
            assert srv.claim_attempts == 1

            # Multi-chunk fs_write (>64 KiB) + fs_read + large int fs_stat + exec.
            big = b"A" * (70 * 1024)
            with client.connect("sb-1") as conn:
                assert conn.info()["active"] is True
                written = conn.fs_write("/home/sandbox/big.bin", big, mode=0o644)
                assert written == len(big)
                assert conn.fs_read("/home/sandbox/big.bin") == big
                st = conn.fs_stat("/home/sandbox/big.bin")
                assert st.size == 9007199254740995
                res = conn.exec_run("echo hi")
                assert res.exit_code == 0
                assert res.stdout == b"hello\n"

            # Overflow on RPC #1 must not stall RPC #2 (info) on the same connection.
            with client.connect("sb-1", max_queue=2) as conn:
                rpc_id, slot = conn._allocate_call()
                conn._send_frame(Frame(id=rpc_id, method="flood", eof=True))
                # RPC #2 succeeds even though RPC #1 is never consumed and overflows its queue.
                assert conn.info()["active"] is True
                with pytest.raises(StreamOverflowError):
                    while True:
                        item = slot.queue.get(timeout=2)
                        if isinstance(item, Exception):
                            raise item

            # Sticky 101 + head bytes in same TCP packet must be preserved intact.
            from silo.transport import open_upgrade_sync

            srv.sticky_head = True
            sock, head = open_upgrade_sync(srv.url, "sb-1", "tenant_tok")
            sock.close()
            assert head == b"STICKY_HEAD_BYTES"
            srv.sticky_head = False

            # Dedicated port_forward with glued ready+banner and TCP half-close.
            with client.port_forward("sb-1", 8080) as pf:
                pf.write(b"ping-payload")
                pf.close_write()
                assert pf.read_all() == b"banner:echo:ping-payload"
    finally:
        srv.close()


@pytest.mark.asyncio
async def test_async_client_upgrade_exec_and_port_forward() -> None:
    srv = _FakeSiloServer()
    try:
        async with AsyncSiloClient(srv.url, token="tenant_tok") as client:
            delivery = await client.claim(
                ClaimSandboxRequest(image="team/guest:v1", shape=Shape(1, 128, 64), policy=Policy(mode="none"))
            )
            sb = client.sandbox(delivery.sandbox.id, token=delivery.token)
            link = await sb.preview(port=8000)
            assert link.url == "/preview/signed.sig/"

            async with await sb.connect() as conn:
                assert (await conn.info())["active"] is True
                res = await conn.exec_run("echo async")
                assert res.exit_code == 0
                assert res.stdout == b"hello\n"

            async with await sb.port_forward(8080) as pf:
                await pf.write(b"async-ping")
                pf.close_write()
                assert await pf.read_all() == b"banner:echo:async-ping"
    finally:
        srv.close()
