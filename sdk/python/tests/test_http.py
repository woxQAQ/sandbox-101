import asyncio
import json
import ssl
import subprocess
from contextlib import asynccontextmanager
from email.parser import BytesHeaderParser

import httpx
import pytest

import silo as s


@pytest.mark.parametrize("key", ["", "stable"])
def test_write_replay_stops_at_unknown_outcome(key):
    requests = []

    def reply(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(
                503, json={"code": "Unavailable", "recovery": "Retryable"}
            )
        return httpx.Response(
            504,
            json={
                "code": "OutcomeUnknown",
                "recovery": "OutcomeUnknown",
                "target_id": "box-17",
                "request_id": "trace",
                "message": "Authorization: secret",
            },
        )

    with httpx.Client(transport=httpx.MockTransport(reply)) as http:
        with (
            s.SiloClient(
                "https://node",
                "cap",
                http_client=http,
                retry_policy=s.RetryPolicy(base_delay_ms=0),
            ) as client,
            pytest.raises(s.SiloAPIError) as failure,
        ):
            client.set_egress(
                s.SetEgressRequest("box-17", s.EgressSpec([], b"\xfb\xff"), 7),
                s.CallOptions(key, "trace"),
            )
        assert not http.is_closed
    error = failure.value
    if not key:
        assert len(requests) == 1 and s.is_retryable(error)
        return
    assert len(requests) == 2
    first, second = requests
    assert first.content == second.content
    assert json.loads(first.content) == {
        "sandbox_id": "box-17",
        "expected_revision": 7,
        "egress": {"allowed_hosts": [], "sealed_blob": "+/8="},
    }
    for request in requests:
        assert request.headers["Idempotency-Key"] == key
        assert request.headers["X-Request-Id"] == "trace"
    assert s.is_outcome_unknown(error) and not s.is_retryable(error)
    assert (error.target_id, error.request_id, error.status_code) == (
        "box-17",
        "trace",
        504,
    )
    assert "secret" not in str(error)


@pytest.mark.parametrize("timeout,attempts", [(None, 2), (0.5, 1)])
def test_retry_budget_limits_replay(timeout, attempts):
    requests = []

    def unavailable(request):
        requests.append(request)
        return httpx.Response(
            503,
            json={
                "code": "Unavailable",
                "recovery": "Retryable",
                "retry_after_ms": 1000,
            },
        )

    policy = s.RetryPolicy(max_attempts=2, max_delay_ms=0 if timeout is None else 2000)
    with (
        httpx.Client(transport=httpx.MockTransport(unavailable)) as http,
        s.SiloClient(
            "https://node", "cap", http_client=http, retry_policy=policy
        ) as client,
        pytest.raises(s.SiloAPIError if timeout is None else s.SiloTransportError),
    ):
        client.list_sandboxes(options=s.CallOptions(timeout=timeout))
    assert len(requests) == attempts


async def test_read_retries_with_filters_and_decodes_page():
    requests = []

    def reply(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(
                503, json={"code": "Exhausted", "recovery": "Retryable"}
            )
        return httpx.Response(
            200,
            json={
                "snapshots": [
                    {
                        "id": "snap",
                        "namespace": "ns",
                        "state": "ready",
                        "image_digest": "sha256:abc",
                        "shape": {"vcpus": 1, "memory_mib": 128, "disk_mib": 32},
                        "compat_fingerprint": "node",
                        "size_bytes": 100,
                        "created_at": "2026-01-01T00:00:00Z",
                    }
                ],
                "next_cursor": "next",
            },
        )

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http,
        s.AsyncSiloClient(
            "https://node",
            "cap",
            http_client=http,
            retry_policy=s.RetryPolicy(base_delay_ms=0),
        ) as client,
    ):
        page = await client.list_snapshots(
            s.ListSnapshotsRequest(
                "box", [s.SnapshotState.READY, s.SnapshotState.CAPTURING], 1, "a+b"
            )
        )
    first, second = requests
    assert first.url == second.url
    assert first.url.params.get_list("state") == ["ready", "capturing"]
    assert (
        first.url.params["cursor"] == "a+b"
        and first.url.params["source_sandbox_id"] == "box"
    )
    assert page.next_cursor == "next"
    assert page.snapshots[0].state is s.SnapshotState.READY
    assert page.snapshots[0].shape.memory_mib == 128


@pytest.mark.parametrize(
    "status,recovery", [(307, "Retryable"), (409, "NonRetryable"), (409, "Retryable")]
)
async def test_reject_redirect_and_inconsistent_recovery(status, recovery):
    requests = []

    def reply(request):
        requests.append(request)
        return httpx.Response(
            status,
            headers={"Location": "/elsewhere"},
            json={
                "code": "Unavailable" if status == 307 else "Conflict",
                "recovery": recovery,
            },
        )

    async with (
        httpx.AsyncClient(
            transport=httpx.MockTransport(reply), follow_redirects=True
        ) as http,
        s.AsyncSiloClient("https://node", "cap", http_client=http) as client,
    ):
        expected = (
            s.SiloAPIError if recovery == "NonRetryable" else s.SiloTransportError
        )
        with pytest.raises(expected):
            await client.get_sandbox("box")
    assert len(requests) == 1 and requests[0].headers["Authorization"] == "Bearer cap"


def response(status, obj):
    body = json.dumps(obj).encode()
    return (
        f"HTTP/1.1 {status} Reply\r\nContent-Length: {len(body)}\r\n\r\n".encode()
        + body
    )


@asynccontextmanager
async def listener(*responses, tls=None, uds=None):
    requests = []

    async def handle(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            headers = BytesHeaderParser().parsebytes(head.split(b"\r\n", 1)[1])
            body = await reader.readexactly(int(headers.get("Content-Length", 0)))
            requests.append(head + body)
            writer.write(responses[min(len(requests), len(responses)) - 1])
            await writer.drain()
        finally:
            writer.close()

    if uds:
        server = await asyncio.start_unix_server(handle, uds)
        base = str(uds)
    else:
        server = await asyncio.start_server(handle, "127.0.0.1", 0, ssl=tls)
        base = f"{'https' if tls else 'http'}://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    async with server:
        yield base, requests


IMAGE_TAG = "registry.example.org:5000/team/base:v2"


@pytest.mark.parametrize("reference", [IMAGE_TAG, "/srv/images/base.tar.zst"])
async def test_import_image_reference(tmp_path, reference):
    digest = "sha256:" + "a" * 64
    image = {
        "digest": digest,
        "state": "ready",
        "arch": "amd64",
        "default_guest": {},
        "size_bytes": 4096,
        "created_at": "2026-01-01T00:00:00Z",
    }
    async with (
        listener(response(200, image), uds=tmp_path / "admin.sock") as (path, requests),
        s.AsyncAdminClient(path) as admin,
    ):
        imported = await admin.import_image(s.ImportImageRequest(reference))
    (request,) = requests
    head, body = request.split(b"\r\n\r\n", 1)
    assert head.startswith(b"POST /v1/admin/images HTTP/1.1\r\n")
    assert json.loads(body) == {"reference": reference}
    assert imported.digest == digest


async def test_create_sandbox_resolves_image_tag():
    digest = "sha256:" + "b" * 64
    sandbox = {
        "id": "box",
        "namespace": "ns",
        "state": "running",
        "revision": 1,
        "source": {"kind": "image", "id": digest},
        "shape": {"vcpus": 1, "memory_mib": 384, "disk_mib": 128},
        "guest": {},
        "lifecycle": {"on_expire": "destroy"},
        "allowed_hosts": [],
        "expires_at": "2026-01-01T00:05:00Z",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
    }
    async with (
        listener(response(200, sandbox)) as (base, requests),
        s.AsyncSiloClient(base, "cap") as client,
    ):
        box = await client.create_sandbox(
            s.CreateSandboxRequest(
                s.SandboxSource(s.SandboxSourceKind.IMAGE, IMAGE_TAG),
                s.Shape(1, 384, 128),
                s.LifecyclePolicy(s.ExpireAction.DESTROY),
                300,
            )
        )
    (request,) = requests
    head, body = request.split(b"\r\n\r\n", 1)
    assert head.startswith(b"POST /v1/sandboxes HTTP/1.1\r\n")
    assert json.loads(body)["source"] == {"kind": "image", "id": IMAGE_TAG}
    assert box.source == s.SandboxSource(s.SandboxSourceKind.IMAGE, digest)


async def test_admin_stays_on_unix_socket(tmp_path):
    def forbidden(request):
        pytest.fail("administration escaped UDS")

    async with listener(
        response(200, {"images": None}), uds=tmp_path / "admin.sock"
    ) as (path, requests):
        with (
            httpx.Client(transport=httpx.MockTransport(forbidden)) as http,
            s.AdminClient(path, http_client=http) as client,
        ):
            assert (await asyncio.to_thread(client.list_images)).images == []
        async with s.AsyncAdminClient(path) as client:
            assert (await client.list_images()).images == []
    assert len(requests) == 2
    for req in requests:
        assert (
            req.startswith(b"GET /v1/admin/images HTTP/1.1")
            and b"authorization:" not in req.lower()
        )


SWITCH = (
    b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: silo-v1\r\n"
)
READY = SWITCH + b"X-Silo-Stream-Status: ready\r\n\r\nfirst"


@pytest.fixture(scope="module")
def certificate(tmp_path_factory):
    root = tmp_path_factory.mktemp("tls")
    cert, key = root / "cert.pem", root / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=node.test",
            "-addext",
            "subjectAltName=DNS:node.test",
            "-keyout",
            key,
            "-out",
            cert,
        ],
        check=True,
        capture_output=True,
    )
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    return ctx, str(cert)


@pytest.mark.parametrize("asynchronous", [True, False])
async def test_tls_verification_and_upgrade_read_ahead(certificate, asynchronous):
    ctx, cert = certificate
    async with listener(response(200, {}), READY, tls=ctx) as (base, requests):
        url = base + "/v1/sandboxes/box/session"
        wrong = s.TLSOptions(ca_file=cert)
        trusted = s.TLSOptions(ca_file=cert, server_hostname="node.test")
        if asynchronous:
            async with s.AsyncSiloClient(base, "cap", tls=wrong) as client:
                with pytest.raises(s.SiloTransportError):
                    await client.healthz()
                with pytest.raises(s.SiloTransportError):
                    await client.open_session("box")
            async with s.AsyncSiloClient(base, "cap", tls=trusted) as client:
                await client.healthz()
            stream = await s.async_open_upgrade(url, "cap", tls=trusted, timeout=2)
            try:
                assert stream.head + await stream.reader.read() == b"first"
            finally:
                stream.writer.close()
                await stream.writer.wait_closed()
        else:

            def sync():
                with s.SiloClient(base, "cap", tls=wrong) as client:
                    with pytest.raises(s.SiloTransportError):
                        client.healthz()
                    with pytest.raises(s.SiloTransportError):
                        client.open_session("box")
                with s.SiloClient(base, "cap", tls=trusted) as client:
                    client.healthz()
                stream = s.open_upgrade(url, "cap", tls=trusted, timeout=2)
                with stream.sock:
                    assert stream.sock.gettimeout() is None
                    with stream.sock.makefile("rb") as reader:
                        assert stream.head + reader.read() == b"first"

            await asyncio.to_thread(sync)
    health, session = requests
    assert b"authorization:" not in health.lower()
    assert b"authorization: bearer cap\r\n" in session.lower()


@pytest.mark.parametrize("key", ["", "wake"])
async def test_upgrade_is_not_read_only(key):
    retry = response(503, {"code": "Unavailable", "recovery": "Retryable"})
    refused = (
        SWITCH + b"X-Silo-Stream-Status: ready\r\nX-Silo-Port-Status: refused\r\n\r\n"
    )
    async with (
        listener(retry, refused) as (base, requests),
        s.AsyncSiloClient(
            base, "cap", retry_policy=s.RetryPolicy(base_delay_ms=0)
        ) as client,
    ):
        with pytest.raises(
            s.WorkloadPortRefusedError if key else s.SiloAPIError
        ) as failure:
            await client.open_port("box", 8080, s.CallOptions(key))
    if key:
        assert len(requests) == 2 and failure.value.port == 8080
        assert requests[0] == requests[1]
    else:
        assert len(requests) == 1 and s.is_retryable(failure.value)


async def test_port_handoff_survives_control_client_close():
    ready = (
        SWITCH + b"X-Silo-Stream-Status: ready\r\nX-Silo-Port-Status: ready\r\n\r\nhead"
    )
    async with listener(ready) as (base, requests):
        async with s.AsyncSiloClient(base, "cap") as client:
            stream = await client.open_port("box", 8080)
        async with stream:
            assert await stream.read(-1) == b"head"
    assert requests[0].startswith(b"GET /v1/sandboxes/box/ports/8080 HTTP/1.1")


async def test_keyed_upgrade_preserves_reconciliation_target():
    unknown = response(
        504,
        {
            "code": "OutcomeUnknown",
            "recovery": "OutcomeUnknown",
            "target_id": "box",
            "request_id": "/unsafe/path",
        },
    )
    async with listener(unknown) as (base, requests):
        with (
            s.SiloClient(base, "cap") as client,
            pytest.raises(s.SiloAPIError) as failure,
        ):
            await asyncio.to_thread(client.open_session, "box", s.CallOptions("wake"))
    assert len(requests) == 1
    assert failure.value.target_id == "box" and not failure.value.request_id


@pytest.mark.parametrize(
    "wire",
    [
        READY.replace(b"Connection: Upgrade", b"Connection: close"),
        READY.replace(b"silo-v1", b"other"),
        READY.replace(b"Connection: Upgrade", b"Connection: Up grade"),
        READY.replace(b"HTTP/1.1", b"HTTP/1.0"),
        READY.replace(b"silo-v1", b"silo-v1\r\nUpgrade: silo-v1"),
        READY.replace(b"101", b"200"),
        SWITCH + b"X-Silo-Port-Status: ready\r\n\r\n",
        SWITCH + b"X-Silo-Stream-Status: ready\r\nX-Silo-Stream-Status: ready\r\n\r\n",
        b"HTTP/1.1 307 Redirect\r\nLocation: /other\r\n\r\n",
    ],
)
async def test_invalid_upgrade_never_hands_off_socket(wire):
    async with listener(wire) as (base, requests):
        with s.SiloClient(base, "cap") as client, pytest.raises(s.SiloTransportError):
            await asyncio.to_thread(client.open_session, "box")
    assert len(requests) == 1
