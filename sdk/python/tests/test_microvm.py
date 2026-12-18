"""Drive the same native client against a real node before and after SIGKILL."""

import asyncio
import os
import subprocess
import sys
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

import silo as s


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_microvm(mode):
    subprocess.run(
        [
            "go",
            "test",
            "-count=1",
            "-overlay=../sdk/python/tests/testdata/overlay.json",
            "node_test.go",
            "image_test.go",
            "egress_test.go",
            "lifecycle_test.go",
        ],
        cwd=Path(__file__).resolve().parents[3] / "e2e",
        env={
            **os.environ,
            "SILO_SDK_RUNTIME": sys.executable,
            "SILO_SDK_CASE": str(Path(__file__).resolve()),
            "SILO_SDK_MODE": mode,
        },
        check=True,
    )


def token(root, namespace="sdk", actions=None):
    expires = datetime.now(UTC) + timedelta(minutes=5)
    return s.mint_capability(
        (root / "seed").read_bytes(),
        s.Capability(
            kid="e2e",
            ns=namespace,
            exp=expires.isoformat(),
            act=actions or list(s.Action),
        ),
    )


def policy(key, namespace):
    host = "upstream.test"
    bundle = s.SecretBundle(
        [
            s.SecretRule(
                host,
                s.SecretInjectionKind.HEADER,
                os.environ["SILO_SDK_HEADER"],
                header="Authorization",
            ),
            s.SecretRule(
                host,
                s.SecretInjectionKind.PLACEHOLDER,
                os.environ["SILO_SDK_TOKEN"],
                placeholder="TOKEN_SLOT",
            ),
        ]
    )
    return s.EgressSpec(
        [host], s.seal_secret_bundle_for_namespace(key, namespace, bundle)
    )


async def call(fn, *args):
    # Exercise the synchronous API on independent threads as well as the
    # native coroutine implementation, including overlapping session calls.
    if os.environ["SILO_SDK_MODE"] == "sync":
        return await asyncio.to_thread(fn, *args)
    return await fn(*args)


async def workload(client, sid):
    session = await call(client.open_session, sid)
    try:
        shell = await call(
            session.create_shell_session,
            s.SessionCreateRequest(env={"VALUE": "inside"}),
        )
        info, result = await asyncio.gather(
            call(session.info),
            call(session.exec, s.ExecRequest('printf %s "$VALUE"', session_id=shell)),
        )
        assert info.sandbox_id == sid and info.active
        assert result.exit_code == 0 and result.stdout == b"inside"
        await call(session.remove_shell_session, s.SessionRemoveRequest(shell))
        probe = await call(session.exec, s.ExecRequest("/usr/bin/fixture", ["reflect"]))
        assert probe.exit_code == 0 and probe.stdout.endswith(b"body=[REDACTED]")
        await files(session)
        await ports(client, sid, session)
    finally:
        await call(session.close)


async def files(session):
    directory = "/workspace/sdk"
    path = directory + "/data"
    data = bytes(range(256)) * 600
    await call(session.fs_mkdir, s.FSPathRequest(directory))
    await call(session.fs_write, s.FSWriteRequest(path, 0o600, True), data)
    stat, content = await asyncio.gather(
        call(session.fs_stat, s.FSPathRequest(path)),
        call(session.fs_read, s.FSReadRequest(path)),
    )
    assert stat.size == len(data) and content == data
    await call(session.fs_rename, s.FSRenameRequest(path, path + "2"))
    entries = await call(session.fs_list, s.FSPathRequest(directory))
    assert [e.name for e in entries] == ["data2"]
    await call(session.fs_rm, s.FSRmRequest(directory, True))


async def ports(client, sid, session):
    with pytest.raises(s.WorkloadPortRefusedError) as refused:
        await call(client.open_port, sid, 8181)
    assert refused.value.port == 8181
    pty = await call(
        session.open_pty,
        s.PTYOpenRequest("/usr/bin/fixture", ["echo"], cols=80, rows=24),
    )
    try:
        await call(pty.resize, 90, 30)
        banner = b""
        while b"\n" not in banner:
            chunk = await call(pty.read)
            assert chunk
            banner += chunk
        assert banner.strip() == b"READY"
        stream = await call(client.open_port, sid, 8181)
        try:
            await call(stream.write, b"ping\x00")
            await call(stream.close_write)
            received = b""
            while chunk := await call(stream.read):
                received += chunk
            assert received == b"ping\x00end"
        finally:
            await call(stream.close)
        assert await call(pty.wait, 10) == 0
    finally:
        await call(pty.close)


async def exercise(root, admin, client, other, narrow):
    await call(client.healthz)
    status = await call(admin.get_node_status)
    assert status.healthy
    image = await call(
        admin.import_image, s.ImportImageRequest(os.environ["SILO_SDK_IMAGE"])
    )
    assert (await call(admin.get_image, image.digest)) == image
    assert (
        image
        in (
            await call(admin.list_images, s.ListImagesRequest([s.ImageState.READY]))
        ).images
    )
    source = s.SandboxSource(s.SandboxSourceKind.IMAGE, image.digest)
    labels = {"project": "a=b+c", "region": "a&b"}
    req = s.CreateSandboxRequest(
        source,
        s.Shape(1, 384, 128),
        s.LifecyclePolicy(s.ExpireAction.DESTROY),
        300,
        labels,
    )
    options = s.CallOptions(idempotency_key="create")
    parent = await call(client.create_sandbox, req, options)
    assert await call(client.create_sandbox, req, options) == parent
    sid = parent.id
    with pytest.raises(s.SiloAPIError) as hidden:
        await call(other.get_sandbox, sid)
    assert hidden.value.code == s.ErrorCode.NOT_FOUND
    with pytest.raises(s.SiloAPIError) as forbidden:
        await call(narrow.open_session, sid)
    assert forbidden.value.code == s.ErrorCode.FORBIDDEN
    renewed = await call(
        client.renew_sandbox, s.RenewSandboxRequest(sid, 600, parent.revision)
    )
    with pytest.raises(s.SiloAPIError) as stale:
        await call(
            client.destroy_sandbox, s.DestroySandboxRequest(sid, parent.revision)
        )
    assert stale.value.code == s.ErrorCode.CONFLICT
    with pytest.raises(s.SiloAPIError) as rejected:
        await call(
            client.set_egress,
            s.SetEgressRequest(
                sid, policy(status.egress_public_key, "other"), renewed.revision
            ),
        )
    assert rejected.value.code == s.ErrorCode.INVALID_INPUT
    active = await call(
        client.set_egress,
        s.SetEgressRequest(
            sid, policy(status.egress_public_key, "sdk"), renewed.revision
        ),
    )
    child = await call(client.fork_sandbox, s.ForkSandboxRequest(sid, 300))
    page = await call(
        client.list_sandboxes,
        s.ListSandboxesRequest(labels, [s.SandboxState.RUNNING, s.SandboxState.PAUSED]),
    )
    assert page.sandboxes == [active]
    await workload(client, child.id)
    await call(
        client.destroy_sandbox, s.DestroySandboxRequest(child.id, child.revision)
    )
    snap = await call(client.capture_snapshot, s.CaptureSnapshotRequest(sid))
    assert await call(client.get_snapshot, snap.id) == snap
    assert (
        await call(client.list_snapshots, s.ListSnapshotsRequest(sid))
    ).snapshots == [snap]
    await call(client.delete_snapshot, s.DeleteSnapshotRequest(snap.id))
    paused = await call(
        client.pause_sandbox, s.PauseSandboxRequest(sid, active.revision)
    )
    resumed = await call(
        client.resume_sandbox, s.ResumeSandboxRequest(sid, paused.revision)
    )
    assert (
        resumed.state == s.SandboxState.RUNNING
        and resumed.revision == active.revision + 2
    )
    assert (await call(admin.set_draining, s.SetDrainingRequest(True))).draining
    (root / "sandbox").write_text(sid)


async def recover(root, admin, client, target):
    sid = (root / "sandbox").read_text()
    with pytest.raises(s.SiloAPIError) as lost:
        await call(
            client.capture_snapshot,
            s.CaptureSnapshotRequest(sid),
            s.CallOptions(idempotency_key="crash"),
        )
    assert s.is_outcome_unknown(lost.value) and not s.is_retryable(lost.value)
    assert lost.value.target_id == target
    parent = await call(client.get_sandbox, sid)
    await call(client.destroy_sandbox, s.DestroySandboxRequest(sid, parent.revision))
    await call(admin.delete_image, s.DeleteImageRequest(parent.source.id))


async def main():
    root = Path(os.environ["SILO_E2E_ROOT"])
    url = os.environ["SILO_SDK_URL"]
    sync = os.environ["SILO_SDK_MODE"] == "sync"
    business = s.SiloClient if sync else s.AsyncSiloClient
    local = s.AdminClient if sync else s.AsyncAdminClient
    async with AsyncExitStack() as stack:

        async def enter(resource):
            if sync:
                return stack.enter_context(resource)
            return await stack.enter_async_context(resource)

        admin = await enter(local(str(root / "admin.sock")))
        client = await enter(business(url, token(root)))
        if target := os.environ["SILO_SDK_TARGET"]:
            await recover(root, admin, client, target)
        else:
            other = await enter(business(url, token(root, "other")))
            narrow = await enter(
                business(url, token(root, actions=[s.Action.SANDBOX_READ]))
            )
            await exercise(root, admin, client, other, narrow)


if __name__ == "__main__":
    asyncio.run(main())
