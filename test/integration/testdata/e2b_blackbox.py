from __future__ import annotations

import os

import httpx
from e2b import Sandbox
from e2b.sandbox.sandbox_api import SandboxQuery


def main() -> None:
    e2b_url = os.environ["E2B_API_URL"]
    protected_url = os.environ["E2B_PROTECTED_URL"]
    work_dir = os.environ["SILO_WORK_DIR"]
    user_port = os.environ["E2B_USER_PORT"]
    shell = ["/bin/bash", "-l", "-c"] if os.path.exists("/bin/bash") else ["/bin/sh", "-c"]

    sbx = Sandbox.create(
        template="base",
        timeout=180,
        metadata={"suite": "py-blackbox"},
        envs={"E2B_TEST": "ok"},
    )
    assert sbx.is_running()

    items = Sandbox.list(query=SandboxQuery(metadata={"suite": "py-blackbox"})).next_items()
    assert any(item.sandbox_id == sbx.sandbox_id for item in items), items

    # Shorten timeout & verify original cached envdAccessToken keeps working.
    sbx.set_timeout(90)
    res = sbx.commands.run("printf 'py-cmd-out'; printf 'py-cmd-err' >&2", shell=shell)
    assert res.exit_code == 0, res
    assert res.stdout == "py-cmd-out", repr(res.stdout)
    assert res.stderr == "py-cmd-err", repr(res.stderr)

    # Interactive stdin + send_stdin + close_stdin (command blocks until EOF).
    handle = sbx.commands.run(
        'while read line; do printf "%s\\n" "$line"; done',
        stdin=True,
        background=True,
        shell=shell,
    )
    sbx.commands.send_stdin(handle.pid, "stdin-line\n")
    sbx.commands.close_stdin(handle.pid)
    out = handle.wait()
    assert "stdin-line" in out.stdout, out

    if os.path.exists("/bin/bash"):
        pty_chunks: list[bytes] = []
        pty_handle = sbx.pty.create(cols=80, rows=24, on_data=pty_chunks.append)
        sbx.pty.resize(pty_handle.pid, cols=100, rows=30)
        sbx.pty.send_stdin(pty_handle.pid, b"echo PTY_OK\nexit\n")
        assert pty_handle.wait().exit_code == 0
        assert b"PTY_OK" in b"".join(pty_chunks)

    # Filesystem write (0644) / read / info / list / mkdir / rename / remove.
    f1 = os.path.join(work_dir, "hello.txt")
    f2 = os.path.join(work_dir, "renamed.txt")
    sbx.files.write(f1, "e2b-file-body")
    assert sbx.files.read(f1) == "e2b-file-body"
    info = sbx.files.get_info(f1)
    assert info.size == len("e2b-file-body")
    assert (info.mode & 0o777) == 0o644, oct(info.mode)
    assert any(e.path == f1 for e in sbx.files.list(work_dir))
    sbx.files.make_dir(os.path.join(work_dir, "subdir"))
    sbx.files.rename(f1, f2)
    assert sbx.files.exists(f2) and not sbx.files.exists(f1)
    sbx.files.remove(f2)
    assert not sbx.files.exists(f2)

    # Unauthenticated user-port forwarding (AllowPublicPorts=true).
    r = httpx.get(e2b_url, headers={"E2b-Sandbox-Id": sbx.sandbox_id, "E2b-Sandbox-Port": user_port})
    assert r.status_code == 200 and r.text == "hello-user-port", (r.status_code, r.text)

    # Protected user-port forwarding (AllowPublicPorts=false).
    sbx_priv = Sandbox.create(template="base", timeout=60, api_url=protected_url, sandbox_url=protected_url)
    assert sbx_priv.traffic_access_token
    r_unauth = httpx.get(protected_url, headers={"E2b-Sandbox-Id": sbx_priv.sandbox_id, "E2b-Sandbox-Port": user_port})
    assert r_unauth.status_code == 401
    r_auth = httpx.get(
        protected_url,
        headers={
            "E2b-Sandbox-Id": sbx_priv.sandbox_id,
            "E2b-Sandbox-Port": user_port,
            "E2b-Traffic-Access-Token": sbx_priv.traffic_access_token,
        },
    )
    assert r_auth.status_code == 200 and r_auth.text == "hello-user-port"
    assert sbx_priv.kill() is True

    assert sbx.kill() is True
    assert Sandbox.kill(sbx.sandbox_id) is False


if __name__ == "__main__":
    main()
