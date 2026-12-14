from __future__ import annotations

import asyncio
import os

from silo import AsyncSiloClient, SiloClient


def main() -> None:
    url = os.environ["SILO_ENDPOINT"]
    token = os.environ["SILO_TOKEN"]
    sandbox_id = os.environ["SILO_SANDBOX_ID"]
    path = os.path.join(os.environ["SILO_WORK_DIR"], "native-py.bin")

    with SiloClient(url, token) as client:
        with client.connect(sandbox_id) as conn:
            assert conn.info()["portal"] == "workload"
            res = conn.exec_run("printf 'py-out'; printf 'py-err' >&2")
            assert res.exit_code == 0, res
            assert res.stdout == b"py-out", res.stdout
            assert res.stderr == b"py-err", res.stderr

            payload = b"0123456789abcdef" * 5000
            assert conn.fs_write(path, payload, mode=0o644) == len(payload)
            assert conn.fs_read(path) == payload
            assert conn.fs_stat(path).size == len(payload)

    async def run_async() -> None:
        async with AsyncSiloClient(url, token) as client:
            async with await client.connect(sandbox_id) as conn:
                res = await conn.exec_run("echo async-ok")
                assert res.exit_code == 0 and res.stdout.strip() == b"async-ok"

    asyncio.run(run_async())


if __name__ == "__main__":
    main()
