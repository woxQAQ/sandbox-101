#!/usr/bin/env python3
"""Exercise the sqlc drift gate against an owned copy of its inputs and outputs."""

from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def main():
    with tempfile.TemporaryDirectory(prefix="haven-sqlc-gate-") as temporary:
        root = Path(temporary)
        (root / "scripts").mkdir()
        shutil.copyfile(ROOT / "scripts/check-sql.py", root / "scripts/check-sql.py")
        (root / "tools").symlink_to(ROOT / "tools", target_is_directory=True)
        shutil.copyfile(ROOT / "sqlc.yaml", root / "sqlc.yaml")
        skip_dirs = {".git", "references", "third_party", "target", "build", "bin", "tools"}
        for source in ROOT.rglob("*"):
            if any(part.startswith(".") or part in skip_dirs for part in source.relative_to(ROOT).parts):
                continue
            if source.is_file() and (
                source.suffix == ".sql" or "/internal/dbgen/" in source.as_posix()
            ):
                destination = root / source.relative_to(ROOT)
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, destination)

        def check(expected, reason="stale, missing or unexpected"):
            result = subprocess.run(
                [sys.executable, "-I", str(root / "scripts/check-sql.py")],
                capture_output=True, text=True, check=False,
            )
            if (result.returncode == 0) != expected:
                raise RuntimeError(result.stdout + result.stderr)
            if not expected and reason not in result.stderr:
                raise RuntimeError("negative case failed for another reason: " + result.stderr)

        check(True)
        generated = root / "operation/internal/dbgen/queries.sql.go"
        original = generated.read_bytes()
        generated.unlink()
        check(False)
        generated.write_bytes(original + b"\n// unexpected edit\n")
        check(False)
        generated.write_bytes(original)
        unexpected = generated.parent / "unexpected.go"
        unexpected.write_text("package dbgen\n")
        check(False)
        unexpected.unlink()
        check(True)
        queries = root / "supply/queries.sql"
        original_queries = queries.read_bytes()
        queries.write_bytes(original_queries + b"\n-- name: MixedParameters :execrows\nUPDATE operations SET status=sqlc.arg('status') WHERE id=?;\n")
        check(False, "mixed sqlc named and positional parameters")
        queries.write_bytes(original_queries)
        check(True)
        queries.write_bytes(original_queries + b"\n-- name: UnexpandedParameter :one\nSELECT COUNT(*) FROM operations WHERE NOT (id=sqlc.arg(id));\n")
        check(False, "unexpanded sqlc parameter")
        queries.write_bytes(original_queries)
        check(True)
        print("PASS: sqlc gate accepts clean output and rejects missing, edited, extra files, mixed parameters and unexpanded macros")


if __name__ == "__main__":
    main()
