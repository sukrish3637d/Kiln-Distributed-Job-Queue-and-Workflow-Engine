from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
_SERVER_PROTO_DIR = _REPO_ROOT / "kiln" / "v1"
_SDK_PROTO_DIR = _REPO_ROOT / "sdk" / "kiln_sdk" / "_proto"

_STUB_FILES = (
    "dispatcher_pb2.py",
    "dispatcher_pb2.pyi",
    "dispatcher_pb2_grpc.py",
)

_INIT_CONTENT = '"""Vendored Kiln v1 protobuf and gRPC stubs for standalone SDK builds."""\n'
_SRC_IMPORT_LINE = "from kiln.v1 import dispatcher_pb2"
_DST_IMPORT_LINE = "from . import dispatcher_pb2"
_FORBIDDEN_IMPORT_RE = re.compile(
    r"^\s*(?:from\s+kiln(?:\.|\s|$)|import\s+kiln(?:\.|\s|,|$)|import\s+dispatcher_pb2\b)",
    re.MULTILINE,
)


def _rewrite_grpc_stub(content: str) -> str:
    if _SRC_IMPORT_LINE not in content:
        raise RuntimeError(
            f"Expected '{_SRC_IMPORT_LINE}' inside {_SERVER_PROTO_DIR / 'dispatcher_pb2_grpc.py'}."
        )
    rewritten = content.replace(_SRC_IMPORT_LINE, _DST_IMPORT_LINE)
    if _FORBIDDEN_IMPORT_RE.search(rewritten) is not None:
        raise RuntimeError("Forbidden kiln or bare dispatcher_pb2 import remained after rewrite.")
    return rewritten


def _build_expected_files() -> dict[str, str]:
    expected: dict[str, str] = {"__init__.py": _INIT_CONTENT}
    for fname in _STUB_FILES:
        src_path = _SERVER_PROTO_DIR / fname
        if not src_path.is_file():
            raise RuntimeError(f"Missing generated proto file: {src_path}")
        raw = src_path.read_text(encoding="utf-8").replace("\r\n", "\n")
        if fname == "dispatcher_pb2_grpc.py":
            raw = _rewrite_grpc_stub(raw)
        elif _FORBIDDEN_IMPORT_RE.search(raw) is not None:
            raise RuntimeError(f"Unexpected import referencing kiln in {src_path}.")
        expected[fname] = raw
    return expected


def sync_stubs(*, check_only: bool = False) -> int:
    """Synchronize or verify vendored protobuf/gRPC stubs under `sdk/kiln_sdk/_proto/`."""
    expected = _build_expected_files()
    drifted: list[str] = []

    if not check_only:
        _SDK_PROTO_DIR.mkdir(parents=True, exist_ok=True)

    for fname, desired in expected.items():
        target = _SDK_PROTO_DIR / fname
        current = (
            target.read_text(encoding="utf-8").replace("\r\n", "\n")
            if target.is_file()
            else None
        )
        if current != desired:
            if check_only:
                drifted.append(fname)
            else:
                target.write_text(desired, encoding="utf-8", newline="\n")

    if check_only:
        if drifted:
            print(
                f"ERROR: sdk/kiln_sdk/_proto is out of sync with kiln/v1: {', '.join(drifted)}",
                file=sys.stderr,
            )
            return 1
        print("OK: sdk/kiln_sdk/_proto stubs are in sync with kiln/v1.")
        return 0

    print(f"Synced {len(expected)} files to {_SDK_PROTO_DIR}.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Vendor kiln/v1 stubs into sdk/kiln_sdk/_proto.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify vendored stubs match kiln/v1 without writing files.",
    )
    args = parser.parse_args(argv)
    return sync_stubs(check_only=bool(args.check))


if __name__ == "__main__":
    raise SystemExit(main())
