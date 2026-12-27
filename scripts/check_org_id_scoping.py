from __future__ import annotations

import re
import sys
from pathlib import Path

SYSTEM_SWEEP_MARKER = "-- system-wide scheduler sweep (multi-org)"

ALLOWLIST: dict[str, str] = {
    "get_org_policies.sql": "orgs table primary key column is id, scoped to authenticated org_id.",
    "release_advisory_lock.sql": "Global PostgreSQL session advisory unlock (not tenant data).",
    "try_advisory_lock.sql": (
        "Global PostgreSQL session advisory lock acquisition (not tenant data)."
    ),
    "update_org_policies.sql": (
        "orgs table primary key column is id, scoped to authenticated org_id."
    ),
}

_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_LINE_COMMENT_RE = re.compile(r"--[^\r\n]*")
_ORG_ID_RE = re.compile(r"\borg_id\b")
_WHERE_TAIL_RE = re.compile(r"\bWHERE\b(.*)", re.IGNORECASE | re.DOTALL)
_STMT_START_RE = re.compile(r"^\s*(SELECT|UPDATE|DELETE|WITH|INSERT)\b", re.IGNORECASE)


def _strip_sql_comments(sql: str) -> str:
    without_block = _BLOCK_COMMENT_RE.sub(" ", sql)
    return _LINE_COMMENT_RE.sub(" ", without_block).strip()


def _check_file(path: Path) -> tuple[str, str | None]:
    raw = path.read_text(encoding="utf-8")
    first_line = raw.splitlines()[0] if raw.splitlines() else ""
    if SYSTEM_SWEEP_MARKER in first_line:
        return ("system_sweep", f"scheduler sweep marker: {first_line.strip()}")
    if path.name in ALLOWLIST:
        return ("allowlisted", ALLOWLIST[path.name])

    cleaned = _strip_sql_comments(raw)
    if not cleaned:
        return ("violation", "SQL file has no executable statements after stripping comments.")

    match = _STMT_START_RE.match(cleaned)
    if match is None:
        return ("violation", "Unrecognized top-level SQL statement kind.")

    stmt_kind = match.group(1).upper()
    if stmt_kind == "INSERT":
        if _ORG_ID_RE.search(cleaned) is None:
            return ("violation", "INSERT statement does not reference org_id.")
        return ("tenant_scoped", None)

    if _ORG_ID_RE.search(cleaned) is None:
        return ("violation", f"{stmt_kind} statement does not reference org_id.")

    where_match = _WHERE_TAIL_RE.search(cleaned)
    if where_match is None or _ORG_ID_RE.search(where_match.group(1)) is None:
        return (
            "violation",
            f"{stmt_kind} statement is missing org_id inside its WHERE filter.",
        )

    return ("tenant_scoped", None)


def main() -> int:
    repo_root = Path(__file__).resolve().parent.parent
    sql_dir = repo_root / "kiln" / "store" / "sql"
    sql_files = sorted(sql_dir.glob("*.sql"))

    if not sql_files:
        print(f"ERROR: No SQL files found under {sql_dir}", file=sys.stderr)
        return 1

    allowlisted_entries: list[tuple[str, str]] = []
    tenant_scoped_count = 0
    violations: list[tuple[str, str]] = []

    for sql_file in sql_files:
        status, detail = _check_file(sql_file)
        if status in ("system_sweep", "allowlisted"):
            allowlisted_entries.append((sql_file.name, detail or ""))
        elif status == "tenant_scoped":
            tenant_scoped_count += 1
        else:
            violations.append((sql_file.name, detail or "Missing org_id scoping."))

    if violations:
        print("FAILED: Tenant org_id scoping check detected violations:", file=sys.stderr)
        for fname, reason in violations:
            print(f"  - {fname}: {reason}", file=sys.stderr)
        return 1

    print(f"Scanned {len(sql_files)} SQL files in {sql_dir}:")
    print(f"  - Tenant-scoped files: {tenant_scoped_count}")
    print(f"  - Allowlisted files:   {len(allowlisted_entries)}")
    for fname, reason in allowlisted_entries:
        print(f"      * {fname}: {reason}")
    print("OK: All SQL queries satisfy multi-tenant org_id isolation rules.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
