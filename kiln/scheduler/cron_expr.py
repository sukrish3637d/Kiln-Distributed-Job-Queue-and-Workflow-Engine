from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter

_EVERY_RE = re.compile(r"^\s*@every\s+([1-9][0-9]*)(s|m|h|d)\s*$")
_UNIT_SECONDS: dict[str, int] = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
}
_SKIP_GRACE = timedelta(seconds=60)
_MAX_CRON_FAST_FORWARD_STEPS = 256
_MAX_CRON_NEXT_ITERATIONS = 8


def _parse_every_delta(expr: str) -> timedelta | None:
    stripped = expr.strip()
    if not stripped.lower().startswith("@every"):
        return None
    match = _EVERY_RE.match(expr)
    if match is None:
        raise ValueError(f"Invalid @every expression: {expr!r}")
    amount = int(match.group(1))
    unit = match.group(2)
    total_seconds = amount * _UNIT_SECONDS[unit]
    if total_seconds < 1 or total_seconds > 366 * 86400 * 10:
        raise ValueError(f"@every interval out of supported bounds: {expr!r}")
    return timedelta(seconds=total_seconds)


def parse_timezone(tz_name: str) -> ZoneInfo:
    """Validate and return an IANA ZoneInfo instance."""
    if not tz_name or tz_name != tz_name.strip():
        raise ValueError(f"Invalid timezone name: {tz_name!r}")
    try:
        return ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
        raise ValueError(f"Unknown timezone: {tz_name!r}") from exc


def validate_cron_expr(expr: str) -> None:
    """Validate either a standard 5-field cron expression or `@every <N><s|m|h|d>`."""
    if not isinstance(expr, str) or not expr.strip():
        raise ValueError("Cron expression must be a non-empty string")

    delta = _parse_every_delta(expr)
    if delta is not None:
        return

    parts = expr.split()
    if len(parts) != 5:
        raise ValueError(f"Cron expression must have exactly 5 fields: {expr!r}")

    try:
        if not croniter.is_valid(expr):
            raise ValueError(f"Invalid cron expression: {expr!r}")
        croniter(expr, datetime(2026, 1, 1, tzinfo=UTC))
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(f"Invalid cron expression {expr!r}: {exc}") from exc


def _require_aware(dt: datetime, name: str) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return dt.astimezone(UTC)


def _to_utc_after_dst(candidate: datetime, tz: ZoneInfo, after_utc: datetime) -> datetime | None:
    """Normalize a croniter wall-clock datetime to UTC, handling DST folds/gaps cleanly."""
    localized = (
        candidate.replace(tzinfo=tz) if candidate.tzinfo is None else candidate.astimezone(tz)
    )
    for fold in (0, 1):
        folded = localized.replace(fold=fold)
        utc_dt = folded.astimezone(UTC)
        # Verify the wall time actually round-trips in `tz`; non-existent spring-forward
        # wall times shift forward on round-trip, which still resolves to a valid UTC instant.
        if utc_dt > after_utc:
            return utc_dt
    return None


def next_run_after(expr: str, tz_name: str, after: datetime) -> datetime:
    """Return the next scheduled UTC instant strictly greater than `after`."""
    after_utc = _require_aware(after, "after")
    tz = parse_timezone(tz_name)
    validate_cron_expr(expr)

    delta = _parse_every_delta(expr)
    if delta is not None:
        return after_utc + delta

    local_after = after_utc.astimezone(tz)
    it = croniter(expr, local_after)
    for _ in range(_MAX_CRON_NEXT_ITERATIONS):
        raw_next = it.get_next(datetime)
        utc_dt = _to_utc_after_dst(raw_next, tz, after_utc)
        if utc_dt is not None:
            return utc_dt
    raise ValueError(f"Unable to compute next run strictly after {after_utc.isoformat()}")


def resolve_due_cron_fire(
    expr: str,
    tz_name: str,
    scheduled_at: datetime,
    now: datetime,
    misfire_policy: Literal["fire_once", "skip"],
) -> tuple[datetime | None, datetime]:
    """Compute `(fire_scheduled_at_or_none, next_run_at_utc)` for a due cron entry."""
    scheduled_utc = _require_aware(scheduled_at, "scheduled_at")
    now_utc = _require_aware(now, "now")
    parse_timezone(tz_name)
    validate_cron_expr(expr)

    delta = _parse_every_delta(expr)
    if delta is not None:
        if scheduled_utc > now_utc:
            next_run_utc = scheduled_utc
        else:
            elapsed = now_utc - scheduled_utc
            steps = int(elapsed // delta) + 1
            next_run_utc = scheduled_utc + (delta * steps)
    else:
        candidate = scheduled_utc
        steps = 0
        while candidate <= now_utc and steps < _MAX_CRON_FAST_FORWARD_STEPS:
            candidate = next_run_after(expr, tz_name, candidate)
            steps += 1
        if candidate <= now_utc:
            candidate = next_run_after(expr, tz_name, now_utc)
        next_run_utc = candidate

    if misfire_policy == "fire_once":
        return (scheduled_utc, next_run_utc)
    if misfire_policy == "skip":
        if now_utc - scheduled_utc <= _SKIP_GRACE:
            return (scheduled_utc, next_run_utc)
        return (None, next_run_utc)
    raise ValueError(f"Unsupported misfire policy: {misfire_policy!r}")


def cron_idempotency_key(cron_id: UUID, scheduled_at: datetime) -> str:
    """Deterministic idempotency key for a scheduled cron fire."""
    scheduled_utc = _require_aware(scheduled_at, "scheduled_at")
    return f"cron:{cron_id}:{scheduled_utc.isoformat()}"
