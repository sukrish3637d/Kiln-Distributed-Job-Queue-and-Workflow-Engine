import base64
import binascii
import re
from datetime import UTC, datetime
from uuid import UUID

import orjson

from kiln.api.errors import ProblemDetailError

_CURSOR_PROBLEM_TYPE = "https://kiln.dev/problems/invalid-cursor"
_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def encode_cursor(ts: datetime, item_id: UUID) -> str:
    """Encode a keyset `(ts, id)` pair into an unpadded base64url cursor."""
    payload = orjson.dumps({"ts": ts.isoformat(), "id": str(item_id)})
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def decode_cursor(token: str) -> tuple[datetime, UUID]:
    """Decode a base64url pagination cursor into `(UTC datetime, UUID)`."""
    if not token or _BASE64URL_RE.fullmatch(token) is None:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid cursor",
            detail="Malformed pagination cursor.",
            error_type=_CURSOR_PROBLEM_TYPE,
        )

    padded = token + ("=" * (-len(token) % 4))
    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        data = orjson.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("Cursor payload must be an object.")
        ts_raw = data["ts"]
        id_raw = data["id"]
        if not isinstance(ts_raw, str) or not isinstance(id_raw, str):
            raise ValueError("Cursor fields must be strings.")
        parsed_ts = datetime.fromisoformat(ts_raw)
        if parsed_ts.tzinfo is None:
            parsed_ts = parsed_ts.replace(tzinfo=UTC)
        else:
            parsed_ts = parsed_ts.astimezone(UTC)
        parsed_id = UUID(id_raw)
    except (binascii.Error, KeyError, TypeError, ValueError, orjson.JSONDecodeError) as exc:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid cursor",
            detail="Malformed pagination cursor.",
            error_type=_CURSOR_PROBLEM_TYPE,
        ) from exc

    return parsed_ts, parsed_id
