import re
import secrets
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

_API_KEY_PATTERN = re.compile(r"^kiln_([0-9a-f]{12})_([0-9a-f]{48})$")


class Role(StrEnum):
    """RBAC roles assigned to API keys."""

    ADMIN = "admin"
    DEVELOPER = "developer"
    VIEWER = "viewer"


@dataclass(frozen=True, slots=True)
class AuthContext:
    """Authenticated caller identity scoped to a single organization."""

    org_id: UUID
    key_id: UUID
    role: Role


def generate_api_key() -> str:
    """Generate a raw API key in `kiln_<12-hex-prefix>_<48-hex-secret>` format."""
    prefix = secrets.token_hex(6)
    secret = secrets.token_hex(24)
    return f"kiln_{prefix}_{secret}"


def parse_api_key(token: str) -> tuple[str, str] | None:
    """Parse a raw API key into `(prefix, secret)`, or return `None` if malformed."""
    match = _API_KEY_PATTERN.fullmatch(token)
    if match is None:
        return None
    return match.group(1), match.group(2)
