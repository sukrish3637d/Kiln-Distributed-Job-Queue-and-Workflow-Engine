import re

import pytest

from kiln.auth.hashing import hash_secret, verify_secret
from kiln.auth.keys import generate_api_key, parse_api_key


def test_generate_and_parse_api_key() -> None:
    token = generate_api_key()
    assert re.fullmatch(r"kiln_[0-9a-f]{12}_[0-9a-f]{48}", token) is not None

    parsed = parse_api_key(token)
    assert parsed is not None
    prefix, secret = parsed
    assert len(prefix) == 12
    assert len(secret) == 48
    assert token == f"kiln_{prefix}_{secret}"


@pytest.mark.parametrize(
    "malformed",
    [
        "",
        "not-a-key",
        "kiln_",
        "kiln_1234_5678",
        "other_0123456789ab_" + ("a" * 48),
        "kiln_0123456789AB_" + ("a" * 48),
        "kiln_0123456789ab_" + ("a" * 47),
        "kiln_0123456789ab_" + ("a" * 49),
        "kiln_0123456789ab_" + ("a" * 48) + "_extra",
    ],
)
def test_parse_api_key_malformed_returns_none(malformed: str) -> None:
    assert parse_api_key(malformed) is None


async def test_argon2id_hash_and_verify_round_trip() -> None:
    token = generate_api_key()
    parsed = parse_api_key(token)
    assert parsed is not None
    _, secret = parsed

    secret_hash = await hash_secret(secret)
    assert secret_hash.startswith("$argon2id$")
    assert await verify_secret(secret_hash, secret) is True
    assert await verify_secret(secret_hash, "wrong-secret") is False
    assert await verify_secret("not-a-valid-hash", secret) is False
