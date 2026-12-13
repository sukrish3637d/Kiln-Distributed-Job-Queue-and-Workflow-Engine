import asyncio

from argon2 import PasswordHasher, Type
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

_HASHER = PasswordHasher(type=Type.ID)


def _verify_sync(secret_hash: str, secret: str) -> bool:
    try:
        return bool(_HASHER.verify(secret_hash, secret))
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False


async def hash_secret(secret: str) -> str:
    """Hash a secret with Argon2id off the asyncio event loop."""
    return await asyncio.to_thread(_HASHER.hash, secret)


async def verify_secret(secret_hash: str, secret: str) -> bool:
    """Verify a secret against an Argon2id hash off the asyncio event loop."""
    return await asyncio.to_thread(_verify_sync, secret_hash, secret)
