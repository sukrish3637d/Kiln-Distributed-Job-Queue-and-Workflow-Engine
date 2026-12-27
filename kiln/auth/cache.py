from __future__ import annotations

import hashlib
import time
from collections import OrderedDict
from uuid import UUID

from kiln.auth.keys import AuthContext


def _token_digest(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


class VerifiedKeyCache:
    """In-memory LRU+TTL cache of Argon2id-verified API keys keyed by SHA-256 digest."""

    def __init__(self, *, ttl_s: float = 30.0, max_size: int = 4096) -> None:
        self._ttl_s = ttl_s
        self._max_size = max_size
        self._entries: OrderedDict[str, tuple[AuthContext, float]] = OrderedDict()
        self._last_touch: OrderedDict[UUID, float] = OrderedDict()
        self.hits: int = 0
        self.misses: int = 0

    def get(self, raw_token: str) -> AuthContext | None:
        """Return cached `AuthContext` if present and unexpired, else `None`."""
        if self._ttl_s <= 0 or self._max_size <= 0:
            self.misses += 1
            return None

        digest = _token_digest(raw_token)
        entry = self._entries.get(digest)
        if entry is None:
            self.misses += 1
            return None

        ctx, expires_at = entry
        if time.monotonic() >= expires_at:
            self._entries.pop(digest, None)
            self.misses += 1
            return None

        self._entries.move_to_end(digest)
        self.hits += 1
        return ctx

    def put(self, raw_token: str, ctx: AuthContext) -> None:
        """Cache a verified `AuthContext` under the SHA-256 digest of `raw_token`."""
        if self._ttl_s <= 0 or self._max_size <= 0:
            return

        now = time.monotonic()
        # Evict stale entries from the head before capping size.
        while self._entries:
            oldest_key, (_, oldest_exp) = next(iter(self._entries.items()))
            if now >= oldest_exp:
                self._entries.pop(oldest_key, None)
            else:
                break

        digest = _token_digest(raw_token)
        if digest in self._entries:
            self._entries.move_to_end(digest)
        elif len(self._entries) >= self._max_size:
            self._entries.popitem(last=False)

        self._entries[digest] = (ctx, now + self._ttl_s)

    def invalidate_key_id(self, key_id: UUID) -> None:
        """Remove all cached entries belonging to `key_id`."""
        victims = [digest for digest, (ctx, _) in self._entries.items() if ctx.key_id == key_id]
        for digest in victims:
            self._entries.pop(digest, None)
        self._last_touch.pop(key_id, None)

    def invalidate_org(self, org_id: UUID) -> None:
        """Remove all cached entries belonging to `org_id`."""
        victims: list[str] = []
        key_ids: set[UUID] = set()
        for digest, (ctx, _) in self._entries.items():
            if ctx.org_id == org_id:
                victims.append(digest)
                key_ids.add(ctx.key_id)
        for digest in victims:
            self._entries.pop(digest, None)
        for key_id in key_ids:
            self._last_touch.pop(key_id, None)

    def should_touch(self, key_id: UUID, min_interval_s: float) -> bool:
        """Return `True` and record touch time if `key_id` is due for `last_used_at` update."""
        now = time.monotonic()
        last = self._last_touch.get(key_id)
        if last is None or (now - last) >= min_interval_s:
            self._last_touch[key_id] = now
            self._last_touch.move_to_end(key_id)
            cap = max(self._max_size, 1)
            while len(self._last_touch) > cap:
                self._last_touch.popitem(last=False)
            return True
        return False

    def clear(self) -> None:
        """Clear cached entries, touch timestamps, and hit/miss counters."""
        self._entries.clear()
        self._last_touch.clear()
        self.hits = 0
        self.misses = 0
