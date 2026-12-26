import math
import random

DEFAULT_RETRY_BASE_S: float = 2.0
DEFAULT_RETRY_CAP_S: float = 600.0


def compute_backoff_s(
    attempt: int,
    *,
    base_s: float = DEFAULT_RETRY_BASE_S,
    cap_s: float = DEFAULT_RETRY_CAP_S,
    retry_after_s: int | float | None = None,
    rng: random.Random | None = None,
) -> float:
    """Compute retry delay in seconds using explicit override or bounded full jitter."""
    if attempt < 1:
        raise ValueError("attempt must be >= 1.")
    if not math.isfinite(base_s) or base_s <= 0:
        raise ValueError("base_s must be a finite number > 0.")
    if not math.isfinite(cap_s) or cap_s <= 0:
        raise ValueError("cap_s must be a finite number > 0.")

    if retry_after_s is not None:
        retry_after = float(retry_after_s)
        if not math.isfinite(retry_after):
            raise ValueError("retry_after_s must be finite.")
        return max(0.0, retry_after)

    effective_cap = max(base_s, cap_s)
    exponent = min(attempt - 1, 60)
    ceiling = min(effective_cap, base_s * (2.0**exponent))
    return rng.uniform(0.0, ceiling) if rng is not None else random.uniform(0.0, ceiling)


def resolve_retry_params(
    *,
    job_base_s: float | None,
    job_cap_s: float | None,
    queue_base_s: float | None,
    queue_cap_s: float | None,
) -> tuple[float, float]:
    """Resolve `(base_s, cap_s)` using job override -> queue default -> module defaults."""
    if job_base_s is not None:
        base_s = job_base_s
    elif queue_base_s is not None:
        base_s = queue_base_s
    else:
        base_s = DEFAULT_RETRY_BASE_S

    if job_cap_s is not None:
        cap_s = job_cap_s
    elif queue_cap_s is not None:
        cap_s = queue_cap_s
    else:
        cap_s = DEFAULT_RETRY_CAP_S

    return base_s, max(base_s, cap_s)
