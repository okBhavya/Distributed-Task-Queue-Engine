"""Retry backoff calculations and non-retryable exception definitions."""

import random


class NonRetryableError(Exception):
    """Exception that must not be retried; sends job directly to DLQ."""


def calculate_backoff_ms(
    attempt: int,
    base_backoff_ms: int = 1000,
    max_backoff_ms: int = 60000,
    factor: float = 2.0,
) -> int:
    """Calculates exponential backoff with full jitter and a cap.

    Full jitter randomly selects a value in [0, min(max_backoff, base * factor^(attempt - 1))].
    Full jitter prevents retry storms and thundering herds across distributed workers.
    """
    if attempt <= 0:
        return 0

    exponent = max(0, attempt - 1)
    # Cap exponent to prevent math overflow
    if exponent > 30:
        cap = float(max_backoff_ms)
    else:
        cap = min(float(max_backoff_ms), float(base_backoff_ms) * (factor**exponent))

    jittered = random.uniform(0.0, cap)
    return int(round(jittered))
