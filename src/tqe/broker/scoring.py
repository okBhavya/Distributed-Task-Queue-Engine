"""Priority score encoding and decoding for TQE ready ZSET.

Scores encode strict priority (0 highest to 9 lowest) followed by enqueue time (FIFO).
Because IEEE 754 64-bit float has 53 bits of mantissa (safe up to 9,007,199,254,740,991),
using PRIORITY_BASE = 10^14 ensures exact lossless double-precision integer scores:
Priority 9 at ms timestamp 1,793,000,000,000 gives score 901,793,000,000,000, which is
well under 2^53.
"""

PRIORITY_BASE = 100_000_000_000_000  # 10^14
MAX_SAFE_INTEGER = 9_007_199_254_740_991  # 2^53 - 1


def encode_score(priority: int, timestamp_ms: int) -> float:
    """Encodes priority (0-9) and timestamp in milliseconds into a double-precision score.

    Lower score values are popped first by ZRANGEBYSCORE / ZPOPMIN.
    Priority 0 produces the lowest score; within the same priority, earlier timestamps produce
    lower scores (strict FIFO).
    """
    if not (0 <= priority <= 9):
        raise ValueError(f"Priority must be between 0 and 9, got {priority}")
    if timestamp_ms < 0 or timestamp_ms >= PRIORITY_BASE:
        raise ValueError(f"Timestamp in ms must be non-negative and < {PRIORITY_BASE}")

    score = priority * PRIORITY_BASE + timestamp_ms
    if score > MAX_SAFE_INTEGER:
        raise OverflowError(
            f"Score {score} exceeds maximum safe IEEE 754 integer {MAX_SAFE_INTEGER}"
        )

    return float(score)


def decode_score(score: float) -> tuple[int, int]:
    """Decodes a double-precision score into (priority, timestamp_ms)."""
    int_score = int(round(score))
    priority = int_score // PRIORITY_BASE
    timestamp_ms = int_score % PRIORITY_BASE
    return priority, timestamp_ms
