import pytest

from tqe.broker.scoring import MAX_SAFE_INTEGER, PRIORITY_BASE, decode_score, encode_score


def test_scoring_roundtrip() -> None:
    for priority in range(10):
        for ts in [0, 1000, 1_700_000_000_000, 1_793_000_000_000, PRIORITY_BASE - 1]:
            score = encode_score(priority, ts)
            decoded_priority, decoded_ts = decode_score(score)
            assert decoded_priority == priority
            assert decoded_ts == ts


def test_scoring_double_precision_exactness() -> None:
    ts = 1_793_000_000_000
    for priority in range(10):
        s1 = encode_score(priority, ts)
        s2 = encode_score(priority, ts + 1)
        assert s1 < MAX_SAFE_INTEGER
        assert s2 < MAX_SAFE_INTEGER
        assert s2 - s1 == 1.0
        assert s2 > s1


def test_strict_priority_ordering() -> None:
    early_ts = 1_000
    late_ts = 1_793_000_000_000

    for p in range(9):
        score_high_prio_late = encode_score(p, late_ts)
        score_low_prio_early = encode_score(p + 1, early_ts)
        assert score_high_prio_late < score_low_prio_early


def test_fifo_within_priority() -> None:
    for p in range(10):
        s1 = encode_score(p, 10_000)
        s2 = encode_score(p, 20_000)
        assert s1 < s2


def test_invalid_priority_and_timestamp() -> None:
    with pytest.raises(ValueError, match="Priority must be between 0 and 9"):
        encode_score(-1, 1000)

    with pytest.raises(ValueError, match="Priority must be between 0 and 9"):
        encode_score(10, 1000)

    with pytest.raises(ValueError, match="Timestamp in ms must be non-negative"):
        encode_score(5, -1)

    with pytest.raises(ValueError, match="Timestamp in ms must be non-negative"):
        encode_score(5, PRIORITY_BASE)
