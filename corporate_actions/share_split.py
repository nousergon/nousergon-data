"""Share splits versus distributions in polygon's split feed.

Polygon's ``/v3/reference/splits`` carries real share splits and stock dividends
next to spin-offs and other distributions written as split ratios. Only the
first kind changes the share count, so only it may scale volume or rebase share
counts. This is the one classifier for that question.
"""

from __future__ import annotations

import math
from fractions import Fraction

__all__ = ["is_share_split"]


#: The smaller side of a share split's ratio is at most this. A forward N-for-1,
#: a reverse 1-for-N, a 3-for-2 and a 5% stock dividend (20:21) all pass.
#: Polygon also publishes spin-offs and other distributions in the splits feed,
#: as ratios like 1000:1061 or 1:1.0517. Those do not change the parent's share
#: count: they restate price but never volume (``collectors.price_cache_splits``),
#: and fundamentals must not rebase share counts by them, because applying one put
#: market cap and per-share fields off by the distribution's size. Measured on
#: the 2026-10-18 rebuild: MMM 1.196, GE 1.25, FTV 1.33, VZ 0.985
#: (alpha-engine-config-I12418).
_SPLIT_RATIO_MAX_SMALL_SIDE = 25

#: A stock dividend pays a whole percent of new shares, so its ratio is
#: ``1 : 1 + k/100``; at 2% or 3% (50:51, 100:103) the small side is above
#: :data:`_SPLIT_RATIO_MAX_SMALL_SIDE`. Whole percents up to this one count as a
#: share-count change. A distribution's ratio comes from market prices and is
#: not a whole percent (1000:1061, 1:1.0517).
_STOCK_DIVIDEND_MAX_PERCENT = 10


def is_share_split(split_from: float, split_to: float) -> bool:
    """True when the ratio is a share split or stock dividend, not a distribution."""
    if split_from <= 0 or split_to <= 0 or split_from == split_to:
        return False
    # Reduce the ratio first, so 1:1.5 reads as the 2:3 it is.
    ratio = split_to / split_from
    percent = (ratio - 1.0) * 100.0
    if 1 <= round(percent) <= _STOCK_DIVIDEND_MAX_PERCENT and math.isclose(
        percent, round(percent), abs_tol=1e-6
    ):
        return True
    # The larger side over the smaller, so a reverse 1-for-30 (30:1) is judged
    # like a forward 30-for-1: limit_denominator bounds only the denominator.
    larger = max(ratio, 1.0 / ratio)
    reduced = Fraction(larger).limit_denominator(_SPLIT_RATIO_MAX_SMALL_SIDE)
    if not math.isclose(float(reduced), larger, rel_tol=1e-6):
        return False
    return min(reduced.numerator, reduced.denominator) <= _SPLIT_RATIO_MAX_SMALL_SIDE
