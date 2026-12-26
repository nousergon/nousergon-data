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


#: The smaller side of a share split's reduced ratio is at most this. A forward
#: N-for-1, a reverse 1-for-N (judged larger over smaller, so 30:1 and 1:30
#: alike), a 3-for-2 and a 4-for-5 pass.
_SPLIT_RATIO_MAX_SMALL_SIDE = 25

#: A stock dividend pays a whole percent of new shares, so its ratio is
#: ``1 : 1 + k/100`` (1:1.05, 50:51, 100:103). Whole percents up to this one
#: count as a share-count change, whatever way the vendor writes the sides.
_STOCK_DIVIDEND_MAX_PERCENT = 10

#: Raw sides must be whole numbers of this fraction of a share. Vendors write a
#: real split in share counts (2:1, 4:5), at most per one share (1:1.5 for a
#: 3-for-2). Polygon also publishes spin-offs and other distributions in the
#: splits feed as price adjustment factors: 1000:1061, 1:1.0517, and clean
#: fractions written per share such as CCBC 1:1.2 and GE 1.25. Those do not
#: change the parent's share count: they restate price but never volume
#: (``collectors.price_cache_splits``), and fundamentals must not rebase share
#: counts by them, because applying one put market cap and per-share fields off
#: by the distribution's size. Measured on the 2026-10-18 rebuild: MMM 1.196,
#: GE 1.25, FTV 1.33, VZ 0.985 (alpha-engine-config-I12418). The cost: a
#: 5-for-4 written as 1:1.25 rather than 4:5 reads as a distribution.
_RAW_SIDE_UNIT = 0.5


def _whole_units(side: float) -> bool:
    units = side / _RAW_SIDE_UNIT
    return math.isclose(units, round(units), abs_tol=1e-9)


def is_share_split(split_from: float, split_to: float) -> bool:
    """True when the ratio is a share split or stock dividend, not a distribution.

    Either a whole-percent stock dividend of 1% to 10%, or raw sides in whole
    (half-)shares whose reduced ratio has a smaller side of at most 25.
    """
    if split_from <= 0 or split_to <= 0 or split_from == split_to:
        return False
    ratio = split_to / split_from
    percent = (ratio - 1.0) * 100.0
    if 1 <= round(percent) <= _STOCK_DIVIDEND_MAX_PERCENT and math.isclose(
        percent, round(percent), abs_tol=1e-6
    ):
        return True
    if not (_whole_units(split_from) and _whole_units(split_to)):
        return False
    reduced = Fraction(round(split_to / _RAW_SIDE_UNIT), round(split_from / _RAW_SIDE_UNIT))
    return min(reduced.numerator, reduced.denominator) <= _SPLIT_RATIO_MAX_SMALL_SIDE
