"""Student's-t confidence intervals and two-sample Welch/TOST statistics.

Pure Python 3.11+ stdlib only.
"""

from __future__ import annotations

import itertools
import math
from collections.abc import Sequence
from typing import Any

from .models import MeanCI, WelchDiffCI

# Two-sided 95% Student's-t critical values (alpha = 0.05) across df = 1..1000.
_T_CRIT_95: dict[int, float] = {
    1: 12.7062, 2: 4.3027, 3: 3.1824, 4: 2.7764, 5: 2.5706,
    6: 2.4469, 7: 2.3646, 8: 2.3060, 9: 2.2622, 10: 2.2281,
    11: 2.2010, 12: 2.1788, 13: 2.1604, 14: 2.1448, 15: 2.1314,
    16: 2.1199, 17: 2.1098, 18: 2.1009, 19: 2.0930, 20: 2.0860,
    21: 2.0796, 22: 2.0739, 23: 2.0687, 24: 2.0639, 25: 2.0595,
    26: 2.0555, 27: 2.0518, 28: 2.0484, 29: 2.0452, 30: 2.0423,
    40: 2.0211, 50: 2.0086, 60: 2.0003, 80: 1.9901, 100: 1.9840,
    120: 1.9799, 240: 1.9699, 1000: 1.9623,
}


def t_crit_95(df: float) -> float:
    """Two-sided 95% Student's-t critical value via piecewise linear interpolation."""
    if df <= 1.0:
        return _T_CRIT_95[1]
    if df >= 1000.0:
        return 1.9600
    keys = sorted(_T_CRIT_95)
    for lo, hi in itertools.pairwise(keys):
        if lo <= df <= hi:
            frac = (df - lo) / (hi - lo)
            return _T_CRIT_95[lo] + frac * (_T_CRIT_95[hi] - _T_CRIT_95[lo])
    return 1.9600


def mean_ci95_stat(values: Sequence[float]) -> MeanCI:
    """Computes mean, SD, and 95% Student's-t CI (n >= 3) or observed range (n == 2)."""
    vals = [float(v) for v in values if math.isfinite(float(v))]
    n = len(vals)
    if n == 0:
        return MeanCI(
            n=0,
            mean=None,
            sd=None,
            ci_lo=None,
            ci_hi=None,
            half_width=None,
            interval_kind="none",
        )
    mean = sum(vals) / n
    if n == 1:
        rounded = round(mean, 4)
        return MeanCI(
            n=1,
            mean=rounded,
            sd=None,
            ci_lo=rounded,
            ci_hi=rounded,
            half_width=0.0,
            interval_kind="single",
        )
    var = sum((x - mean) ** 2 for x in vals) / (n - 1)
    sd = math.sqrt(max(0.0, var))
    if n == 2:
        lo, hi = min(vals), max(vals)
        return MeanCI(
            n=2,
            mean=round(mean, 4),
            sd=round(sd, 4),
            ci_lo=round(lo, 4),
            ci_hi=round(hi, 4),
            half_width=round((hi - lo) / 2.0, 4),
            interval_kind="observed_range",
        )
    hw = t_crit_95(n - 1) * (sd / math.sqrt(n))
    return MeanCI(
        n=n,
        mean=round(mean, 4),
        sd=round(sd, 4),
        ci_lo=round(mean - hw, 4),
        ci_hi=round(mean + hw, 4),
        half_width=round(hw, 4),
        interval_kind="t_ci95",
    )


def mean_ci95(values: Sequence[float]) -> dict[str, Any]:
    """Dictionary wrapper around `mean_ci95_stat` for legacy callers."""
    return mean_ci95_stat(values).to_dict()


def welch_diff_ci95_stat(
    treatment: Sequence[float],
    baseline: Sequence[float],
    *,
    equiv_margin: float | None = None,
) -> WelchDiffCI:
    """Computes Welch two-sample mean difference (treatment - baseline), 95% CI, and Hedges' g.

    When `equiv_margin` is provided, checks `[ci_lo, ci_hi] subseteq [-margin, +margin]`,
    which corresponds to conservative TOST equivalence at alpha = 0.025 per tail.
    """
    a = [float(x) for x in treatment if math.isfinite(float(x))]
    b = [float(x) for x in baseline if math.isfinite(float(x))]
    na, nb = len(a), len(b)
    if na == 0 or nb == 0:
        return WelchDiffCI(
            delta=None,
            ci_lo=None,
            ci_hi=None,
            half_width=None,
            hedges_g=None,
            equivalent=None,
        )
    ma = sum(a) / na
    mb = sum(b) / nb
    delta = ma - mb
    if na < 2 or nb < 2:
        return WelchDiffCI(
            delta=round(delta, 4),
            ci_lo=None,
            ci_hi=None,
            half_width=None,
            hedges_g=None,
            equivalent=None,
        )
    va = sum((x - ma) ** 2 for x in a) / (na - 1)
    vb = sum((x - mb) ** 2 for x in b) / (nb - 1)
    se2 = va / na + vb / nb
    se = math.sqrt(max(0.0, se2))
    if se == 0.0:
        hw = 0.0
    else:
        num = se2 ** 2
        den = ((va / na) ** 2) / (na - 1) + ((vb / nb) ** 2) / (nb - 1)
        df = num / den if den > 0.0 else float(na + nb - 2)
        hw = t_crit_95(df) * se
    ci_lo = delta - hw
    ci_hi = delta + hw

    pooled_var = (((na - 1) * va) + ((nb - 1) * vb)) / (na + nb - 2) if (na + nb) > 2 else 0.0
    hedges_g = None
    if pooled_var > 0.0:
        d = delta / math.sqrt(pooled_var)
        j_corr = 1.0 - (3.0 / (4.0 * (na + nb - 2) - 1.0)) if (na + nb - 2) > 1 else 1.0
        hedges_g = round(d * j_corr, 3)

    equiv = None
    if equiv_margin is not None:
        margin = abs(float(equiv_margin))
        equiv = (ci_lo >= -margin) and (ci_hi <= margin)

    return WelchDiffCI(
        delta=round(delta, 4),
        ci_lo=round(ci_lo, 4),
        ci_hi=round(ci_hi, 4),
        half_width=round(hw, 4),
        hedges_g=hedges_g,
        equivalent=equiv,
        equiv_test="tost_alpha_0.025_via_95pct_ci" if equiv_margin is not None else None,
        include_equiv_test=True,
    )


def welch_diff_ci95(
    treatment: Sequence[float],
    baseline: Sequence[float],
    *,
    equiv_margin: float | None = None,
) -> dict[str, Any]:
    """Dictionary wrapper around `welch_diff_ci95_stat` for legacy callers."""
    return welch_diff_ci95_stat(treatment, baseline, equiv_margin=equiv_margin).to_dict()
