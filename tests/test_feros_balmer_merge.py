"""The blaze-corrected merge of a faint FEROS star is continuous across the Balmer joins.

Fixture: TOI-4939 (TIC 149109125, V ~ 10.5), FEROS 2023-03-28T06:54:03, 1200 s,
OBJECT,WAVE, extracted with ferospipe's optimal extraction from the raw frame:
plane 0 (wavelength), 3 (flux / normalised flat) and 4 (inverse variance) of the
orders around Halpha (0-2) and Hbeta (10-14), with the first lim_iz columns
zeroed as in the _sp cube. "new" uses ferosutils_fp.scattered_light (span 7,
comparison-lamp light modelled); "span7" the span-7 background without the lamp
model, which left order 0 ~3 % low and order 1 ~4 % high in the halves of their
Halpha overlap.

Continuity: each order, scaled to the merged spectrum over its own 30 A next to
an overlap, matches the merged spectrum in both halves of that overlap. A step
or ramp at a join shows as one order departing from the merge there.
"""
from __future__ import annotations

import pathlib

import numpy as np
import pytest

from ceres3.utils.activity import merge_echelle_deblazed, DEBLAZED_TRIM

FIXTURE = pathlib.Path(__file__).parent / "data" / "feros_faint_balmer_merge.npz"


def _merged_vs_orders(cube, trim=DEBLAZED_TRIM):
    w, f, _ = merge_echelle_deblazed(cube, trim=trim, trim_overlap=trim)
    W, F = cube[0], cube[3]
    def span(o):
        g = (F[o] != 0) & (W[o] > 0)
        lo, hi = W[o][g].min(), W[o][g].max()
        return lo + trim * (hi - lo), hi - trim * (hi - lo)
    worst = {}
    n = W.shape[0]
    for o in range(n - 1):
        # orders run red to blue: order o+1 is the bluer one
        (b_lo, b_hi), (r_lo, r_hi) = span(o + 1), span(o)
        lo, hi = r_lo, b_hi                       # overlap
        assert hi > lo + 10, "orders must overlap at this trim"
        mid = 0.5 * (lo + hi)
        dev = []
        for oo, side in ((o, (hi, hi + 30)), (o + 1, (lo - 30, lo))):
            g = (F[oo] != 0) & (W[oo] > 0)
            wo, fo = W[oo][g], F[oo][g]
            p = np.argsort(wo); wo, fo = wo[p], fo[p]
            m = np.interp(wo, w, f)
            out = (wo > side[0]) & (wo < side[1])
            s = np.median(m[out] / fo[out])
            for a, b in ((lo, mid), (mid, hi)):
                k = (wo > a) & (wo < b)
                dev.append(np.median(m[k] / (s * fo[k])) - 1)
        worst[(o, o + 1)] = float(np.max(np.abs(dev)))
    return worst


@pytest.fixture(scope="module")
def fx():
    z = np.load(FIXTURE)
    return {k: z[k].astype(float) for k in z.files}


# Halpha joins: 0.4 %. Hbeta joins: 0.1-1.3 %, the same without the lamp model and
# changing sign from join to join and night to night: the noise of a ~25 A median
# at this S/N (~0.7 %), not a step (beta Vir: <= 0.2 %).
@pytest.mark.parametrize("region, tol", [("halpha", 0.01), ("hbeta", 0.015)])
def test_faint_star_merge_is_continuous_across_the_balmer_joins(fx, region, tol):
    worst = _merged_vs_orders(fx[f"{region}_new"])
    assert all(v < tol for v in worst.values()), worst


def test_a_10_percent_trim_leaves_no_halpha_overlap(fx):
    # the 5 % trim is what keeps an overlap (~19 A) to crossfade the Halpha orders
    with pytest.raises(AssertionError, match="overlap"):
        _merged_vs_orders(fx["halpha_new"], trim=0.10)


def test_without_the_lamp_model_the_halpha_join_is_not(fx):
    worst = _merged_vs_orders(fx["halpha_span7"])
    assert worst[(0, 1)] > 0.02, worst     # 2.8 %
