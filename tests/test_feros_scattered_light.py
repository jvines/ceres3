"""The FEROS scattered-light model: every gap sampled, comparison-lamp light modelled.

GLOBALutils.get_scat takes the background in each column from the pixels at
least ``span`` px from both neighbouring trace centres. FEROS's traces sit
17.3-18.7 px apart within an order and 12.6-19.7 px apart between orders, so the
span of 10 px ferospipe used to pass found no pixel in any gap of the reddest
orders: under orders 0-2 the model was a straight line across hundreds of px.
On faint stars that left an additive excess at the low-blaze blue end of order 0,
the red order of the Halpha pair, which the 1D merge showed as a 5-13 % step.
Sampling 7 px from the traces fixed that, but put the knots next to the
comparison fibre's ThAr lines, whose wings biased them: the two Halpha orders
still disagreed by 3-4 % until that light was modelled (comparison_light).

The fixture is the Halpha join of a real faint frame: TOI-4939 (TIC 149109125,
V ~ 10.5), FEROS 2023-03-28T06:54:03, 1200 s, OBJECT,WAVE. It holds the
bias-subtracted, transposed detector rows around orders 6-10 (traces 12-21 of
the night's c_all) in two column blocks, 0-899 (order 0's blue end) and
3150-4095 (order 1's red end), with the night's trace polynomials, the
normalised flat of orders 0 and 1, their wavelengths and their extraction
profiles (P_ob around their ob traces). The orders are extracted as ferospipe
does (GLOBALutils.optimal_extraction).
"""
from __future__ import annotations

import pathlib

import numpy as np
import pytest

from ceres3.instruments import ferosutils_fp as F
from ceres3.utils import globalutils as G

FIXTURE = pathlib.Path(__file__).parent / "data" / "feros_faint_halpha_join.npz"
APERTURE = 6          # ferospipe_fp ext_aperture
OB0, OB1 = 4, 6       # rows of the fixture's c_all holding the ob traces of orders 0 and 1
OLD_SPAN = 10
NCOSMIC = 10.         # ferospipe_fp's cosmic threshold for faint frames


@pytest.fixture(scope="module")
def frame():
    z = np.load(FIXTURE)
    out = {k: z[k] for k in ("c_all", "wave", "flat_n", "ron", "gain")}
    for b in ("blue", "red"):
        d = z[f"{b}_data"].astype(float)
        x0, y0 = int(z[f"{b}_x0"]), int(z[f"{b}_y0"])
        cols = x0 + np.arange(d.shape[1])
        Y = np.array([np.polyval(c, cols) for c in z["c_all"]]) - y0
        out[b] = {
            "data": d, "x0": x0, "y0": y0, "cols": cols, "Y": Y, "P": z[f"{b}_P"].astype(float),
            "c_all": z["c_all"],
            "new": F.scattered_light(d, z["c_all"], x0=x0, y0=y0),
            # ferospipe before: span 10; then span 7 without the lamp-light model
            "old": G.get_scat(d, Y, span=OLD_SPAN),
            "span7": G.get_scat(d, Y, span=7),
        }
    return out


def _gap_residual(blk, model, gap, cols):
    """Median of data - model over the 3 px at the centre of the gap between
    fixture traces gap-1 and gap, over detector columns cols."""
    r = blk["data"] - blk[model]
    j = cols - blk["x0"]
    mid = np.round(0.5 * (blk["Y"][gap - 1, j] + blk["Y"][gap, j])).astype(int)
    return float(np.median(np.concatenate([r[mid + k, j] for k in (-1, 0, 1)])))


def _extract(blk, model, trace):
    """Aperture sum (2 * APERTURE + 1 px) of data - model along a fixture trace."""
    r = blk["data"] - blk[model]
    yc = np.round(blk["Y"][trace]).astype(int)
    j = np.arange(r.shape[1])
    return np.array([r[yc + k, j] for k in range(-APERTURE, APERTURE + 1)]).sum(0)


def _optimal(blk, model, trace, ron, gain):
    """ferospipe's optimal extraction of data - model along a fixture trace."""
    j = np.arange(blk["data"].shape[1])
    coef = np.polyfit(j, blk["Y"][trace], len(blk["c_all"][0]) - 1)
    S = G.optimal_extraction(blk["data"] - blk[model], blk["P"], coef[None, :], APERTURE,
                             ron, gain, 0.4, NCOSMIC, 0, len(j), 1)
    return S[0, 1]


def _orders(frame, model):
    """Orders 0 and 1 as plane 3 (flux / normalised flat) on the full 4096-px grid,
    zero outside the fixture's blocks."""
    f = np.zeros((2, 4096))
    for o, (b, tr) in enumerate((("blue", OB0), ("red", OB1))):
        blk = frame[b]
        fn = frame["flat_n"][o, blk["cols"]]
        flux = _optimal(blk, model, tr, float(frame["ron"]), float(frame["gain"]))
        f[o, blk["cols"]] = np.divide(flux, fn, out=np.zeros_like(fn), where=(fn > 0) & np.isfinite(flux))
    return f


def _halves(frame, model):
    """Order 0 / order 1 in the blue and the red half of their overlap (5 % trims as
    merge_echelle_deblazed), after scaling order 1 by the flux ratio over the whole
    overlap. Equal halves mean the two orders agree across the overlap."""
    W, f = frame["wave"], _orders(frame, model)
    def trimmed(o):
        g = f[o] != 0
        w = W[o][g]
        lo, hi = W[o].min(), W[o].max()
        k = (w > lo + 0.05 * (hi - lo)) & (w < hi - 0.05 * (hi - lo))
        return w[k], f[o][g][k]
    w0, f0 = trimmed(0)
    w1, f1 = trimmed(1)
    p = np.argsort(w1)
    w1, f1 = w1[p], f1[p]
    lo, hi = max(w0.min(), w1.min()), min(w0.max(), w1.max())
    m = (w0 > lo) & (w0 < hi)
    s = f0[m].sum() / np.interp(w0[m], w1, f1).sum()
    mid = 0.5 * (lo + hi)
    out = []
    for half in (m & (w0 < mid), m & (w0 >= mid)):
        out.append(f0[half].sum() / (s * np.interp(w0[half], w1, f1).sum()) - 1.0)
    return np.array(out)


def _gap_pixels(blk, gap, span):
    """Pixels get_scat samples in the gap between fixture traces gap-1 and gap."""
    L = np.around(blk["Y"]).astype(int)
    return (L[gap] - span) - (L[gap - 1] + span) + 1


@pytest.mark.parametrize("block, unsampled", [("blue", range(1, 6)), ("red", range(1, 8))])
def test_every_gap_around_the_halpha_orders_is_sampled(frame, block, unsampled):
    blk = frame[block]
    # span 10: no pixel in any gap from below order 6 to order 0's ob-co gap
    # (blue block) or to order 1's ob-co gap (red block), in any column
    for gap in unsampled:
        assert np.all(_gap_pixels(blk, gap, OLD_SPAN) <= 0)
    for gap in range(1, 10):
        assert np.all(_gap_pixels(blk, gap, F.SCATTERED_LIGHT_SPAN) >= 3)


@pytest.mark.parametrize("block, gaps, cols", [
    ("blue", (3, 4, 5), np.arange(250, 450)),   # order 0 at Halpha, under a lamp-line halo
    ("red", (5, 6, 7), np.arange(3500, 3800)),  # order 1 at Halpha
])
def test_background_matches_the_gaps_around_the_halpha_orders(frame, block, gaps, cols):
    blk = frame[block]
    for gap in gaps:
        assert abs(_gap_residual(blk, "new", gap, cols)) < 0.5
    # the old model missed the scattered light in these gaps by 4-12 counts/px
    assert max(_gap_residual(blk, "old", g, cols) for g in gaps) > 4.0


def test_order0_blue_end_excess_is_gone(frame):
    blk = frame["blue"]
    cols = np.arange(300, 450) - blk["x0"]
    new, old = _extract(blk, "new", OB0)[cols], _extract(blk, "old", OB0)[cols]
    # the old background left ~30 % extra flux at Halpha in order 0 of this frame
    assert np.median(old) / np.median(new) > 1.25


def test_halpha_orders_agree_across_their_overlap(frame):
    old, span7, new = (_halves(frame, m) for m in ("old", "span7", "new"))
    # span 10: order 0 runs 7 % high in the blue half of the overlap, 8 % low in the red
    assert old[0] > 0.05 and old[1] < -0.05, old
    # span 7 without the lamp-light model: -1.5 % and +1.9 %
    assert span7[0] < -0.01 and span7[1] > 0.01, span7
    # with it: +0.1 % and -0.1 % (full frames: within 1 % on three TOI-4939 nights)
    assert np.all(np.abs(new) < 0.01), new


def test_comparison_light_is_zero_without_a_lamp():
    rng = np.random.default_rng(1)
    data = rng.normal(0.0, 4.0, (300, 1000)) + 20.0
    centers = np.array([np.full(1000, 30.0 + 16.0 * i) for i in range(16)])
    assert not np.any(F.comparison_light(data, centers))


def test_comparison_light_models_the_wings_of_the_lamp_lines(frame):
    blk = frame["blue"]
    lamp = F.comparison_light(blk["data"], blk["Y"])
    # the lamp model is concentrated on the columns of the comparison lines
    co = blk["Y"][OB0 - 1]              # comparison trace below order 0's ob trace
    j = np.arange(blk["data"].shape[1])
    core = blk["data"][np.round(co).astype(int), j]
    wing = lamp[np.round(co + 9).astype(int), j]
    bright = core > np.percentile(core, 99)
    faint = core < np.percentile(core, 50)
    assert np.median(wing[bright]) > 10 * max(np.median(np.abs(wing[faint])), 0.01)


def test_the_comparison_aperture_keeps_its_line_wings(frame):
    # the drift compares the comparison spectrum with ThAr references extracted
    # without the lamp model, so the model stays out of the comparison aperture
    blk = frame["blue"]
    lamp = F.comparison_light(blk["data"], blk["Y"])
    bac = G.get_scat(blk["data"] - lamp, blk["Y"], span=7, filt=F.SCATTERED_LIGHT_FILTER)
    rows = np.arange(blk["data"].shape[0])[:, None]
    for tr in range(1, len(blk["Y"]), 2):
        inside = np.abs(rows - blk["Y"][tr][None, :]) <= F.COMPARISON_APERTURE
        assert np.allclose(blk["new"][inside], bac[inside])
        near = np.abs(rows - blk["Y"][tr][None, :]) >= F.COMPARISON_APERTURE + 1
        assert np.any(lamp[near & (np.abs(rows - blk["Y"][tr][None, :]) <= 12)] > 1.0)
