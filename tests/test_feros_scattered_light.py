"""The FEROS scattered-light model samples every gap between the traces.

GLOBALutils.get_scat takes the background in each column from the pixels at
least ``span`` px from both neighbouring trace centres. FEROS's traces sit
17.3-18.7 px apart within an order and 12.6-19.7 px apart between orders, so the
span of 10 px ferospipe used to pass found no pixel in any gap of the reddest
orders: under orders 0-2 the model was a straight line across hundreds of px.
On faint stars that left an additive excess at the low-blaze blue end of order 0,
the red order of the Halpha pair, which the 1D merge showed as a 5-13 % step.

The fixture is the Halpha join of a real faint frame: TOI-4939 (TIC 149109125,
V ~ 10.5), FEROS 2023-03-28T06:54:03, 1200 s, OBJECT,WAVE. It holds the
bias-subtracted, transposed detector rows around orders 6-10 (traces 12-21 of
the night's c_all) in two column blocks, 0-899 (order 0's blue end) and
3150-4095 (order 1's red end), with the night's trace polynomials, the
normalised flat of orders 0 and 1 and their wavelengths.
"""
from __future__ import annotations

import pathlib

import numpy as np
import pytest

from ceres3.instruments import ferosutils_fp as F

FIXTURE = pathlib.Path(__file__).parent / "data" / "feros_faint_halpha_join.npz"
APERTURE = 6          # ferospipe_fp ext_aperture
OB0, OB1 = 4, 6       # rows of the fixture's c_all holding the ob traces of orders 0 and 1
OLD_SPAN = 10


@pytest.fixture(scope="module")
def frame():
    z = np.load(FIXTURE)
    out = {k: z[k] for k in ("c_all", "wave", "flat_n")}
    for b in ("blue", "red"):
        d = z[f"{b}_data"].astype(float)
        x0, y0 = int(z[f"{b}_x0"]), int(z[f"{b}_y0"])
        cols = x0 + np.arange(d.shape[1])
        out[b] = {
            "data": d, "x0": x0, "y0": y0, "cols": cols,
            "Y": np.array([np.polyval(c, cols) for c in z["c_all"]]) - y0,
            "new": F.scattered_light(d, z["c_all"], x0=x0, y0=y0),
            "old": F.scattered_light(d, z["c_all"], span=OLD_SPAN, x0=x0, y0=y0),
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


def _orders(frame, model):
    """Orders 0 and 1 as plane 3 (flux / normalised flat) on the full 4096-px grid,
    zero outside the fixture's blocks."""
    f = np.zeros((2, 4096))
    for o, (b, tr) in enumerate((("blue", OB0), ("red", OB1))):
        blk = frame[b]
        fn = frame["flat_n"][o, blk["cols"]]
        f[o, blk["cols"]] = np.divide(_extract(blk, model, tr), fn, out=np.zeros_like(fn), where=fn > 0)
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
    # the old background left ~40 % extra flux at Halpha in order 0 of this frame
    assert np.median(old) / np.median(new) > 1.3


def test_halpha_orders_agree_across_their_overlap(frame):
    old, new = _halves(frame, "old"), _halves(frame, "new")
    # old: order 0 runs 13 % high in the blue half of the overlap, 14 % low in the red
    assert old[0] > 0.10 and old[1] < -0.10
    # new: 3.0 % and -3.7 %. What is left is not the scattered-light model (the
    # gaps on both sides of both traces agree with it to < 0.5 count/px): it
    # follows the comparison fibre's ThAr lines next to both Halpha orders.
    assert np.all(np.abs(new) < 0.045), new
