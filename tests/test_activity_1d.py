"""Regression tests for 1-D input path in ``ceres3.utils.activity.compute_activity``.

The archive branch of ExoAutomata's ``/api/cerespp/process/rvs`` endpoint feeds
``compute_activity`` a pre-merged 1-D spectrum (either a 2-D ``[wavelength, flux]``
primary HDU written by ``shared.spectra_prep._rest_frame_single`` or a ceres3
``SPECTRUM_1D`` binary-table extension). The original implementation assumed
3-D input and crashed at ``merge_echelle`` with ``too many indices for array``.
These tests lock in the three accepted input shapes, verify they produce the
same results, and pin down the error behaviour for obviously-malformed input.
"""
from __future__ import annotations

import numpy as np
import pytest
from astropy.io import fits

from ceres3.postprocess import process_spectrum
from ceres3.utils.activity import CaK, Ha, NaID1, compute_activity


N_LAYERS = 11


def _synthetic_1d_spectrum() -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Build a synthetic 1-D rest-frame spectrum covering Ca H&K → Na D."""
    wavelength = np.arange(3800.0, 6700.0, 0.05)
    flux = np.ones_like(wavelength)
    # Seed a few absorption-like dips at the lines compute_activity reads so
    # the result dict carries real numbers rather than -999 sentinels.
    for center, depth, sigma in (
        (CaK, 0.5, 0.7),
        (3968.47, 0.5, 0.7),  # CaH
        (Ha, 0.6, 0.3),
        (NaID1, 0.4, 0.3),
        (5889.95, 0.4, 0.3),  # NaID2
    ):
        flux -= depth * np.exp(-0.5 * ((wavelength - center) / sigma) ** 2)
    error = np.sqrt(np.clip(flux, 0.01, None))  # Poisson-like errors
    return wavelength, flux, error


def _pack_3d_cube(
    wavelength: np.ndarray, flux: np.ndarray, error: np.ndarray,
) -> np.ndarray:
    """Reshape a single-order spectrum into the ceres3 3-D ``_sp.fits`` layout.

    Single-order cube with shape ``(N_LAYERS, 1, n_pix)`` — ``merge_echelle``
    handles the 1-order degenerate case cleanly (no overlap stitching).
    """
    n_pix = wavelength.size
    cube = np.zeros((N_LAYERS, 1, n_pix))
    cube[0, 0, :] = wavelength
    cube[5, 0, :] = flux
    cube[6, 0, :] = 1.0 / error**2  # layer 6 is the inverse variance, not sigma
    cube[8, 0, :] = flux / np.clip(error, 1e-9, None)  # SNR
    return cube


@pytest.fixture
def synthetic_spectrum() -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    return _synthetic_1d_spectrum()


# ── compute_activity ──────────────────────────────────────────────────────


def test_3d_input_still_works(synthetic_spectrum) -> None:
    """Baseline: the legacy 3-D path still returns real activity values."""
    wavelength, flux, error = synthetic_spectrum
    cube = _pack_3d_cube(wavelength, flux, error)

    result = compute_activity(cube, instrument="feros")

    assert result["s_index"] != -999.0
    assert result["halpha"] != -999.0
    assert result["nai_d1d2"] != -999.0


def test_2d_array_matches_3d_post_merge(synthetic_spectrum) -> None:
    """A 2-D ``[wavelength, flux, error]`` primary HDU must produce the same
    activity indicators as the 3-D cube that would merge to the same
    1-D spectrum."""
    wavelength, flux, error = synthetic_spectrum
    cube = _pack_3d_cube(wavelength, flux, error)
    arr2d = np.vstack([wavelength, flux, error])

    result_3d = compute_activity(cube, instrument="feros")
    result_2d = compute_activity(arr2d, instrument="feros")

    for key in ("s_index", "halpha", "nai_d1d2", "hbeta", "mg_ib"):
        assert result_2d[key] == pytest.approx(result_3d[key], rel=1e-6), key
        assert result_2d[key + "_err"] == pytest.approx(result_3d[key + "_err"], rel=1e-6), key


def test_3d_layer6_is_read_as_inverse_variance(synthetic_spectrum) -> None:
    """Layer 6 of the cube is ivar; reading it as sigma inflated every index
    error by orders of magnitude (EXOAUTOMAT-628)."""
    wavelength, flux, error = synthetic_spectrum
    small = compute_activity(_pack_3d_cube(wavelength, flux, error * 0.01), instrument="feros")
    large = compute_activity(_pack_3d_cube(wavelength, flux, error), instrument="feros")

    assert 0 < small["halpha_err"] < large["halpha_err"]
    assert small["halpha_err"] == pytest.approx(0.01 * large["halpha_err"], rel=1e-3)


def test_2d_array_without_error_falls_back_to_poisson(synthetic_spectrum) -> None:
    """``[wavelength, flux]`` (no error row) still returns real values."""
    wavelength, flux, _ = synthetic_spectrum
    arr2d = np.vstack([wavelength, flux])

    result = compute_activity(arr2d, instrument="feros")

    assert result["s_index"] != -999.0
    assert result["halpha"] != -999.0


def test_bad_input_raises_valueerror(synthetic_spectrum) -> None:
    """A 1-D array (single column) is ambiguous; reject cleanly rather than
    letting it propagate a cryptic IndexError from deep in the pipeline."""
    wavelength, _, _ = synthetic_spectrum
    with pytest.raises(ValueError):
        compute_activity(wavelength, instrument="feros")


# ── process_spectrum (FITS sniffing) ──────────────────────────────────────


def test_process_spectrum_reads_2d_primary_hdu(tmp_path, synthetic_spectrum) -> None:
    """2-D primary HDU ``[wavelength, flux]`` — the shape ExoAutomata's
    archive flow writes via ``shared.spectra_prep._rest_frame_single``."""
    wavelength, flux, _ = synthetic_spectrum
    path = tmp_path / "archive_2d.fits"
    hdu = fits.PrimaryHDU(data=np.vstack([wavelength, flux]))
    hdu.header["INST"] = "feros"
    hdu.writeto(path, overwrite=True)

    result = process_spectrum(str(path), save_1d=False, update_fits=False)

    assert result["s_index"] != -999.0
    assert result["halpha"] != -999.0


def test_process_spectrum_reads_spectrum_1d_bintable(
    tmp_path, synthetic_spectrum,
) -> None:
    """Ceres3 ``SPECTRUM_1D`` binary-table layout (WAVELENGTH / FLUX / ERROR)."""
    wavelength, flux, error = synthetic_spectrum
    path = tmp_path / "archive_bintable.fits"
    col_w = fits.Column(name="WAVELENGTH", format="D", array=wavelength)
    col_f = fits.Column(name="FLUX", format="D", array=flux)
    col_e = fits.Column(name="ERROR", format="D", array=error)
    hdu = fits.BinTableHDU.from_columns([col_w, col_f, col_e])
    hdu.header["EXTNAME"] = "SPECTRUM_1D"
    primary = fits.PrimaryHDU()
    primary.header["INST"] = "feros"
    fits.HDUList([primary, hdu]).writeto(path, overwrite=True)

    result = process_spectrum(str(path), save_1d=False, update_fits=False)

    assert result["s_index"] != -999.0
    assert result["halpha"] != -999.0


def test_process_spectrum_reads_3d_cube_unchanged(tmp_path, synthetic_spectrum) -> None:
    """The native ceres3 3-D ``*_sp.fits`` path must remain unaffected."""
    wavelength, flux, error = synthetic_spectrum
    cube = _pack_3d_cube(wavelength, flux, error)
    path = tmp_path / "native_sp.fits"
    hdu = fits.PrimaryHDU(data=cube)
    hdu.header["INST"] = "feros"
    hdu.writeto(path, overwrite=True)

    result = process_spectrum(str(path), save_1d=False, update_fits=False)

    assert result["s_index"] != -999.0
    assert result["halpha"] != -999.0


def test_process_spectrum_reads_harps_s1d_layout(tmp_path, synthetic_spectrum) -> None:
    """HARPS / ESPRESSO ESO Phase-3 s1d layout — 1-D flux in the primary HDU
    with wavelength derived from CRVAL1 / CDELT1 / NAXIS1 header keywords.

    Every HARPS spectrum in ExoAutomata's MinIO archive uses this layout
    (verified against s3://astronomy/spectra_1d/<star>/HARPS.*.fits).
    Without this path, every HARPS cerespp archive job ends with
    ``n_success=0`` — the whole point of wiring up the archive flow.
    """
    wavelength, flux, _ = synthetic_spectrum
    path = tmp_path / "harps_s1d.fits"
    hdu = fits.PrimaryHDU(data=flux.astype(float))
    hdu.header["CRVAL1"] = float(wavelength[0])
    hdu.header["CDELT1"] = float(wavelength[1] - wavelength[0])
    hdu.header["NAXIS1"] = int(flux.size)
    hdu.header["INST"] = "harps"
    hdu.writeto(path, overwrite=True)

    result = process_spectrum(str(path), save_1d=False, update_fits=False)

    assert result["s_index"] != -999.0
    assert result["halpha"] != -999.0
    assert result["hei"] != -999.0
    assert result["nai_d1d2"] != -999.0


@pytest.mark.parametrize("filt, width", [("square", 20.0), ("triangle", 1.09)])
def test_band_error_matches_monte_carlo_scatter(filt, width):
    """The returned sigma is the error of the band's mean flux (not the per-pixel RMS)."""
    from ceres3.utils.activity import get_line_flux

    rng = np.random.default_rng(1)
    wavelength = np.arange(3890.0, 4010.0, 0.03)
    flux = np.ones_like(wavelength)
    err = np.full_like(wavelength, 0.05)
    line = 3968.47 if filt == "triangle" else 3901.07
    _, sigma = get_line_flux(wavelength, flux, line, width, filt=filt, error=err)
    draws = [get_line_flux(wavelength, flux + rng.normal(0, 0.05, flux.size), line, width, filt=filt)
             for _ in range(400)]
    scatter = np.std(draws)
    assert 0.7 < sigma / scatter < 1.4, (sigma, scatter)


def test_cube_is_measured_in_air_rest_frame():
    """A barycentric VACUUM cube at RV v gives the same Halpha as the air rest-frame spectrum."""
    from ceres3.utils.activity import compute_activity
    from ceres3.utils.correlation import ToVacuum

    rv = 25.0
    w_air = np.arange(6500.0, 6620.0, 0.02)
    def line_flux(w):
        return 1.0 - 0.6 * np.exp(-0.5 * ((w - 6562.808) / 0.4) ** 2)
    rest = compute_activity(np.vstack([w_air, line_flux(w_air), np.full_like(w_air, 0.01)]))
    w_obs_vac = ToVacuum(w_air) * (1 + rv / 299792.458)
    cube = np.zeros((11, 1, w_air.size))
    cube[0, 0], cube[5, 0], cube[6, 0], cube[8, 0] = w_obs_vac, line_flux(w_air), 1e4, 100.0
    shifted = compute_activity(cube, rv_kms=rv)
    unshifted = compute_activity(cube)
    assert abs(shifted['halpha'] - rest['halpha']) < 0.01 * rest['halpha']
    assert unshifted['halpha'] > rest['halpha'] * 1.5


# ── blaze-corrected (not normalised) 1-D product ──────────────────────────


def _multi_order_cube(n_orders=6, steps=(1.0, 1.15, 0.85, 1.2, 0.9, 1.05)):
    """Orders of a star with a 200-A-wide Balmer-like wing on a sloped continuum.

    Plane 3 carries the true flux times a different constant per order (CERES
    plane 3 is not on one scale), plus wild values over the outer 8 % of each
    order (the zeroed or blown-up flat division at the order ends). Plane 5 is normalised order by order,
    so its wing is gone.
    """
    cube = np.zeros((N_LAYERS, n_orders, 2000))
    lo0 = 6300.0
    true = lambda w: (1.0 + 2e-4 * (w - 6563.0)) * (1 - 0.3 * np.exp(-0.5 * ((w - 6563.0) / 80.0) ** 2))
    for k in range(n_orders):
        o = n_orders - 1 - k                      # order 0 is the bluest, as in merge_echelle
        w = np.linspace(lo0 + 90.0 * k, lo0 + 90.0 * k + 120.0, 2000)
        f = true(w)
        edge = (w < w[0] + 0.04 * 120) | (w > w[-1] - 0.04 * 120)
        cube[0, o] = w
        cube[3, o] = f * steps[k]
        cube[3, o][edge] *= 3.0
        cube[4, o] = (1e4 / steps[k] ** 2) * np.ones_like(w)
        cube[5, o] = f / np.polyval(np.polyfit(w, f, 2), w)
        cube[6, o] = 1e4
        cube[8, o] = 100.0
    return cube, true


def test_deblazed_merge_keeps_wings_and_joins_orders() -> None:
    from ceres3.utils.activity import merge_echelle_deblazed

    cube, true = _multi_order_cube()
    w, f, e = merge_echelle_deblazed(cube)
    assert np.all(np.diff(w) > 0)
    # one scale everywhere (that of the reddest order), the wing intact
    ratio = f / true(w)
    assert np.std(ratio) / np.mean(ratio) < 1e-3
    assert f[np.argmin(np.abs(w - 6563))] / f[np.argmin(np.abs(w - 6400))] == pytest.approx(
        true(6563.0) / true(6400.0), rel=1e-3)
    # errors are 1-sigma from the inverse variance, scaled with the flux
    assert np.median(e / f * true(w)) == pytest.approx(0.01, rel=1e-3)


def test_1d_file_carries_unnormalised_extension(tmp_path) -> None:
    cube, true = _multi_order_cube()
    out = tmp_path / "x_1d.fits"
    compute_activity(cube, instrument="feros", output_1d_path=str(out))
    with fits.open(out) as h:
        assert h["SPECTRUM_1D"].header["FLUXTYPE"] == "normalised"
        x = h["SPECTRUM_1D_FLUX"]
        assert x.header["FLUXTYPE"] == "blaze-corrected"
        w, f = x.data["WAVELENGTH"], x.data["FLUX"]
        ratio = f / true(w)
        assert np.std(ratio) / np.mean(ratio) < 1e-3
        assert np.all(x.data["ERROR"] > 0)


def test_deblazed_merge_crossfades_mismatched_orders() -> None:
    """A residual tilt between two scaled orders becomes a ramp, not a step."""
    from ceres3.utils.activity import merge_echelle_deblazed

    cube = np.zeros((N_LAYERS, 2, 2000))
    for o, (lo, tilt) in enumerate(((6400.0, 0.0), (6300.0, 0.04))):
        w = np.linspace(lo, lo + 140.0, 2000)
        cube[0, o] = w
        # order 1 (bluer) drifts by 4 % across its length relative to order 0
        cube[3, o] = 1.0 + tilt * (w - lo) / 140.0
        cube[4, o] = 1e6
        cube[8, o] = 100.0
    w, f, e = merge_echelle_deblazed(cube)
    assert np.all(np.diff(w) > 0)
    # the largest pixel-to-pixel change is a small fraction of the mismatch
    assert np.max(np.abs(np.diff(f))) < 2e-4
    # outside the overlap each order is returned untouched (up to its scale)
    red = w > 6300.0 + 140.0 * 0.95
    assert np.allclose(f[red], f[red][0], rtol=1e-9)
    # the error is the inverse-variance combination: smaller inside the overlap
    ovl = (w > 6400.0 + 7.0) & (w < 6433.0)
    assert np.all(e[ovl] <= e[red].max() * (1 + 1e-9))


def _beta_vir_cube():
    """Orders 0, 1, 12, 13, 17, 18 and 19 of a real FEROS CERES cube of beta Vir
    (HD 102870, 2012-06-06), planes 0, 3, 4 and 8; the rest are zero."""
    import pathlib
    z = np.load(pathlib.Path(__file__).parent / "data" / "feros_betavir_orders.npz")
    return z["cube"].astype(float), list(z["orders"])


def _smoothed_step(w, f, cube):
    """Largest jump in merged / (as observed) redder-order plane 3, on 1-A medians smoothed
    over 5 A, from 6 % into the red order to 15 A past the overlap. Stellar
    lines cancel because both are the same star on one wavelength solution;
    what is left is how the merge hands over from one order to the next."""
    from scipy.ndimage import median_filter

    W0, F0, W1 = cube[0, 0], cube[3, 0], cube[0, 1]
    g = (W0 > 0) & np.isfinite(F0) & (F0 > 0)
    a0, b0 = W0[g].min(), W0[g].max()
    hi = min(b0, W1[W1 > 0].max())
    grid = np.arange(a0 + 0.06 * (b0 - a0), hi + 15, 1.0)
    r = f / np.interp(w, W0[g], F0[g])
    prof = np.array([np.median(r[(w >= x) & (w < x + 1)]) for x in grid])
    sm = median_filter(prof / np.median(prof[-6:]), 5)
    return np.max(np.abs(np.diff(sm))[3:-3])


@pytest.mark.parametrize("pair", [(0, 1), (2, 3), (4, 5)])
@pytest.mark.parametrize("excess", [0.0, 0.08])
def test_deblazed_merge_has_no_step_on_real_feros_joins(pair, excess) -> None:
    """Real FEROS orders of beta Vir (Halpha 0/1, Hbeta 12/13, 17/18).

    As observed, the scaled orders agree to 0.3 %. Faint stars do not: on
    TOI-4939 frames the redder order runs 5-13 % high at the Halpha crossover,
    an excess that grows toward its low-blaze blue end. An additive excess of
    that kind (8 % of the continuum at the trimmed edge, decaying over 15 A)
    is injected into the redder order: the hard S/N-crossover stitch turns it
    into a step (10 % at Halpha, 2.4 % at Hbeta), the crossfade into a ramp
    with no 5-A-smoothed jump above 1 % (0.5 % without the excess)."""
    from ceres3.utils.activity import merge_echelle_deblazed

    cube, _ = _beta_vir_cube()
    sub = cube[:, list(pair)].copy()
    W, F = sub[0, 0], sub[3, 0]
    g = (W > 0) & np.isfinite(F) & (F > 0)
    lo = W[g].min() + 0.05 * np.ptp(W[g])
    F[g] += excess * np.percentile(F[g], 90) * np.exp(-np.clip(W[g] - lo, 0, None) / 15.0)
    w, f, e = merge_echelle_deblazed(sub)
    assert np.all(np.diff(w) > 0) and np.all(e > 0)
    assert _smoothed_step(w, f, cube[:, list(pair)]) < (5e-3 if excess == 0 else 1e-2)
