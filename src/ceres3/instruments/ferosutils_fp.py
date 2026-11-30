import matplotlib
matplotlib.use("Agg")
from astropy.io import fits as pyfits
import numpy as np
from numpy import median, sqrt, array, exp
import scipy
from scipy import signal, special, optimize, interpolate
import scipy.special as sp
import copy
import glob
import os
import matplotlib.pyplot as plt
import sys
from ceres3.utils import globalutils as GLOBALutils
from ceres3.utils import moonlight


import statsmodels.api as sm
lowess = sm.nonparametric.lowess

def gauss2(params, x):
    amp1 = params[0]
    amp2 = params[1]
    med1 = params[2]
    med2 = params[3]
    sig1 = params[4]
    sig2 = params[5]
    g1 = amp1 * np.exp(-0.5*((x-med1)/sig1)**2)
    g2 = amp2 * np.exp(-0.5*((x-med2)/sig2)**2)
    return g1 + g2

def res_gauss2(params, g, x):
    return g-gauss2(params, x)

def get_RG(h):
    # 2003 headers have no READ MODE card: they take the generic values below.
    mode = h.get('HIERARCH ESO DET READ MODE', None)
    if mode == 'normal':
        ron = 5.1
        gain = 3.2
    elif mode == 'slow':
        ron = 3.0
        gain = 1.0
    else:
        ron = 7.2
        gain = 2.7
    return ron, gain

def MedianCombine(ImgList, zero_bo=False, zero='MasterBias.fits'):
    """
    Median combine a list of images
    """
    if zero_bo:
        BIAS = pyfits.getdata(zero)

    n = len(ImgList)
    if n==0:
        raise ValueError("empty list provided!")

    h = pyfits.open(ImgList[0])[0]
    d = h.data
    d = OverscanTrim(d)
    d = b_col(d)
    if zero_bo:
        d -= BIAS
    d = np.round(d).astype('int')

    factor = 1.25
    if (n < 3):
        factor = 1

    #ronoise = factor * h.header['HIERARCH ESO CORA CCD RON'] / np.sqrt(n)
    #gain    = h.header['HIERARCH ESO CORA CCD GAIN']
    ronoise, gain = get_RG(h.header)
    ronoise = ronoise/np.sqrt(n)

    if (n == 1):
        return d, ronoise, gain
    else:
        for i in range(n-1):
            #print(i)
            h = pyfits.open(ImgList[i+1])[0]
            ot = OverscanTrim(h.data)
            ot = b_col(ot)
            if zero_bo:
                d = np.dstack((d,np.round((ot - BIAS)).astype('int')))
            else:
                d = np.dstack((d,np.round(ot).astype('int')))
        return np.median(d,axis=2), ronoise, gain

def OverscanTrim(d):
    """
    Overscan correct and Trim a refurbished FEROS image
    """
    ps = d[:,:48]
    os = d[:,-48:]
    s = 0.5*(np.median(ps,axis=1)+np.median(os,axis=1))
    c = np.polyfit(np.arange(len(s)),s,4)
    overscan = np.polyval(c,np.arange(len(s)))
    newdata = np.zeros(d[:,50:-50].shape)
    for i in range(len(overscan)):
        newdata[i,:] = d[i,50:-50] - overscan[i]
    return newdata

def b_col(d):

    d2 = np.zeros(d.shape)
    ps = [[1675.,4097., 219.],\
          [1675.,1780., 222.],\
          [   0.,4097., 320.],\
          [   0.,4097., 326.],\
          [1616.,1617., 334.],\
          [1617.,1641., 334.],\
          [1641.,1696., 335.],\
          [1696.,4097., 335.],\
          [1617.,1641., 338.],\
          [1622.,1741., 342.],\
          [1622.,1741., 343.],\
          [ 868.,4097., 646.],\
          [1514.,2101., 843.],\
          [1501.,1691., 857.],\
          [1501.,1691., 858.],\
          [1475.,1681., 883.],\
          [1459.,4097., 900.],\
          [1454.,1501., 916.],\
          [1404.,4907.,1062.],\
          [1404.,4907.,1063.],\
          [1404.,4907.,1064.],\
          [ 608.,4097.,1298.],\
          [   0., 608.,1299.],\
          [ 608.,4097.,1299.]]
    ps = np.array(ps).astype('int')
    for i in range(len(ps)):
        d2[ps[i][0]:ps[i][1],ps[i][2]] = 1
    ej = np.arange(d.shape[1])
    for i in range(d.shape[0]):
        vec = d[i]
        I = np.where(d2[i]==0)[0]
        I2 = np.where(d2[i]==1)[0]
        if len(I2)>0:
            tck = scipy.interpolate.splrep(ej[I],vec[I],k=1)
            d[i] = scipy.interpolate.splev(ej,tck)

    return d

def gauss(params, x):
    med = params[0]
    sig = params[1]
    g = np.exp(-0.5*(x-med)*(x-med)/(sig*sig))
    return g

def res_gauss(params, g, x):
    return g-gauss(params, x)

# Scattered moonlight adds a second dip at the moon's velocity. The two-Gaussian
# fit (moon mean fixed at the moon velocity, depth >= 0, width free) recovers the
# stellar RV only when that dip is deep enough to measure and resolved from the
# star's; otherwise it fits the star's own departure from a Gaussian (a shallow
# moon) or trades moon depth for stellar centre (an unresolved one), and does worse
# than the single Gaussian. EXOAUTOMAT-301: injection on real archive CCFs, and
# bright-moon RVs against the same targets' dark-time epochs.
#
# 1. Predict the moonlight: Krisciunas & Schaefer sky brightness at the target,
#    against the star's own count rate. Fit nothing unless the predicted bias of the
#    single-Gaussian RV exceeds MOON_GATE_FRAC of its error (or moon_corr.txt says so).
# 2. Fit the two Gaussians, and keep them only if the moon is resolved
#    (>= MOON_SEP_MIN single-Gaussian sigmas), its depth is within MOON_DEPTH_CONSIST
#    of the prediction and its width is that of sunlight through the mask.
# 3. Otherwise report the single Gaussian, and flag the RV when its predicted bias
#    exceeds MOON_FLAG_FRAC of its error: that moonlight is there and cannot be removed.
FEROS_SITE = (-70.7346, -29.2543, 2335.0)    # longitude, latitude [deg], height [m]
MOON_FIBRE_AREA = np.pi        # arcsec^2: the 2" FEROS object fibre
MOON_ZP_FULL = 12.2            # V mag giving 1 ADU/s/px at 5500 A with the whole source in the
                               # fibre; standards give 11.75 at typical coupling (11.9 at best)
MOON_K_V = 0.12                # V extinction at La Silla, mag/airmass
MOON_CCF_DEPTH = 0.35          # CCF depth of sunlight under the mask, per unit moonlight
MOON_PRED_SCALE = 1.8          # measured/predicted moon dip, calibrated on 1,380 bright-moon archive
                               # frames against their targets' dark-time epochs
MOON_SIGMA = 4.0               # km/s: width of sunlight's CCF (tau Ceti's is 3.8)
MOON_GATE_FRAC = 1.0 / 3.0
MOON_SEP_MIN = 1.7             # measured on the single Gaussian, which the moon drags and widens:
                               # about 2 sigma of the star's own CCF
MOON_DEPTH_CONSIST = 3.0
MOON_SIGMA_RANGE = (2.0, 8.0)  # km/s
MOON_FLAG_FRAC = 1.0


# CCF mask by effective temperature, the boundaries ExoAutomata assigns masks with
# (the HARPS DRS convention: G2 to ~K0, K5 for K1-K7, M2 for M dwarfs). Used when the
# targets file gives no mask, on the frame's Coelho classification (EXOAUTOMAT-308).
MASK_G2_MIN_TEFF = 5200.0
MASK_K5_MIN_TEFF = 3900.0


def mask_for_teff(teff):
    """'G2', 'K5' or 'M2' for a Teff in K; None when there is no usable Teff
    (the classification writes -999 when it did not run or failed)."""
    try:
        teff = float(teff)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(teff) or teff <= 0:
        return None
    if teff >= MASK_G2_MIN_TEFF:
        return 'G2'
    if teff >= MASK_K5_MIN_TEFF:
        return 'K5'
    return 'M2'


def moon_separation(moon_vel, rv, sigma):
    """|moon velocity - stellar CCF centre| in units of the stellar CCF Gaussian sigma.

    inf when the single-Gaussian fit gives no usable width or centre, so a failed
    fit never triggers the moon model."""
    try:
        moon_vel, rv, sigma = float(moon_vel), float(rv), float(sigma)
    except (TypeError, ValueError):
        return float('inf')
    if not (np.isfinite(moon_vel) and np.isfinite(rv) and np.isfinite(sigma)) or sigma <= 0:
        return float('inf')
    return abs(moon_vel - rv) / sigma


def star_count_rate(spec, texp, wave=5500.0):
    """Median extracted object counts per second and pixel in the order nearest `wave`."""
    try:
        texp = float(texp)
    except (TypeError, ValueError):
        return float('nan')
    if not texp > 0:
        return float('nan')
    w = spec[0]
    n = w.shape[1]
    o = int(np.argmin(np.abs(w[:, n // 2] - wave)))
    return float(np.median(spec[1, o, n // 4: 3 * n // 4])) / texp


def ccf_rv_error(sp_type, p1gau, snr):
    """The RV error CERES assigns from the CCF width, depth and SNR, in km/s."""
    if sp_type == 'G2':
        A, B = 0.11081, 0.0016
    else:
        A, B = 0.08900, 0.00311
    rverr = B + (1.6 + 0.2 * p1gau[2]) * A / np.round(snr)
    depth_fact = 1. + p1gau[0] / (p1gau[2] * np.sqrt(2 * np.pi))
    if depth_fact < 0.6:
        depth_fact = 0.6
    if depth_fact >= 1.:
        rverr2 = -999.000
    else:
        rverr2 = rverr * (1 - 0.6) / (1 - depth_fact)
    if rverr2 <= 0.002:
        rverr2 = 0.002
    return rverr2


def predict_moon(mjd, ra, dec, star_rate, vels, p1gau, moon_vel, site=FEROS_SITE):
    """Predicted moonlight for a frame and the bias it would put on the single-Gaussian RV.

    Returns sky_mag (V mag/arcsec^2, inf with the Moon down), ratio (moonlight /
    starlight in the fibre), depth (the moon dip in CCF units) and bias (km/s).
    Never raises: a frame whose prediction cannot be made gets no moon treatment.
    """
    out = {'sky_mag': float('inf'), 'ratio': 0.0, 'depth': 0.0, 'bias': 0.0, 'moon_alt': float('nan')}
    try:
        geo = moonlight.moon_geometry(mjd, ra, dec, *site)
        out['moon_alt'] = geo['moon_alt']
        sky = moonlight.ks_sky_brightness(geo['phase_angle'], geo['separation'],
                                          90.0 - geo['moon_alt'], 90.0 - geo['target_alt'], k=MOON_K_V)
        out['sky_mag'] = sky
        ratio = moonlight.moonlight_ratio(sky, star_rate, MOON_ZP_FULL, MOON_FIBRE_AREA)
        if not np.isfinite(ratio):
            return out
        out['ratio'] = ratio
        out['depth'] = ratio / (1.0 + ratio) * MOON_CCF_DEPTH * MOON_PRED_SCALE
        star_depth = -p1gau[0] / (p1gau[2] * np.sqrt(2 * np.pi))
        out['bias'] = moonlight.predicted_bias(vels, star_depth, p1gau[1], p1gau[2],
                                               out['depth'], moon_vel, MOON_SIGMA, sigma_res=4.0)
    except Exception as exc:
        print(f'\t\t\tWARNING: no moonlight prediction for this frame ({exc})')
    return out


def moon_can_bias(bias, rv_err):
    """True when the predicted moon bias is large enough to try the two-Gaussian fit."""
    return bool(rv_err > 0 and abs(bias) > MOON_GATE_FRAC * rv_err)


def moon_flags_rv(bias, rv_err):
    """True when uncorrected moonlight would bias the RV by more than its error."""
    return bool(rv_err > 0 and abs(bias) > MOON_FLAG_FRAC * rv_err)


def moon_component(p1gau_m):
    """Depth (CCF units) and width (km/s) of the moon dip from a moon_bounded XC_Final_Fit."""
    if len(p1gau_m) < 5:
        return 0.0, 0.0
    return float(-p1gau_m[0] * p1gau_m[3]), float(p1gau_m[4])


def accept_moon_fit(p1gau, p1gau_m, moon_vel, depth_pred):
    """Keep the two-Gaussian fit? Returns (accepted, reason it was not)."""
    sep = moon_separation(moon_vel, p1gau[1], p1gau[2])
    if not sep >= MOON_SEP_MIN:
        return False, f'moon unresolved ({sep:.1f} sigma)'
    if not depth_pred > 0:
        return False, 'no moonlight predicted'
    depth, width = moon_component(p1gau_m)
    q = depth / depth_pred
    if not (1.0 / MOON_DEPTH_CONSIST <= q <= MOON_DEPTH_CONSIST):
        return False, f'moon depth {q:.2f}x the prediction'
    if not (MOON_SIGMA_RANGE[0] <= width <= MOON_SIGMA_RANGE[1]):
        return False, f'moon width {width:.1f} km/s'
    return True, ''


def hasFP(h):
    mjd,mjd0 = mjd_fromheader(h)
    if h[0].header['HIERARCH ESO DPR TYPE'] == 'WAVE' or h[0].header['HIERARCH ESO DPR TYPE'] == 'OBJECT,WAVE':
        if mjd > 58448:
            if h[0].header['HIERARCH ESO INS CALMIRR2 ID'] == 'LAMP1' and 'ESO INS LAMP1 SWSIM' in h[0].header.keys():
                return True
    return False

def FileClassify(diri, log, lamp='LAMP3', dir_calib=None):
    """
    Classifies all files in a directory and writes a night log of science images
    """

    # define output lists
    simThAr_sci = []
    simSky_sci  = []
    biases      = []
    bias_dates  = []
    flat_dates  = []
    flats       = []
    ThArNe_ref  = []
    ThAr_Ne_ref = []
    ThArNe_ref_dates  = []
    ThAr_Ne_ref_dates = []
    darks       = []
    dark_times  = []
    ThAr_FP     = []
    FP_FP       = []
    FP_sci      = []
    old_wave    = []

    f = open(log,'w')
    bad_files = []
    if os.access(diri+'bad_files.txt',os.F_OK):
        bf = open(diri+'bad_files.txt')
        linesbf = bf.readlines()
        for line in linesbf:
            bad_files.append(diri+line[:-1])
        bf.close()

    if dir_calib is not None:
        if os.access(dir_calib+'bad_files.txt',os.F_OK):
            bf = open(dir_calib+'bad_files.txt')
            linesbf = bf.readlines()
            for line in linesbf:
                bad_files.append(dir_calib+line[:-1])
            bf.close()

    all_files = glob.glob(diri+"*fits")
    if dir_calib is not None:
        all_files += glob.glob(dir_calib+"*fits")

    jj = 0
    for archivo in all_files:

        jj+=1
        dump = False
        for bf in bad_files:
            if archivo == bf:
                dump = True
                break

        if not dump:
            h = pyfits.open(archivo)

            print(archivo, h[0].header['HIERARCH ESO DPR TYPE'])
            mjd,mjd0 = mjd_fromheader(h)
            if h[0].header['HIERARCH ESO DPR TYPE'] == 'OBJECT,WAVE' or h[0].header['HIERARCH ESO DPR TYPE'] == 'VELOC,WAVE':
                if mjd < 58448:
                    simThAr_sci.append(archivo)
                else:
                    #if h[0].header['HIERARCH ESO INS CALMIRR2 ID'] == 'LAMP1' and 'ESO INS LAMP1 SWSIM' in h[0].header.keys():
                     #   FP_sci.append(archivo)
                    #elif h[0].header['HIERARCH ESO INS CALMIRR2 ID'] == 'LAMP3':
                    simThAr_sci.append(archivo)
                obname = h[0].header['OBJECT']
                ra     = h[0].header.get('HIERARCH ESO INS ADC1 RA', h[0].header.get('RA', -999.))
                delta  = h[0].header.get('HIERARCH ESO INS ADC1 DEC', h[0].header.get('DEC', -999.))
                try:
                    airmass= h[0].header['HIERARCH ESO TEL AIRM START']
                except:
                    airmass = -999.
                texp   = h[0].header['EXPTIME']
                date   = h[0].header['DATE-OBS']
                line = "%-15s %10s %10s %8.2f %4.2f %s %8s %s\n" % (obname, ra, delta, texp, airmass, h[0].header['HIERARCH ESO DPR TYPE'], date, archivo)
                f.write(line)
            elif h[0].header['HIERARCH ESO DPR TYPE'] == 'OBJECT,SKY' or h[0].header['HIERARCH ESO DPR TYPE'] == 'VELOC,SKY':
                simSky_sci.append(archivo)
                obname = h[0].header['OBJECT']
                ra     = h[0].header.get('HIERARCH ESO INS ADC1 RA', h[0].header.get('RA', -999.))
                delta  = h[0].header.get('HIERARCH ESO INS ADC1 DEC', h[0].header.get('DEC', -999.))
                try:
                    airmass= h[0].header['HIERARCH ESO TEL AIRM START']
                except:
                    airmass = -999.
                texp   = h[0].header['EXPTIME']
                date   = h[0].header['DATE-OBS']
                line = "%-15s %10s %10s %8.2f %4.2f %s %8s %s\n" % (obname, ra, delta, texp, airmass, h[0].header['HIERARCH ESO DPR TYPE'], date, archivo)
                f.write(line)

            elif h[0].header['HIERARCH ESO DPR TYPE'] == 'BIAS':
                biases.append(archivo)
                bias_dates.append(mjd)

            elif h[0].header['HIERARCH ESO DPR TYPE'] == 'FLAT':
                flats.append(archivo)
                flat_dates.append(mjd)

            elif h[0].header['HIERARCH ESO DPR TYPE'] == 'WAVE':
                if mjd > 58448:
                    if h[0].header['HIERARCH ESO INS CALMIRR2 ID'] == 'LAMP1' and 'ESO INS LAMP1 SWSIM' in h[0].header.keys():
                        FP_FP.append(archivo)
                    elif h[0].header['HIERARCH ESO INS CALMIRR2 ID'] == 'LAMP1':
                        ThAr_FP.append(archivo)
                    elif h[0].header['HIERARCH ESO INS CALMIRR2 ID'] == 'LAMP3':
                        ThAr_Ne_ref.append(archivo)
                        ThAr_Ne_ref_dates.append( mjd )
                else:
                    old_wave.append((archivo, mjd, h[0].header.get('HIERARCH ESO INS CALMIRR2 ID', '')))

            elif h[0].header['HIERARCH ESO DPR TYPE'] == 'DARK':
                darks.append(archivo)
                dark_times.append(h[0].header['EXPTIME'])

    f.close()
    # Pre-2018 ThAr frames. Early FEROS (2003-2004) lit the ThAr lamp through LAMP1,
    # not LAMP3: with none on the requested lamp the night's most used lamp is taken.
    use_lamp = lamp
    if old_wave and not any(w[2] == lamp for w in old_wave):
        ids = [w[2] for w in old_wave]
        use_lamp = max(sorted(set(ids)), key=ids.count)
        print(f"\tNo WAVE frame on {lamp}; using the night's {use_lamp} ThAr frames")
    for archivo, mjd, lid in old_wave:
        if lid == use_lamp:
            ThArNe_ref.append(archivo)
            ThArNe_ref_dates.append(mjd)
            ThAr_Ne_ref.append(archivo)
            ThAr_Ne_ref_dates.append(mjd)
    biases, bias_dates = np.array(biases), np.array(bias_dates)
    flats, flat_dates  = np.array(flats), np.array(flat_dates)
    darks, dark_times  = np.array(darks), np.array(dark_times)
    FP_FP, ThAr_FP, FP_sci = np.array(FP_FP), np.array(ThAr_FP), np.array(FP_sci)
    IS = np.argsort(bias_dates)
    biases, bias_dates = biases[IS], bias_dates[IS]
    IS = np.argsort(flat_dates)
    flats, flat_dates = flats[IS], flat_dates[IS]

    return biases, flats, ThArNe_ref, ThAr_Ne_ref, simThAr_sci, simSky_sci, ThArNe_ref_dates, ThAr_Ne_ref_dates, darks, dark_times, ThAr_FP, FP_FP, FP_sci

def mjd_fromheader(h):
    """
    return modified Julian date from header
    """

    datetu = h[0].header['DATE-OBS']
    if len(datetu) < 23:
        mjd_start = h[0].header['MJD-OBS']
        mjd0 = 2400000.5
    else:
        #print(datetu)
        mjd0,mjd,i = GLOBALutils.iau_cal2jd(int(datetu[:4]),int(datetu[5:7]),int(datetu[8:10]))
        ho = int(datetu[11:13])
        mi = int(datetu[14:16])
        se = float(datetu[17:])
        ut = float(ho) + float(mi)/60.0 + float(se)/3600.0
        mjd_start = mjd + ut/24.0

    secinday = 24*3600.0
    fraction = 0.5
    texp     = h[0].header['EXPTIME'] #sec

    mjd = mjd_start + (fraction * texp) / secinday

    return mjd, mjd0

def Lines_mBack(thar, sd,  thres_rel=3, pl=False):
    """
    Given an extracted ThAr order, return a version where the background has been removed
    """


    L = np.where(sd > 0)

    # initial background estimate, simple 25% percentile on a 100-pixel filter
    bkg = np.zeros( len(sd) )
    bkg[L] = scipy.signal.order_filter(thar[L],np.ones(101),25)
    d = thar - bkg

    lines = FindLines_simple_sigma(d,sd, thres=thres_rel)
    # Now, mask these lines
    mask = np.ones( len(sd) )

    for kk in lines:
        #mask region
        if (d[kk] > 10000):
            mask[kk-3:kk+4] = 0
        elif (d[kk] > 5000):
            mask[kk-3:kk+4] = 0
        elif (d[kk] > 1000):
            mask[kk-3:kk+4] = 0
        else:
            mask[kk-3:kk+4] = 0

    # New, final background estimnate
    X = np.array( range( len( d ) ) )
    K = np.where((sd > 0) & (mask > 0))

    bkg = np.zeros( len(sd) )
    bkg_T = lowess(thar[K].astype('double'), X[K],frac=0.2,it=3,return_sorted=False)
    tck1 = scipy.interpolate.splrep(X[K],bkg_T,k=1)
    bkg[L] = scipy.interpolate.splev(X[L],tck1)

    return bkg

def FindLines_simple_sigma(d,sd,thres=3):
    """
    Given an array, find lines above a sigma-threshold
    """
    L = np.where( (d > (thres*sd)) & (d > 0) )
    lines = []
    for i in range(np.shape(L)[1]):
        j = L[0][i]
        if ((d[j] > d[j-1]) & (d[j-1] > d[j-2]) & (d[j] > d[j+1]) & (d[j+1] > d[j+2])):
            lines.append(j)

    return lines

### wavelength calibration routines ###
def sigma_clip(vec,lim=3.0):
    while True:
        med = np.median(vec)
        res = vec - med
        rms = np.sqrt(np.var(res))
        I   = np.where(np.absolute(res) < lim*rms)[0]
        if len(I) == len(vec):
            break
        else:
            vec = vec[I]
    return vec

def get_dark(time,dnames,dtimes):
    print(dnames)
    print(dtimes)
    print(time)
    if len(dnames) == 0:
        return 0.
    elif len(dnames) == 1:
        darko = pyfits.getdata(dnames[0])
        dark  = darko * float(time)/float(dtimes[0])
        print(np.median(darko),np.median(dark))
        return darko
    elif len(dnames) == 2:
        sc0 = pyfits.getdata(dnames[0]).astype('float')
        sc1 = pyfits.getdata(dnames[1]).astype('float')
        t0,t1 = float(dtimes[0]),float(dtimes[1])
        m = (sc1 - sc0) / (t1 - t0)
        n = sc1 - m*t1
        darko =  m*float(time) + n
        print(np.median(sc0),np.median(sc1))
        print(np.median(sc1*time/dtimes[1]),np.median(sc0*time/dtimes[0]))
        print(np.median(darko))
        return darko


# ---------------------------------------------------------------------------
# Order-trace labelling
#
# ferospipe_fp used to drop the first two traces returned by GLOBALutils.get_them
# (c_all[2:], meant to be the order -1 pair) and assume the rest alternate ob, co
# from order 0 upwards. When the master flat misses a trace -- typically the weak
# red-end comparison traces co-1/co0 -- every later order is then calibrated with
# its neighbour's line list, and an odd trace count crashes the ob/co split.
# label_traces identifies every detected trace instead, by matching the set to a
# template of the 74 physical traces (orders -1..35 x ob/co) with one global
# cross-dispersion offset.
# ---------------------------------------------------------------------------

TRACE_TEMPLATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                   'data', 'feros_trace_template.txt')
TRACE_N_ORDERS      = 36              # orders 0..35 are kept, one ob and one co trace each
TRACE_O0            = 8               # ferospipe_fp o0: first wavelength-calibrated order
TRACE_N_USEFUL      = 25              # ferospipe_fp n_useful: number of calibrated orders
TRACE_OFFSET_RANGE  = (-10.0, 10.0)   # plausible global offset w.r.t. the template [px]; 2017-2026 span -6.5..+5.25
TRACE_SEARCH_MARGIN = 3.0             # the offset search extends this far beyond the plausible range [px]
TRACE_SEARCH_STEP   = 0.05            # [px]
TRACE_MATCH_CAP     = 2.0             # truncation of the robust matching cost [px]
TRACE_USED_TOL      = 2.0             # max residual of a trace in the used order range [px]; healthy nights <= 1.43
TRACE_OUTER_TOL     = 6.0             # max residual outside it [px]; weak edge traces are fitted up to ~4.8 px off
TRACE_AMBIG_MARGIN  = 0.25            # runner-up offset must leave >= 25% more of the set unexplained
TRACE_EVAL_FRACS    = (0.125, 0.5, 0.875)  # columns (fraction of npix) where residuals are measured

_trace_template_cache = {}


class FerosTraceError(RuntimeError):
    """The FEROS order traces cannot be labelled (or a calibration's traces are
    misregistered): reducing on would calibrate orders with the wrong line lists."""
    PREFIX = 'FEROS trace labelling failed'

    def __init__(self, msg):
        msg = str(msg)
        if not msg.startswith(self.PREFIX):
            msg = f'{self.PREFIX}: {msg}'
        super().__init__(msg)


def _trace_label(order, fibre):
    return f'{fibre}{int(order)}'


def load_trace_template(path=None):
    """Load the packaged FEROS trace template (see the data file header for how it
    was built). Returns a dict with 'order' (int array, -1..35), 'fibre' ('ob'/'co'),
    'labels', 'coeffs' (np.polyval order, highest power first), 'npix', 'meta', 'path'.
    Rows are sorted by increasing cross-dispersion position."""
    path = TRACE_TEMPLATE_FILE if path is None else path
    if path in _trace_template_cache:
        return _trace_template_cache[path]
    meta, orders, fibres, coeffs = {}, [], [], []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            if line.startswith('#'):
                key, sep, val = line[1:].partition(':')
                if sep and key.strip() and ' ' not in key.strip():
                    meta[key.strip()] = val.strip()
                continue
            tok = line.split()
            orders.append(int(tok[0]))
            fibres.append(tok[1])
            coeffs.append([float(v) for v in tok[5:]])
    tmpl = {
        'order': np.array(orders, dtype=int),
        'fibre': np.array(fibres),
        'labels': [_trace_label(o, fb) for o, fb in zip(orders, fibres)],
        'coeffs': np.array(coeffs, dtype=float),
        'npix': int(meta['npix']),
        'meta': meta,
        'path': path,
    }
    _trace_template_cache[path] = tmpl
    return tmpl


def _match_traces(c_raw, npix, o0, n_useful, template):
    """Core of label_traces/legacy_trace_ok: global offset + nearest-template
    assignment. Returns (offset, slot, res, diag) where slot[i] is the template row
    of raw trace i (-1 if rejected) and res[i] its max |residual| over the evaluation
    columns. Raises FerosTraceError for an implausible or ambiguous offset, or when a
    trace inside the used order range cannot be explained."""
    tmpl = load_trace_template(template)
    if int(npix) != tmpl['npix']:
        raise FerosTraceError(f"flat has {npix} dispersion columns, the trace template "
                              f"{os.path.basename(tmpl['path'])} was built for {tmpl['npix']}")
    c_raw = np.atleast_2d(np.asarray(c_raw, dtype=float))
    n_raw = c_raw.shape[0]
    cols = [int(fr * npix) for fr in TRACE_EVAL_FRACS]
    ic = cols.index(int(0.5 * npix))
    yr = np.array([[np.polyval(c, x) for x in cols] for c in c_raw]).reshape(n_raw, len(cols))
    yt = np.array([[np.polyval(c, x) for x in cols] for c in tmpl['coeffs']])
    good = np.all(np.isfinite(yr), axis=1)
    if good.sum() == 0:
        raise FerosTraceError(f'no usable traces among the {n_raw} detected')

    # Robust cost of one global offset: truncated quadratic distance of every raw
    # trace to its nearest template trace at the centre column.
    lo, hi = TRACE_OFFSET_RANGE
    grid = np.arange(lo - TRACE_SEARCH_MARGIN, hi + TRACE_SEARCH_MARGIN + 1e-9, TRACE_SEARCH_STEP)
    d = np.abs(yr[good, ic][None, :, None] - (yt[None, None, :, ic] + grid[:, None, None])).min(axis=2)
    cost = (np.minimum(d, TRACE_MATCH_CAP)**2).sum(axis=1) / (good.sum() * TRACE_MATCH_CAP**2)
    ib = int(np.argmin(cost))
    far = np.abs(grid - grid[ib]) > 2 * TRACE_MATCH_CAP
    i2 = int(np.argmin(np.where(far, cost, np.inf))) if far.any() else ib
    diag = {'cost_best': float(cost[ib]), 'runner_up_offset_px': float(grid[i2]),
            'cost_runner_up': float(cost[i2])}
    if not (lo <= grid[ib] <= hi):
        raise FerosTraceError(f'best global offset {grid[ib]:+.2f} px is outside the plausible '
                              f'range {lo:+.1f}..{hi:+.1f} px of the trace template')
    if cost[i2] - cost[ib] < TRACE_AMBIG_MARGIN:
        raise FerosTraceError(f'ambiguous global offset: {grid[ib]:+.2f} px (cost {cost[ib]:.2f}) vs '
                              f'{grid[i2]:+.2f} px (cost {cost[i2]:.2f}) from {n_raw} detected traces')

    # Refine: nearest-template assignment, offset = median residual of the traces
    # within the cost cap, iterate.
    def assign(off):
        slot = np.full(n_raw, -1)
        r = np.full((n_raw, len(cols)), np.inf)
        slot[good] = np.argmin(np.abs(yr[good, ic][:, None] - (yt[None, :, ic] + off)), axis=1)
        r[good] = yr[good] - yt[slot[good]] - off
        return slot, r

    off = float(grid[ib])
    for _ in range(5):
        slot, r = assign(off)
        close = np.abs(r[:, ic]) <= TRACE_MATCH_CAP
        new = off + float(np.median(r[close, ic])) if close.any() else off
        converged = abs(new - off) < 1e-3
        off = new
        if converged:
            break
    slot, r = assign(off)
    res = np.max(np.abs(r), axis=1)
    if not (lo <= off <= hi):
        raise FerosTraceError(f'global offset {off:+.2f} px is outside the plausible range '
                              f'{lo:+.1f}..{hi:+.1f} px of the trace template')

    orders = tmpl['order']
    in_used = (orders >= o0) & (orders < o0 + n_useful)

    def y0(i):
        return f'y={yr[i, ic]:.1f}'

    for i in range(n_raw):
        if slot[i] < 0:
            continue
        tol = TRACE_USED_TOL if in_used[slot[i]] else TRACE_OUTER_TOL
        if res[i] > tol:
            if in_used[slot[i]]:
                # A stray full-length trace (seen between orders on 2003-2004 flats)
                # whose nearest slot is already filled by a trace inside tolerance is
                # not an order: drop it. A slot with no good trace still raises.
                if np.any((slot == slot[i]) & (res <= tol) & (np.arange(n_raw) != i)):
                    slot[i] = -1
                    continue
                raise FerosTraceError(f'trace at {y0(i)} does not match the template: nearest is '
                                      f"{tmpl['labels'][slot[i]]} (used order range) with a "
                                      f'{res[i]:.1f} px residual > {tol:.1f} px')
            slot[i] = -1
    for k in np.unique(slot[slot >= 0]):
        dup = np.where(slot == k)[0]
        if len(dup) > 1:
            if in_used[k]:
                raise FerosTraceError(f"{len(dup)} detected traces ({', '.join(y0(i) for i in dup)}) "
                                      f"compete for {tmpl['labels'][k]} in the used order range")
            slot[dup[dup != dup[np.argmin(res[dup])]]] = -1
    diag['y_centre'] = yr[:, ic]
    return off, slot, res, diag


def label_traces(c_raw, npix, o0=TRACE_O0, n_useful=TRACE_N_USEFUL, template=None):
    """Label the traces found by GLOBALutils.get_them on a FEROS master flat.

    c_raw : (n_raw, ncoef) trace polynomials (np.polyval order, x = dispersion column,
            y = row of the transposed flat), any count and any subset of the 74 traces.
    npix  : number of dispersion columns of the transposed flat (Flat.T.shape[1]).

    Returns (c_all, info). c_all has exactly 72 rows, orders 0..35 interleaved ob, co
    (the layout ferospipe_fp always assumed after c_all[2:]); detected traces are
    identified by matching the whole set to the template with one global offset.
    Traces missing OUTSIDE the used orders [o0, o0+n_useful) are synthesised from the
    template shifted by that offset and listed in info['synthesized']; a trace missing
    inside it, an unexplained trace inside it, or an implausible/ambiguous offset raise
    FerosTraceError.

    info: n_raw, offset_px, matched (kept rows taken from detected traces), synthesized
    (labels), max_residual_px (over kept detected traces), max_residual_used_px,
    dropped (labels of detected traces outside orders 0..35), rejected_y_px (centre
    positions of detected traces matching no template trace), cost_best,
    runner_up_offset_px, cost_runner_up, template."""
    tmpl = load_trace_template(template)
    c_raw = np.atleast_2d(np.asarray(c_raw, dtype=float))
    off, slot, res, diag = _match_traces(c_raw, npix, o0, n_useful, template)
    ncoef = c_raw.shape[1]
    raw_of = {int(k): i for i, k in enumerate(slot) if k >= 0}
    c_all, synthesized, missing_used = [], [], []
    for order in range(TRACE_N_ORDERS):
        for fib in ('ob', 'co'):
            k = int(np.where((tmpl['order'] == order) & (tmpl['fibre'] == fib))[0][0])
            if k in raw_of:
                c_all.append(c_raw[raw_of[k]])
                continue
            if o0 <= order < o0 + n_useful:
                missing_used.append(_trace_label(order, fib))
                continue
            ct = tmpl['coeffs'][k].copy()
            ct[-1] += off
            if len(ct) < ncoef:
                ct = np.concatenate([np.zeros(ncoef - len(ct)), ct])
            elif len(ct) > ncoef:
                x = np.arange(npix, dtype=float)
                ct = np.polyfit(x, np.polyval(ct, x), ncoef - 1)
            c_all.append(ct)
            synthesized.append(_trace_label(order, fib))
    if missing_used:
        raise FerosTraceError(f"{len(missing_used)} trace(s) in the used order range "
                              f"{o0}..{o0 + n_useful - 1} not found on the master flat: "
                              f"{', '.join(missing_used)} ({c_raw.shape[0]} traces detected, "
                              f"global offset {off:+.2f} px)")
    c_all = np.array(c_all)
    yc = np.array([np.polyval(c, int(0.5 * npix)) for c in c_all])
    if np.any(np.diff(yc) <= 0):
        raise FerosTraceError('labelled traces are not ordered in cross-dispersion')
    kept = [i for i, k in enumerate(slot) if k >= 0 and 0 <= tmpl['order'][k] < TRACE_N_ORDERS]
    used = [i for i in kept if o0 <= tmpl['order'][slot[i]] < o0 + n_useful]
    info = {
        'n_raw': int(c_raw.shape[0]),
        'offset_px': float(off),
        'matched': len(kept),
        'synthesized': synthesized,
        'max_residual_px': float(max(res[kept])) if kept else float('nan'),
        'max_residual_used_px': float(max(res[used])) if used else float('nan'),
        'dropped': [tmpl['labels'][slot[i]] for i in range(len(slot))
                    if slot[i] >= 0 and not 0 <= tmpl['order'][slot[i]] < TRACE_N_ORDERS],
        'rejected_y_px': [round(float(diag['y_centre'][i]), 2) for i in range(len(slot)) if slot[i] < 0],
        'cost_best': diag['cost_best'],
        'runner_up_offset_px': diag['runner_up_offset_px'],
        'cost_runner_up': diag['cost_runner_up'],
        'template': os.path.basename(tmpl['path']),
    }
    return c_all, info


def legacy_trace_ok(c_all, npix, o0=TRACE_O0, n_useful=TRACE_N_USEFUL, template=None):
    """True iff a pre-1.2 72-row c_all (get_them output after c_all[2:]) is the
    identity labelling, i.e. row 2j is order j ob and row 2j+1 order j co for every
    row. Never raises."""
    try:
        c_all = np.asarray(c_all, dtype=float)
        if c_all.ndim != 2 or c_all.shape[0] != 2 * TRACE_N_ORDERS:
            return False
        tmpl = load_trace_template(template)
        off, slot, res, diag = _match_traces(c_all, npix, o0, n_useful, template)
        want = [int(np.where((tmpl['order'] == j // 2) &
                             (tmpl['fibre'] == ('ob' if j % 2 == 0 else 'co')))[0][0])
                for j in range(2 * TRACE_N_ORDERS)]
        return bool(np.array_equal(slot, want))
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Wavelength-solution quality: ThAr grading, reference selection and the
# calibration assessment (ceres3 1.2).
#
# Everything below is FEROS-specific and self-contained. It grades each ThAr
# global wavelength solution on the number of lines that survived the fit and on
# the TRUE global RMS of those lines (m/s), picks the nightly reference among the
# healthy ones, builds the science header cards that record the outcome, and
# summarises a reduced calibration directory for downstream consumers
# (calib_quality.json, ExoAutomata).
# ---------------------------------------------------------------------------
import json
import pickle
import time

REF_MIN_LINES  = 1200   # fewer surviving lines than this: at best 'degraded'
REF_MAX_RMS_MS = 150    # true global RMS above this (m/s): 'bad'

WAVSOL_VERSION        = 2   # wavsolpars.pkl layout that carries a 'quality' record
SHIFTS_VERSION        = 2   # shifts.pkl layout that carries per-ThAr grades
CALIB_QUALITY_VERSION = 1   # schema of assess_calibration() / calib_quality.json
CALIB_QUALITY_FILE    = 'calib_quality.json'

DRIFT_MAX_ERR_MS = 5.0      # drift precision the science frames are held to

# Largest gap [min] between an ObjCal frame whose own drift fit failed and the
# nearest measured drift of the night for which the interpolated drift is used
# (EXOAUTOMAT-242). Leave-one-out on 449 measured tau Ceti frames, interpolating
# from the same night's measured drifts of any target: |error| median 7.3 m/s
# (p90 23) at <15 min, 10.9 (p90 29) at 15-30 min, 21 (p90 38) at 30-60 min,
# 27 (p90 90) at 60-90 min, and 60-90 m/s beyond 3 h. A failed frame left
# uncorrected is off by its whole drift, ~86 m/s typical. At 60 min the p90
# error is still under half of that; beyond it the p90 reaches the drift itself.
DRIFT_INTERP_MAX_GAP_MIN = 60.0

DRIFT_SOURCE_MEASURED     = 'MEASURED'
DRIFT_SOURCE_INTERPOLATED = 'INTERPOLATED'
DRIFT_SOURCE_NONE         = 'NONE'

# FEROS geometry of the global solution, used only to re-evaluate a pre-1.2
# pickle whose stored residuals do not match its stored lines (see
# _kept_residuals_ms). New pickles record these values themselves.
_FEROS_O0    = 8
_FEROS_OO0   = 26
_FEROS_NPIX  = 4096
_FEROS_NX    = 5
_FEROS_NM    = 7
_SPEED_OF_LIGHT = 299792458.0


def _finite(v):
    try:
        return v is not None and bool(np.isfinite(float(v)))
    except (TypeError, ValueError):
        return False


def grade_wavsol(nlines_ob, nlines_co, rms_ob, rms_co, floor_hit_ob=False, floor_hit_co=False):
    """
    Grade a ThAr global wavelength solution (object + comparison fibre).

    good     : min(nlines) >= REF_MIN_LINES, max(rms) <= REF_MAX_RMS_MS, no cull-floor hit
    degraded : max(rms) <= REF_MAX_RMS_MS otherwise (too few lines, or culling
               was stopped by the floor with outliers left)
    bad      : anything else, including missing numbers
    """
    if not all(_finite(v) for v in (nlines_ob, nlines_co, rms_ob, rms_co)):
        return 'bad'
    nmin = min(int(nlines_ob), int(nlines_co))
    rmax = max(float(rms_ob), float(rms_co))
    if rmax > REF_MAX_RMS_MS:
        return 'bad'
    if nmin >= REF_MIN_LINES and not (floor_hit_ob or floor_hit_co):
        return 'good'
    return 'degraded'


def wavsol_quality_record(nlines_ob, nlines_co, rms_ob, rms_co, info_ob=None, info_co=None):
    """The 'quality' dict stored in a version-2 wavsolpars.pkl."""
    info_ob = info_ob or {}
    info_co = info_co or {}
    q = {'nlines_ob': int(nlines_ob), 'nlines_co': int(nlines_co),
         'rms_ob': float(rms_ob), 'rms_co': float(rms_co),
         'floor_hit_ob': bool(info_ob.get('floor_hit', False)),
         'floor_hit_co': bool(info_co.get('floor_hit', False)),
         'n_initial_ob': int(info_ob.get('n_initial', nlines_ob)),
         'n_initial_co': int(info_co.get('n_initial', nlines_co))}
    q['grade'] = grade_wavsol(q['nlines_ob'], q['nlines_co'], q['rms_ob'], q['rms_co'],
                              q['floor_hit_ob'], q['floor_hit_co'])
    return q


def _kept_residuals_ms(pdict, suf):
    """
    Residuals (m/s) of the lines a stored global fit kept, against its solution.

    G_res is in wavelength units. A pre-1.2 fit that stopped culling on crossing
    minlines returned residuals of the previous iteration (more entries than
    G_wav), so in that case they are re-evaluated from p1 on the kept lines.
    """
    wav = np.asarray(pdict['G_wav' + suf], dtype=float)
    res = np.asarray(pdict['G_res' + suf], dtype=float)
    if len(res) == len(wav):
        return _SPEED_OF_LIGHT * res / wav
    pix  = np.asarray(pdict['G_pix' + suf], dtype=float)
    ords = np.asarray(pdict['G_ord' + suf], dtype=float)
    o0   = int(pdict.get('o0', _FEROS_O0))
    oo0  = int(pdict.get('order0', _FEROS_OO0))
    npix = int(pdict.get('npix', _FEROS_NPIX))
    ntot = pdict.get('n_useful')
    if ntot is None:
        ntot = int(np.max(np.asarray(pdict['All_Orders' + suf]))) - o0 + 1
    chebs = GLOBALutils.Calculate_chebs(pix, ords + oo0, Inverse=True, order0=oo0, ntotal=int(ntot),
                                        npix=npix, nx=_FEROS_NX, nm=_FEROS_NM)
    model = (1.0 / (ords + oo0)) * GLOBALutils.Joint_Polynomial_Cheby(pdict['p1' + suf], chebs,
                                                                      nx=_FEROS_NX, nm=_FEROS_NM)
    return _SPEED_OF_LIGHT * (model - wav) / wav


def _legacy_fibre_quality(pdict, suf):
    """(nlines, rms_ms, floor_hit, n_initial) of one fibre of a pre-1.2 pickle."""
    n = len(pdict['II' + suf])
    r = _kept_residuals_ms(pdict, suf)
    rms = float(np.sqrt(np.var(r))) if len(r) else float('nan')
    # Pre-1.2 culling had minlines as its floor: it stopped (or never started)
    # below it, leaving outliers in. Outliers still present among the kept lines,
    # or residuals that do not match them, mean culling was cut short.
    floor_hit = (len(np.asarray(pdict['G_res' + suf])) != len(np.asarray(pdict['G_wav' + suf]))) \
        or bool(len(r) and np.any(np.absolute(r) > 4.0 * rms))
    n_initial = len(pdict.get('All_Wavelengths' + suf, pdict['II' + suf]))
    return n, rms, floor_hit, n_initial


def wavsol_quality(pdict):
    """
    Quality record of a wavsolpars dict of any version.

    Version-2 pickles carry it; for older ones it is derived from the stored
    global fits (the stored 'rms_ms' of those is not the global RMS and is
    ignored). Never raises: an unreadable record grades 'bad'.
    """
    q = pdict.get('quality') if isinstance(pdict, dict) else None
    if isinstance(q, dict) and (pdict.get('wavsol_version', 1) or 1) >= WAVSOL_VERSION:
        q = dict(q)
        q['grade'] = grade_wavsol(q.get('nlines_ob'), q.get('nlines_co'), q.get('rms_ob'),
                                  q.get('rms_co'), q.get('floor_hit_ob', False), q.get('floor_hit_co', False))
        return q
    try:
        n_ob, r_ob, fh_ob, ni_ob = _legacy_fibre_quality(pdict, '')
        n_co, r_co, fh_co, ni_co = _legacy_fibre_quality(pdict, '_co')
    except Exception:
        return {'nlines_ob': None, 'nlines_co': None, 'rms_ob': None, 'rms_co': None,
                'floor_hit_ob': None, 'floor_hit_co': None, 'n_initial_ob': None,
                'n_initial_co': None, 'grade': 'bad'}
    q = wavsol_quality_record(n_ob, n_co, r_ob, r_co,
                              {'floor_hit': fh_ob, 'n_initial': ni_ob},
                              {'floor_hit': fh_co, 'n_initial': ni_co})
    return q


def load_wavsol_quality(pkl_path):
    """wavsol_quality() of a pickle on disk; never raises."""
    try:
        with open(pkl_path, 'rb') as f:
            pdict = pickle.load(f, encoding='latin1')
    except Exception:
        pdict = None
    if not isinstance(pdict, dict):
        return wavsol_quality(None)
    return wavsol_quality(pdict)


def reference_tier(grades):
    """The best grade present among the candidate ThArs ('bad' if none is better)."""
    for tier in ('good', 'degraded'):
        if tier in grades:
            return tier
    return 'bad'


def select_reference(grades, difs=None, rms=None):
    """
    Pick the nightly reference ThAr.

    Only the best tier present is eligible: 'good' if any, else 'degraded'.
    Within it the pre-1.2 criterion is kept (smallest |mean object-minus-
    comparison shift| in ``difs``, first one on ties; the first candidate when no
    metric is available). If every ThAr is 'bad', the one with the smallest
    ``rms`` is used. Returns (index, grade).
    """
    grades = list(grades)
    if not grades:
        raise ValueError('no ThAr candidates to select a reference from')
    tier = reference_tier(grades)
    if tier != 'bad':
        idx = [i for i, g in enumerate(grades) if g == tier]
        if difs is not None:
            with_metric = [i for i in idx if _finite(difs[i])]
            if with_metric:
                return min(with_metric, key=lambda i: float(difs[i])), tier
        return idx[0], tier
    if rms is not None:
        with_rms = [i for i in range(len(grades)) if _finite(rms[i])]
        if with_rms:
            return min(with_rms, key=lambda i: float(rms[i])), 'bad'
    return 0, 'bad'


def _ceres3_version():
    try:
        from importlib.metadata import version
        return version('ceres3')
    except Exception:
        return 'unknown'


def _ref_summary(ref_quality):
    """(grade, min nlines, max rms) of a reference quality record."""
    q = ref_quality or {}
    grade = q.get('grade') or 'bad'
    nl = [q.get('nlines_ob'), q.get('nlines_co')]
    rm = [q.get('rms_ob'), q.get('rms_co')]
    nmin = min(int(v) for v in nl) if all(_finite(v) for v in nl) else None
    rmax = max(float(v) for v in rm) if all(_finite(v) for v in rm) else None
    return grade, nmin, rmax


def wavsol_flag_reason(drift_ok, ref_quality, drift_error_ms=None, maxlen=40):
    """Short, card-sized reason for the WAVSOL flag ('ok' when nothing is wrong)."""
    grade, nmin, rmax = _ref_summary(ref_quality)
    parts = []
    if grade == 'degraded':
        if nmin is not None and nmin < REF_MIN_LINES:
            parts.append(f'ref degraded {nmin} lines')
        else:
            parts.append('ref degraded cull floor hit')
    elif grade != 'good':
        parts.append(f'ref bad rms {rmax:.0f} m/s' if rmax is not None else 'ref bad no solution')
    if not drift_ok:
        if _finite(drift_error_ms):
            parts.append(f'drift {float(drift_error_ms):.1f} m/s > {DRIFT_MAX_ERR_MS:g}')
        else:
            parts.append('no drift anchor')
    reason = '; '.join(parts) if parts else 'ok'
    return reason[:maxlen]


def wavsol_quality_cards(drift_ok, ref_quality, drift_error_ms=None):
    """
    Header cards recording the wavelength-solution quality of a science frame.

    Returns [(keyword, value, comment), ...] for GLOBALutils.update_header.
    GOOD QUALITY WAVSOL is the AND of the drift measurement being good to
    DRIFT_MAX_ERR_MS and the nightly reference ThAr being graded 'good'.
    """
    grade, nmin, rmax = _ref_summary(ref_quality)
    drift_ok = bool(drift_ok)
    ref_ok = grade == 'good'
    return [
        ('HIERARCH GOOD QUALITY WAVSOL', bool(drift_ok and ref_ok), ''),
        ('HIERARCH GOOD QUALITY DRIFT', drift_ok, ''),
        ('HIERARCH GOOD QUALITY REFSOL', bool(ref_ok), ''),
        ('HIERARCH WAVSOL REF GRADE', str(grade), ''),
        ('HIERARCH WAVSOL REF NLINES', int(nmin) if nmin is not None else -1, ''),
        ('HIERARCH WAVSOL REF RMS', float(np.around(rmax, 1)) if rmax is not None else -999.0, '[m/s]'),
        ('HIERARCH WAVSOL FLAG REASON', wavsol_flag_reason(drift_ok, ref_quality, drift_error_ms), ''),
        ('HIERARCH CERES3 VERSION', _ceres3_version(), ''),
    ]


def nearest_anchor_gap_min(mjd, anchor_mjds):
    """Minutes from ``mjd`` to the nearest anchor, or None when there is none."""
    a = np.asarray(anchor_mjds, dtype=float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return None
    return float(np.min(np.abs(a - float(mjd))) * 1440.0)


def interpolate_failed_drift(mjd, anchor_mjds, anchor_shifts,
                             max_gap_min=DRIFT_INTERP_MAX_GAP_MIN):
    """
    Drift for an ObjCal frame whose simultaneous-fibre drift fit failed.

    ``anchor_mjds``/``anchor_shifts`` are the night's measured drifts (the
    arrays that also drive the ObjSky spline; shifts in the pipeline's units,
    1e6 * v / c). Between anchors this is linear interpolation, identical to the
    k=1 spline used for ObjSky frames. Outside the anchored span the nearest
    anchor is held instead of extrapolated: leave-one-out on tau Ceti, linear
    extrapolation raises the p90 error from 25 to 35 m/s.

    Returns ``(p_shift, source, gap_min)``. ``source`` is INTERPOLATED when the
    nearest anchor is within ``max_gap_min`` minutes, else NONE with
    ``p_shift = 0.`` (no correction, the pre-1.3.5 behaviour). ``gap_min`` is
    None when the night has no anchor at all.
    """
    t = np.asarray(anchor_mjds, dtype=float)
    s = np.asarray(anchor_shifts, dtype=float)
    ok = np.isfinite(t) & np.isfinite(s)
    t, s = t[ok], s[ok]
    gap = nearest_anchor_gap_min(mjd, t)
    if gap is None or max_gap_min is None or not (gap <= float(max_gap_min)):
        return 0., DRIFT_SOURCE_NONE, gap
    order = np.argsort(t, kind='stable')
    return float(np.interp(float(mjd), t[order], s[order])), DRIFT_SOURCE_INTERPOLATED, gap


def drift_source_cards(source, gap_min, n_anchors=None):
    """
    Header cards saying where a frame's INSTRUMENTAL DRIFT came from.

    ``n_anchors`` (the night's number of measured drifts) is only known once the
    whole night is reduced, so measured frames, written during the loop, omit it.
    """
    cards = [
        ('HIERARCH DRIFT SOURCE', str(source), 'MEASURED / INTERPOLATED / NONE'),
        ('HIERARCH DRIFT ANCHOR GAP', float(np.around(gap_min, 2)) if gap_min is not None else -1.0,
         '[min] to nearest measured drift'),
    ]
    if n_anchors is not None:
        cards.append(('HIERARCH DRIFT NANCHORS', int(n_anchors), 'measured drifts on the night'))
    return cards


def _jsonable(v):
    """Recursively turn numpy containers/scalars into plain JSON types."""
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, np.ndarray)):
        return [_jsonable(x) for x in v]
    if isinstance(v, np.bool_):
        return bool(v)
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, (float, np.floating)):
        return float(v) if np.isfinite(v) else None
    return v


def _trace_summary(trace_dict, npix=_FEROS_NPIX):
    """(trace_ok, trace-info dict, reason or None) for a loaded trace.pkl dict."""
    info = {}
    try:
        if not isinstance(trace_dict, dict):
            raise TypeError('not a dict')
        c_all = np.asarray(trace_dict['c_all'])
        info['n_rows'] = int(c_all.shape[0])
        info['nord_ob'] = int(trace_dict.get('nord_ob', -1))
        info['nord_co'] = int(trace_dict.get('nord_co', -1))
    except Exception as e:
        return False, info, f'trace.pkl is unreadable ({type(e).__name__}); re-run the calibration'
    version = int(trace_dict.get('trace_version', 1) or 1)
    info['version'] = version
    if version >= 2:
        label = None
        for key in ('label_info', 'trace_info', 'labels'):
            if isinstance(trace_dict.get(key), dict):
                label = trace_dict[key]
                break
        if label is None:
            label = {k: trace_dict[k] for k in ('n_raw', 'offset_px', 'matched', 'synthesized',
                                                'max_residual_px') if k in trace_dict}
        info.update(_jsonable(label))
        info['check'] = 'labelled'
        return True, info, None
    if info['n_rows'] != 72:
        info['check'] = 'row-count'
        return False, info, (f"trace has {info['n_rows']} traces instead of 72 (pre-1.2 order "
                             "labelling lost traces, so orders are misregistered); re-run the "
                             "calibration with ceres3>=1.2")
    legacy_ok = globals().get('legacy_trace_ok')
    if callable(legacy_ok):
        info['check'] = 'legacy_trace_ok'
        try:
            ok = bool(legacy_ok(c_all, npix))
        except Exception:
            ok = False
        if not ok:
            return False, info, ('pre-1.2 trace is not the identity order labelling (orders are '
                                 'misregistered); re-run the calibration with ceres3>=1.2')
        return True, info, None
    # Without the template matcher only the row count can be checked.
    info['check'] = 'row-count'
    return True, info, None


def _thar_name(pkl_path):
    return os.path.basename(pkl_path)[:-len('wavsolpars.pkl')].rstrip('.')


def _load_pickle(path):
    with open(path, 'rb') as f:
        return pickle.load(f, encoding='latin1')


def describe_quality(q):
    """'<min lines> lines, rms <max rms> m/s (grade <grade>)' for logs and warnings."""
    grade, nmin, rmax = _ref_summary(q)
    r = f'{rmax:.0f}' if rmax is not None else 'n/a'
    n = nmin if nmin is not None else 'n/a'
    return f'{n} lines, rms {r} m/s (grade {grade})'


def _assess_products(calib_dir, thar_pkls=None, reference_pkl=None, trace_dict=None):
    """
    Assessment dict of a reduced calibration directory, from its products.

    thar_pkls     : the ThAr wavsolpars pickles to grade (default: all in the dir)
    reference_pkl : the reference the pipeline used; when None it is re-derived
                    with select_reference() from the grades and shifts.pkl
    trace_dict    : an already-loaded trace.pkl dict (default: read from the dir)
    """
    calib_dir = os.path.abspath(calib_dir)
    night = os.path.basename(calib_dir.rstrip('/'))
    if night.endswith('_red'):
        night = night[:-4]
    reasons = []
    out = {'version': CALIB_QUALITY_VERSION, 'source': 'legacy', 'calib_dir': calib_dir,
           'healthy': False, 'trace_ok': False, 'reference_ok': False, 'reference_grade': None,
           'reference_pkl': None, 'reasons': reasons,
           'thar': {'n_total': 0, 'n_good': 0, 'n_degraded': 0, 'n_bad': 0, 'frames': []},
           'trace': {}}
    if not os.path.isdir(calib_dir):
        reasons.append(f'calibration directory {calib_dir} does not exist; reduce the calibration night first')
        return out

    # -- trace ------------------------------------------------------------
    if trace_dict is None:
        tpath = os.path.join(calib_dir, 'trace.pkl')
        if not os.path.isfile(tpath):
            reasons.append(f'no trace.pkl in {night}; re-run the calibration')
        else:
            try:
                trace_dict = _load_pickle(tpath)
            except Exception as e:
                reasons.append(f'trace.pkl in {night} is unreadable ({type(e).__name__}); re-run the calibration')
    if trace_dict is not None:
        trace_ok, tinfo, treason = _trace_summary(trace_dict)
        out['trace_ok'] = bool(trace_ok)
        out['trace'] = tinfo
        if treason:
            reasons.append(treason)

    # -- ThAr solutions ---------------------------------------------------
    if thar_pkls is None:
        thar_pkls = sorted(glob.glob(os.path.join(calib_dir, '*wavsolpars.pkl')))
    thar_pkls = [os.path.abspath(p) for p in thar_pkls]
    quals, versions = [], []
    for p in thar_pkls:
        try:
            pdict = _load_pickle(p)
        except Exception:
            pdict = None
        pdict = pdict if isinstance(pdict, dict) else None
        versions.append(int(pdict.get('wavsol_version', 1) or 1) if pdict is not None else 0)
        quals.append(wavsol_quality(pdict))
    grades = [q['grade'] for q in quals]
    out['thar'] = {'n_total': len(quals), 'n_good': grades.count('good'),
                   'n_degraded': grades.count('degraded'), 'n_bad': grades.count('bad'),
                   'frames': [dict(name=_thar_name(p), **_jsonable(q)) for p, q in zip(thar_pkls, quals)]}
    if not quals and reference_pkl is None:
        reasons.append(f'no ThAr wavelength solutions (wavsolpars.pkl) in {night}; re-run the calibration')
        return _finish(out)

    # -- reference ----------------------------------------------------------
    shifts = None
    spath = os.path.join(calib_dir, 'shifts.pkl')
    if os.path.isfile(spath):
        try:
            shifts = _load_pickle(spath)
        except Exception:
            shifts = None
    names = [p[:-len('wavsolpars.pkl')] for p in thar_pkls]    # raw-file stem incl. trailing '.'
    stems = [os.path.basename(n) for n in names]

    def _vals_by_stem(dct):
        if not isinstance(dct, dict) or 'names' not in dct or 'vals' not in dct:
            return None
        m = {}
        for nm, v in zip(dct['names'], dct['vals']):
            m[os.path.basename(str(nm))[:-len('fits')]] = v
        vals = [m.get(s) for s in stems]
        return vals if any(_finite(v) for v in vals) else None

    rms = [max(q['rms_ob'], q['rms_co']) if _finite(q.get('rms_ob')) and _finite(q.get('rms_co'))
           else None for q in quals]
    legacy_shifts = shifts is not None and int(shifts.get('version', 1) or 1) < SHIFTS_VERSION
    legacy_pickles = any(v < WAVSOL_VERSION for v in versions)

    if reference_pkl is None and quals:
        ref_i = None
        if shifts is not None and not legacy_shifts and shifts.get('ref_name'):
            ref_stem = os.path.basename(str(shifts['ref_name']))[:-len('fits')]
            if ref_stem in stems:
                ref_i = stems.index(ref_stem)
        if ref_i is None:
            ref_i, _ = select_reference(grades, _vals_by_stem(shifts), rms)
        reference_pkl = thar_pkls[ref_i]
        ref_q = quals[ref_i]
    elif reference_pkl is not None:
        reference_pkl = os.path.abspath(reference_pkl)
        ref_q = load_wavsol_quality(reference_pkl)
    out['reference_pkl'] = reference_pkl
    out['reference_grade'] = ref_q['grade']
    out['reference'] = _jsonable(ref_q)
    out['reference_ok'] = ref_q['grade'] == 'good'
    if not out['reference_ok']:
        if os.path.dirname(reference_pkl) != calib_dir:     # an external -ref_thar
            reasons.append(f"reference ThAr {_thar_name(reference_pkl)} (-ref_thar) is not healthy: "
                           f"{describe_quality(ref_q)}; use a healthy night's reference")
        else:
            reasons.append(f"no healthy reference ThAr on {night}: best has {describe_quality(ref_q)}; "
                           "reduce its science against a healthy night's reference (-ref_thar)")

    # What a pre-1.2 ceres3 reduced this night's science against: the argmin of
    # the shifts.pkl metric over ALL ThArs, or the earliest one without it.
    if quals and (legacy_shifts or (shifts is None and legacy_pickles)):
        vals = _vals_by_stem(shifts) if shifts is not None else None
        if vals is not None:
            li = min((i for i in range(len(vals)) if _finite(vals[i])), key=lambda i: float(vals[i]))
        else:
            li = 0
        out['legacy_reference_pkl'] = thar_pkls[li]
        out['legacy_reference_grade'] = quals[li]['grade']
        if quals[li]['grade'] != 'good':
            reasons.append(f"pre-1.2 ceres3 reduced {night} against {stems[li].rstrip('.')}: "
                           f"{describe_quality(quals[li])}; re-reduce that science with ceres3>=1.2")
    return _finish(out)


def _finish(out):
    out['healthy'] = bool(out['trace_ok'] and out['reference_ok'])
    return out


def calib_quality_report(calib_dir, thar_pkls=None, reference_pkl=None, trace_dict=None, warnings=None):
    """The calib_quality.json payload an -is_calib run writes (source='pipeline')."""
    out = _assess_products(calib_dir, thar_pkls=thar_pkls, reference_pkl=reference_pkl,
                           trace_dict=trace_dict)
    out['source'] = 'pipeline'
    out['ceres3_version'] = _ceres3_version()
    out['created_utc'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    out['warnings'] = list(warnings or [])
    return _jsonable(out)


def write_calib_quality(dirout, report):
    """Write calib_quality.json atomically into dirout; returns its path."""
    path = os.path.join(dirout, CALIB_QUALITY_FILE)
    tmp = path + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(_jsonable(report), f, indent=1, sort_keys=True)
    os.replace(tmp, path)
    return path


def assess_calibration(calib_dir):
    """
    Assess a reduced FEROS calibration directory.

    Returns a dict with: version (int), source ('pipeline' when read from the
    calib_quality.json an -is_calib run of ceres3>=1.2 wrote, else 'legacy':
    derived from trace.pkl and the wavsolpars pickles), healthy, trace_ok,
    reference_ok, reference_grade ('good'|'degraded'|'bad'|None), reference_pkl
    (absolute path or None), reasons (actionable strings), thar {n_total, n_good,
    n_degraded, n_bad, frames}, trace {...}. Pre-1.2 directories additionally
    report legacy_reference_pkl / legacy_reference_grade: the reference the old
    selection picked. Never raises: a missing or corrupt directory comes back
    with healthy=False and a reason.
    """
    try:
        calib_dir = os.path.abspath(str(calib_dir))
        qpath = os.path.join(calib_dir, CALIB_QUALITY_FILE)
        json_problem = None
        if os.path.isfile(qpath):
            try:
                with open(qpath) as f:
                    rep = json.load(f)
                if not isinstance(rep, dict) or 'healthy' not in rep:
                    raise ValueError('not an assessment')
            except Exception as e:
                json_problem = f'{CALIB_QUALITY_FILE} is unreadable ({type(e).__name__}); assessed from the pickles'
            else:
                rep['source'] = 'pipeline'
                rep.setdefault('version', CALIB_QUALITY_VERSION)
                rep.setdefault('reasons', [])
                rep.setdefault('thar', {'n_total': 0, 'n_good': 0, 'n_degraded': 0, 'n_bad': 0})
                rep.setdefault('trace', {})
                for k in ('healthy', 'trace_ok', 'reference_ok'):
                    rep[k] = bool(rep.get(k, False))
                rep.setdefault('reference_grade', None)
                # The pipeline records container paths; follow the directory if it moved.
                ref = rep.get('reference_pkl')
                if ref and not os.path.isfile(ref):
                    local = os.path.join(calib_dir, os.path.basename(ref))
                    if os.path.isfile(local):
                        rep['reference_pkl'] = local
                rep['calib_dir'] = calib_dir
                return rep
        out = _assess_products(calib_dir)
        if json_problem:
            out['reasons'].append(json_problem)
        elif int((out.get('trace') or {}).get('version', 1) or 1) >= 2:
            # Traced by ceres3 >= 1.2, which writes calib_quality.json as the last
            # step of every -is_calib run: without it that run did not finish, and
            # its ThAr solutions / reference choice may be missing or partial.
            out['healthy'] = False
            out['reasons'].append(f'the calibration run did not finish (no {CALIB_QUALITY_FILE}); '
                                  're-run the calibration')
        return out
    except Exception as e:  # never raise to the caller
        return {'version': CALIB_QUALITY_VERSION, 'source': 'legacy', 'calib_dir': str(calib_dir),
                'healthy': False, 'trace_ok': False, 'reference_ok': False, 'reference_grade': None,
                'reference_pkl': None,
                'reasons': [f'calibration could not be assessed ({type(e).__name__}: {e}); re-run it'],
                'thar': {'n_total': 0, 'n_good': 0, 'n_degraded': 0, 'n_bad': 0, 'frames': []},
                'trace': {}}


# ---------------------------------------------------------------------------
# Scattered light of a science frame.
#
# GLOBALutils.get_scat samples the background in each column between every pair of
# neighbouring traces, at pixels at least ``span`` px from both trace centres. FEROS
# traces sit 17.3-18.7 px apart within an order (ob-co) and 12.6-19.7 px apart
# between orders (co-ob), so the span of 10 px ferospipe used left no pixel in
# any gap of the reddest orders: under the used orders 0-2 the model was a straight
# line from below trace 0 to the first sampled gap, hundreds of px away. It missed
# the scattered light there by up to 25 counts/px (the halo of the saturated lamp
# lines of the comparison fibres next to Halpha) and left an additive excess in the
# extracted flux, +80 % at the blue end of order 0 on TOI-4939 (V~10.5, 1200 s),
# that bright stars do not show. 7 px is one beyond the extraction aperture
# (ext_aperture = 6): the stellar profile is down to <0.2 % of its peak there, and
# every gap keeps 3-7 sampled px.
#
# The comparison fibre's lamp lines put light outside their own trace: a wing of
# ~1e-2 of the line at 6 px, ~1e-4 per px out to 20 px, spread over ~+-10 columns
# along dispersion. With the sampled px now as close as 7 px to a comparison trace,
# that light biased the background knots of every column with a bright line, and
# the object aperture 12.6-19.7 px from the comparison trace below it gets its own
# share. comparison_light models it per frame (below) and is subtracted before the
# background is fitted; the background itself is then smooth along dispersion, and
# its knots are median-filtered over 51 columns instead of 15, which suppresses
# their noise. On TOI-4939 the two orders that share Halpha then agree to <=1 % in
# each half of their overlap (they were 2-6 % apart with the span-7 background
# alone); bright stars change by <0.15 % per order.
# ---------------------------------------------------------------------------
SCATTERED_LIGHT_SPAN = 7
SCATTERED_LIGHT_FILTER = (5, 51)
COMPARISON_LIGHT_VERSION = 2
COMPARISON_APERTURE = 6      # ferospipe_fp ext_aperture
SCATTERED_LIGHT_MODEL = (f'comparison_light v{COMPARISON_LIGHT_VERSION} + get_scat median '
                         f'span={SCATTERED_LIGHT_SPAN} filter={SCATTERED_LIGHT_FILTER[0]}x{SCATTERED_LIGHT_FILTER[1]}')


def _rectify(data, yc, ks):
    """data sampled at rows yc(x) + k for each k in ks (linear in y): (len(ks), ncols)."""
    nrow, ncol = data.shape
    x = np.arange(ncol)
    yy = yc[None, :] + ks[:, None]
    i0 = np.clip(np.floor(yy).astype(int), 0, nrow - 2)
    f = np.clip(yy - i0, 0, 1)
    return data[i0, x] * (1 - f) + data[i0 + 1, x] * f


def comparison_light(data, centers, K=20, kfit=4, kout=4, dxw=12, filt=101, sat=60000.,
                     min_lines=50, line_min=200.):
    """Light of the comparison-fibre lamp lines outside their own trace.

    data: (transposed) frame, rows cross-dispersion; centers: (ntrace, ncols) trace
    centres in its pixels, object and comparison interleaved (comparison = odd rows).

    Each comparison trace's line excess E(x) (7-px core sum minus its 51-column
    running median, clipped at 0) is the source. A kernel h_k(lag) for every
    offset k (kfit <= |k| <= K px from the trace centre) and lag (|lag| <= dxw
    columns) is fitted by least squares over all comparison traces of the frame:
    the light at offset k minus its own running median along dispersion is
    sum_lag h_k(lag) E(x - lag). Columns near saturated lines are left out of the
    fit; their unknown core flux is inferred column by column from the light at
    |k| = 4-5. The model is returned at |k| >= kout, zero closer to the trace
    (scattered_light also leaves the comparison extraction aperture alone);
    a frame with fewer than min_lines
    line columns (no lamp in the comparison fibre) gets a zero model.
    """
    from scipy import ndimage
    from numpy.lib.stride_tricks import sliding_window_view
    data = np.asarray(data, dtype=float)
    nrow, ncol = data.shape
    ks = np.arange(-K, K + 1)
    core = np.abs(ks) <= 3
    lags = np.arange(-dxw, dxw + 1)
    R, E, Sat, Raw = {}, {}, {}, {}
    for j in range(1, centers.shape[0], 2):
        yc = centers[j]
        if not np.any((yc > -K) & (yc < nrow + K)):
            continue
        r = _rectify(data, yc, ks.astype(float))
        s = r[core].sum(0)
        e = s - ndimage.median_filter(s, 51, mode='nearest')
        R[j], E[j] = r, np.clip(e, 0, None)
        Raw[j] = r[core].max(0) > sat
        Sat[j] = ndimage.binary_dilation(Raw[j], iterations=20)
    H = np.zeros((len(ks), len(lags)))
    M = np.zeros_like(data)
    if sum(int(((E[j] > line_min) & ~Sat[j]).sum()) for j in E) < min_lines:
        return M

    def design(e):        # X[x, i] = e[x - lags[i]] (zero outside)
        p = np.concatenate([np.zeros(dxw), e, np.zeros(dxw)])
        return sliding_window_view(p, len(lags))[:, ::-1]

    good = {}
    for j in E:
        g = ~Sat[j]
        g[:dxw] = False
        g[-dxw:] = False
        good[j] = g
    X = np.concatenate([design(E[j])[good[j]] for j in E])
    for ik, k in enumerate(ks):
        if abs(k) < kfit:
            continue
        b = np.concatenate([(R[j][ik] - ndimage.median_filter(R[j][ik], filt, mode='nearest'))[good[j]]
                            for j in E])
        m = np.ones(len(b), bool)
        for _ in range(3):
            h = np.linalg.lstsq(X[m], b[m], rcond=None)[0]
            res = b - X @ h
            m = np.abs(res) < 5 * (1.4826 * np.median(np.abs(res[m])) + 1e-9)
        H[ik] = h

    wing = [ik for ik, k in enumerate(ks) if abs(k) in (4, 5)]
    hw = H[wing].sum(1)
    x = np.arange(ncol)
    for j in E:
        e = E[j].copy()
        if Raw[j].any() and np.all(hw > 0):
            t = np.stack([R[j][ik] - ndimage.median_filter(R[j][ik], filt, mode='nearest') for ik in wing])
            est = np.median(t / hw[:, None], 0)
            reg = ndimage.binary_dilation(Raw[j], iterations=3)
            e[reg] = np.maximum(e[reg], est[reg])
        W = np.stack([np.convolve(e, H[ik], mode='same') for ik in range(len(ks))])
        W[np.abs(ks) < kout] = 0.0
        y0 = np.floor(centers[j]).astype(int)
        for dr in range(-K, K + 2):
            rows = y0 + dr
            kk = rows - centers[j]
            ok = (rows >= 0) & (rows < nrow) & (kk >= -K) & (kk <= K)
            i0 = np.clip(np.floor(kk).astype(int) + K, 0, 2 * K - 1)
            f = kk - np.floor(kk)
            M[rows[ok], x[ok]] += (W[i0, x] * (1 - f) + W[np.clip(i0 + 1, 0, 2 * K), x] * f)[ok]
    return M


def scattered_light(data, c_all, span=SCATTERED_LIGHT_SPAN, x0=0, y0=0, comparison=True):
    """Scattered-light model of a (transposed) FEROS frame from its traces c_all.

    The comparison-fibre line light (comparison_light) plus the inter-order
    background fitted after removing it; subtract the sum from the frame.
    data may be a cutout whose first column is detector column x0 and first row
    detector row y0 (the trace polynomials are in detector coordinates)."""
    data = np.asarray(data, dtype=float)
    x = x0 + np.arange(data.shape[1])
    centers = np.array([np.polyval(c, x) for c in np.atleast_2d(c_all)]) - y0
    lamp = comparison_light(data, centers) if comparison else np.zeros_like(data)
    bac = GLOBALutils.get_scat(data - lamp, centers, span=span, filt=SCATTERED_LIGHT_FILTER)
    # The comparison spectrum keeps its own line wings: the drift is measured
    # against ThAr references extracted without this model, and taking the
    # wings out of the comparison aperture alone moved it by ~18 m/s (beta Vir).
    rows = np.arange(data.shape[0])[:, None]
    for yc in centers[1::2]:
        lamp[np.abs(rows - yc[None, :]) <= COMPARISON_APERTURE + 0.5] = 0.0
    return lamp + bac


# ---------------------------------------------------------------------------
# Provenance of the products a science run caches in its output directory.
#
# ferospipe_fp reuses the science extractions (*.spec.*.fits.S), scattered-light
# models (BAC_*.fits), FP line positions and stellar parameters it finds in dirout.
# They are only valid for the calibration they were made with: re-reducing a night
# against another calibration (a fallback night, or a night re-traced by ceres3
# >= 1.2) would otherwise silently keep extractions made with the old traces.
# ---------------------------------------------------------------------------
EXTRACTION_PROVENANCE_FILE = 'extraction_provenance.json'
EXTRACTION_PROVENANCE_VERSION = 1
# made from the frame with the calibration's traces, flat and bias
_EXTRACTION_PRODUCTS = ('*.spec.ob.fits.S', '*.spec.co.fits.S', '*.spec.simple.ob.fits.S',
                        '*.spec.simple.co.fits.S', 'BAC_*.fits', '*fplines.pkl')
# additionally depend on the reference wavelength solution
_WAVELENGTH_PRODUCTS = ('*_stellar_pars.txt',)
_EXTRACTION_KEYS = ('calib_dir', 'trace_sha1', 'flat_sha1', 'masterbias_sha1', 'scattered_light')


def _sha1_of(path):
    import hashlib
    if not path or not os.path.isfile(path):
        return None
    h = hashlib.sha1()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def extraction_provenance(calib_dir, reference_pkl=None):
    """Identity of the calibration a science run extracts and calibrates with."""
    calib_dir = os.path.realpath(str(calib_dir))
    ref = os.path.realpath(reference_pkl) if reference_pkl else None
    return {'version': EXTRACTION_PROVENANCE_VERSION, 'calib_dir': calib_dir,
            'trace_sha1': _sha1_of(os.path.join(calib_dir, 'trace.pkl')),
            'flat_sha1': _sha1_of(os.path.join(calib_dir, 'Flat.fits')),
            'masterbias_sha1': _sha1_of(os.path.join(calib_dir, 'MasterBias.fits')),
            'scattered_light': SCATTERED_LIGHT_MODEL,
            'reference_pkl': ref, 'reference_sha1': _sha1_of(ref),
            'ceres3_version': _ceres3_version()}


def stale_science_products(dirout, provenance):
    """
    Cached science products in dirout that were not made with ``provenance``.

    With no recorded provenance (a directory written before ceres3 1.2) every
    cached product is presumed stale. A different trace, flat, bias, calibration
    directory or scattered-light model invalidates everything; a different reference
    solution only the
    products that depend on the wavelength scale.
    """
    def found(patterns):
        out = []
        for p in patterns:
            out += glob.glob(os.path.join(dirout, p))
        return sorted(set(out))
    old = None
    try:
        with open(os.path.join(dirout, EXTRACTION_PROVENANCE_FILE)) as f:
            old = json.load(f)
    except Exception:
        old = None
    if not isinstance(old, dict) or any(old.get(k) != provenance.get(k) for k in _EXTRACTION_KEYS):
        return found(_EXTRACTION_PRODUCTS + _WAVELENGTH_PRODUCTS)
    if any(old.get(k) != provenance.get(k) for k in ('reference_pkl', 'reference_sha1')):
        return found(_WAVELENGTH_PRODUCTS)
    return []


def write_extraction_provenance(dirout, provenance):
    path = os.path.join(dirout, EXTRACTION_PROVENANCE_FILE)
    tmp = path + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(_jsonable(provenance), f, indent=1, sort_keys=True)
    os.replace(tmp, path)
    return path


def extraction_order_mismatch(paths, nord_expected):
    """
    Message describing a cached extraction whose order count is not
    ``nord_expected``, or None when they all agree (or cannot be read).

    An extraction carries one row per traced order, so a file written with a
    different trace holds different physical orders under the same indices.
    Reading it back is what shifted every order's line list on the nights that
    had been traced by a pre-1.2 ceres3.
    """
    for path in paths:
        if not path or not os.path.isfile(path):
            continue
        try:
            with pyfits.open(path, memmap=True) as h:
                shape = h[0].data.shape
        except Exception:
            continue
        if shape and int(shape[0]) != int(nord_expected):
            return (f'{os.path.basename(path)} holds {int(shape[0])} orders but the trace has '
                    f'{int(nord_expected)}: it was extracted with another trace')
    return None
