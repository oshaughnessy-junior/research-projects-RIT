#! /usr/bin/env python
#
# GOAL
#   - read in parameter XML
#   - assess parameter covariance (in some named parameters)
#   - generate random numbers, based on that covariance, to add to those parameters, 'puffing up' the distribution
#
# USAGE
#   - tries to follow util_CIP_GC
#
# EXAMPLES
#    util_ManualOverlapGrid.py  --skip-overlap --parameter mc --parameter-range [1,2] --parameter eta --parameter-range [0.1,0.2] --parameter s1z --parameter-range [-1,1] --parameter s2z --parameter-range [-1,1] 
#    python util_ParameterPuffball.py  --parameter mc --parameter eta --no-correlation "['mc','eta']" --parameter s1z --parameter s2z --inj-file ./overlap-grid.xml.gz  --no-correlation "['mc','s1z']"
#   python util_ParameterPuffball.py  --parameter mc --parameter eta --parameter s1z --parameter s2z --inj-file ./overlap-grid.xml.gz   --force-away 0.4

# PROBLEMS
#    - if points are too dense (i.e, if the output size gets too large) then we will reject everything, even for uniform placement.  
#    - current implementation produces pairwise distance matrix, so can be memory-hungry for many points


import argparse
import sys
import numpy as np
import numpy.lib.recfunctions
import scipy
import RIFT.lalsimutils as lalsimutils
import lalsimulation as lalsim
import lal
import functools
import itertools
import json


from igwn_ligolw import lsctables, utils, ligolw
lsctables.use_in(ligolw.LIGOLWContentHandler)


parser = argparse.ArgumentParser()
parser.add_argument("--inj-file", help="Name of XML file")
parser.add_argument("--inj-file-out", default="output-puffball", help="Name of XML file")
parser.add_argument("--puff-factor", default=1,type=float)
parser.add_argument("--force-away-quantile", default=None, type=float,
                    help="Set the --force-away "
                         "threshold to this QUANTILE of the measured puffed-point-to-grid "
                         "nearest-neighbour distances, i.e. specify the TARGET REJECTION FRACTION "
                         "directly (0.3-0.5 recommended) instead of a distance.  A bare distance "
                         "cannot transfer: rejection goes as 1-exp(-(r/delta)^d), so the usable "
                         "window is a factor ~2 wide in r and delta ~ sqrt(2e)[Gamma(d/2+1)/N]^(1/d) "
                         "moves from 0.23 at d=4 to 1.01 at d=8.  It also depends on the puff shape "
                         "(measured puffed-to-grid median: 2.385 isotropic puff-factor 2 vs 0.956 anisotropic), so "
                         "one number means 5%% rejection for one shape and 54%% for another.  Taking a "
                         "quantile of the ACTUAL distribution absorbs dimensionality, grid size, puff "
                         "shape AND hard domain edges -- near a reflecting or downselected boundary "
                         "part of the neighbour-ball lies outside the domain, so those points sit "
                         "farther from their neighbours and are preferentially kept, which is the "
                         "desired behaviour for edge coverage.  Overrides --force-away when set.")
parser.add_argument("--force-away-unpuffed", action='store_true',
                    help="Measure --force-away "
                         "in the UNPUFFED grid covariance instead of the puffed one, so the threshold "
                         "means 'grid-sigma from the nearest existing point' and keeps that meaning "
                         "across puff shapes.  The previous behaviour scaled the metric with the puff "
                         "factor, which makes 0.05 a no-op (measured: zero rejections).")
parser.add_argument("--puff-factor-parameter", action='append', type=str,
                    help="Per-coordinate puff "
                         "scale as NAME:VALUE, repeatable, e.g. --puff-factor-parameter chi1_perp_u:4 "
                         "--puff-factor-parameter mc:0.25 .  Multiplies the global --puff-factor for "
                         "that coordinate only, via cov -> D cov D.  Lets the puff be narrow in the "
                         "tightly-constrained directions and wide in the transverse ones.")
parser.add_argument("--fail-if-empty", action='store_true', help="Fail if the output file is empty. Useflu diagnostic to stop runs with undesired behavior which otherwise quietly have no puff input")
parser.add_argument("--force-away", default=0,type=float,help="If >0, uses the icov to compute a metric, and discards points which are close to existing points")
parser.add_argument("--approx-output",default="SEOBNRv2", help="approximant to use when writing output XML files.")
parser.add_argument("--fref",default=None,type=float, help="Reference frequency used for spins in the ILE output.  (Since I usually use SEOBNRv3, the best choice is 20Hz). Default is to use what is in the original overlap-grid.xml.gz file")
parser.add_argument("--fmin",type=float,default=None,help="Min frequency, default is to use what is in original file")
parser.add_argument("--parameter", action='append', help="Parameters used as fitting parameters AND varied at a low level to make a posterior")
parser.add_argument("--no-correlation", type=str,action='append', help="Pairs of parameters, in format [mc,eta]  The corresponding term in the covariance matrix is eliminated")
#parser.add_argument("--parameter-implied", action='append', help="Parameter used in fit, but not independently varied for Monte Carlo")
parser.add_argument("--random-parameter", action='append',help="These parameters are specified at random over the entire range, uncorrelated with the grid used for other parameters.  Use for variables which correlate weakly with others; helps with random exploration")
parser.add_argument("--random-parameter-range", action='append', type=str,help="Add a range (pass as a string evaluating to a python 2-element list): --parameter-range '[0.,1000.]'   MUST specify ALL parameter ranges (min and max) in order if used.  ")
parser.add_argument("--append-with-random-parameter", action='append', help="APPEND extra copies of randomly-chosen output points with this parameter re-drawn uniformly at random (unlike --random-parameter, which REPLACES the value on every point).  Guarantees the proposed grid keeps offering coverage in that coordinate (e.g. the chi1_perp transverse tail) even after the posterior/grid has contracted: the tail-starvation feedback behind narrow low-mass chi1_perp posteriors (transverse-spin study 2026-07).  For chi1_perp/chi2_perp the azimuth is also re-drawn and the magnitude capped so |chi| respects the chi1/chi2 downselect bound.  Repeatable; ranges via --append-with-random-parameter-range (defaults exist for chi1_perp/chi2_perp).  The combined output rows are SHUFFLED so ordered/truncated downstream reads cannot silently drop the appended points.")
parser.add_argument("--append-with-random-parameter-range", action='append', type=str, help="Range for each --append-with-random-parameter, as a string '[lo,hi]', in order.  Optional for chi1_perp/chi2_perp (default [0,chi-cap]); required for anything else.")
parser.add_argument("--append-with-random-fraction", default=0.3, type=float, help="Number of appended randomized points, as a fraction of the (post-downselect) puff output size.  Default 0.3.")
parser.add_argument("--mc-range",default=None,help="Chirp mass range [mc1,mc2]. Important if we have a low-mass object, to avoid wasting time sampling elsewhere.")
parser.add_argument("--eta-range",default=None,help="Eta range. Important if we have a BNS or other item that has a strong constraint.")
parser.add_argument("--mtot-range",default=None,help="Chirp mass range [mc1,mc2]. Important if we have a low-mass object, to avoid wasting time sampling elsewhere.")
parser.add_argument("--downselect-parameter",action='append', help='Name of parameter to be used to eliminate grid points. Note mc-range, eta-range,mtot-range are syntactic sugar for this usage ')
parser.add_argument("--downselect-parameter-range",action='append',type=str)
parser.add_argument("--reflect-parameter",action='append',type=str)
parser.add_argument("--unwrap-parameter",action='append',type=str,help="Periodic parameter (must ALSO be given as a --parameter, and must be in lalsimutils.periodic_params, e.g. meanPerAno) to UNWRAP before the covariance is measured and the puff is drawn; the puffed values are wrapped back into [0,period) before export.  Without this, a posterior that straddles the 0/period seam has a spuriously huge raw variance and a wrong-sign correlation with the other parameters, so the puff is far too wide in this coordinate and points the wrong way along any ridge.  Repeatable.  Not combinable with --eccentric-phase-coordinates for meanPerAno (that mode already centers the angle).  Only meaningful if the samples leave an empty arc on the circle (a warning is printed if not).")
parser.add_argument("--unwrap-center",default='gap',choices=['gap','mean'],help="Where to cut the circle when unwrapping.  'gap' (default): cut in the middle of the largest EMPTY arc of the samples (robust to multi-lobed or off-center samples).  'mean': center on the circular mean (cut opposite to it; fails for lobes spread around the circle).")
parser.add_argument("--enforce-duration-bound",default=None,type=float,help="If present, enforce a duration bound. Used to prevent grid placement for obscenely long signals, when the window size is prescribed")
parser.add_argument("--regularize",action='store_true',help="Add some ad-hoc terms based on priors, to help with nearly-singular matricies")
parser.add_argument('--force-scatter',default=False,action='store_true',help='For hyperbolic analyses forces only scatter grid points.')
parser.add_argument('--force-plunge',default=False,action='store_true',help='For hyperbolic analyses forces only plunge grid points.')
parser.add_argument('--force-zoomwhirl',default=False,action='store_true',help='For hyperbolic analyses forces only zoomwhirl grid points.')
from RIFT.misc import eccentric_phase_models
eccentric_phase_models.add_arguments(parser)
parser.add_argument("--eccentric-phase-coordinates",action='store_true',help="Puff in an effective PN eccentric phase and invert to the original waveform anomaly; no waveform or prior redefinition")
parser.add_argument("--eccentric-phase-reference-frequency",type=float,default=10.,help="Frequency label for the effective coordinate only, in Hz; does not change fref/fmin")
parser.add_argument("--eccentric-phase-target-frequency",type=float,default=20.,help="Target frequency label for the effective coordinate only, in Hz")
parser.add_argument("--internal-scalar-spin-downselect",action='store_true',help="Test spin downselects per point after assignment, and read eccentric-path downselect values per point (for testing)")
parser.add_argument("--random-seed",type=int,default=None,help="Optional reproducible seed for puff draws")
parser.add_argument("--puff-coordinate-system", choices=['mu-random-transverse'], default=None,
                    help="Opt-in fixed mu1,mu2,q,s2z covariance puff with independent RANDOM transverse spins; omit --parameter. Default: legacy puff.")
parser.add_argument("--mu-puff-transverse-max", type=float, default=1.,
                    help="Maximum random transverse radius for each spin in mu mode (default 1); further bounded by sqrt(1-siz^2). Independent of --puff-factor.")
parser.add_argument("--mu-puff-n-proposals", type=int, default=None,
                    help="Attempted proposal budget in mu mode; default: number of input seeds. No retries after rejection.")
parser.add_argument("--integration-parameter-range",action='append',default=None,help="Hyperpipe extra grid columns only (named columns that are not ChooseWaveformParams parameters, e.g. lensing lambda carried by ILE/CIP): NAME:[a,b], the range of an extra column puffed with --parameter NAME.  Puffed values outside [a,b] are dropped (or reflected with --reflect-parameter NAME).  Same syntax as CIP.  Extra columns NOT given with --parameter are passed through unchanged, row by row.")
opts=  parser.parse_args()
if opts.random_seed is not None:
    np.random.seed(opts.random_seed)

force_options = [opts.force_scatter, opts.force_plunge, opts.force_zoomwhirl]  # Add more if needed
if sum(bool(x) for x in force_options) > 1:
    parser.error("CANNOT use multiple --force-X options at the same time!")

if opts.random_parameter is None:
    opts.random_parameter = []

# these parameters are POSITIVE-DEFINITE, so we should perform puff in their natural log to prevent negative values
log_coord_names = ['lambda1', 'lambda2', 'LambdaTilde']
    
# Extract parameter names
coord_names = opts.parameter # Used  in fit
if opts.puff_coordinate_system:
    incompatible = [name for name in (
        'parameter', 'no_correlation', 'random_parameter',
        'append_with_random_parameter', 'eccentric_phase_coordinates', 'unwrap_parameter',
        'regularize', 'force_away', 'force_scatter', 'force_plunge', 'force_zoomwhirl',
        'puff_factor_parameter', 'force_away_quantile', 'force_away_unpuffed')
        if getattr(opts, name)]
    if incompatible:
        parser.error('mu-random-transverse does not support ' + ', '.join(
            '--' + name.replace('_', '-') for name in incompatible))
    if any(name not in ('q', 's2z') for name in opts.reflect_parameter or []):
        parser.error('mu puff --reflect-parameter supports only q and s2z; physical bounds are used, narrowed by native downselection')
    if not np.isfinite(opts.puff_factor) or opts.puff_factor < 0:
        parser.error('mu puff requires a finite nonnegative --puff-factor')
    if not np.isfinite(opts.mu_puff_transverse_max) or not 0 <= opts.mu_puff_transverse_max <= 1:
        parser.error('--mu-puff-transverse-max must lie in [0,1]')
    if opts.mu_puff_n_proposals is not None and opts.mu_puff_n_proposals < 1:
        parser.error('--mu-puff-n-proposals must be positive')
    coord_names = []  # fixed chart; no legacy extraction or sequential assignment
elif opts.mu_puff_n_proposals is not None or opts.mu_puff_transverse_max != 1.:
    parser.error('--mu-puff-* options require --puff-coordinate-system mu-random-transverse')
#if opts.parameter_nofit:
#    coord_names = coord_names + opts.parameter_nofit
if coord_names is None:
    if opts.unwrap_parameter:
        parser.error('--unwrap-parameter requires --parameter')
    sys.exit(0)
if opts.eccentric_phase_coordinates and ('meanPerAno' in (opts.unwrap_parameter or [])):
    raise ValueError('--unwrap-parameter meanPerAno cannot be combined with --eccentric-phase-coordinates: that mode already centers the effective angle')
if opts.eccentric_phase_coordinates:
    from RIFT.misc import eccentric_phase, eccentric_phase_puff
    if (coord_names.count('meanPerAno') != 1 or
            sum(name in coord_names for name in eccentric_phase.ECCENTRICITY_NAMES) != 1):
        raise ValueError('Effective eccentric-phase puffing requires meanPerAno and exactly one eccentricity coordinate')
    if len(coord_names) != len(set(coord_names)):
        raise ValueError('Effective eccentric-phase puff coordinates must be unique')
    if 'meanPerAno' in (opts.reflect_parameter or []):
        raise ValueError('Effective phase puffing cannot reflect native meanPerAno bounds in the effective angular chart; use native downselection instead')
    if opts.random_parameter:
        raise ValueError('Effective eccentric-phase puffing does not support independent random-parameter overrides')
    eccentric_phase.phase_advance(1.,1.,0.,opts.eccentric_phase_reference_frequency,
                                  opts.eccentric_phase_target_frequency)
    eccentric_phase_models.freeze(opts,opts.eccentric_phase_reference_frequency,opts.eccentric_phase_target_frequency)

# match up pairs in --no-correlation
corr_list = None
if not(opts.no_correlation is None):
    corr_list = []
    corr_name_list = list(map(eval,opts.no_correlation))
#    print opts.no_correlation, corr_name_list
    for my_pair in corr_name_list:
        
        i1 = coord_names.index(my_pair[0])
        i2 = coord_names.index(my_pair[1])

        if i1>-1 and i2 > -1:
            corr_list.append([i1,i2])
#        else:
#            print i1, i2
#    print opts.no_correlation, coord_names, corr_list

# Named extra columns (lambda) of a Hyperpipe --inj-file: carried beside P (never stored on it),
# puffed like any coordinate when given with --parameter, else passed through unchanged.
from RIFT.misc import hyperpipeline_io as _hpio
_extra_all = ()
if opts.inj_file and (_hpio.is_active() or _hpio.sniff(opts.inj_file)):
    _extra_all = _hpio.extra_column_names(_hpio.read_header(opts.inj_file), known=lalsimutils.valid_params)
_extra_puff = [n for n in (coord_names or []) if n in _extra_all]
_extra_ranges = {}
for _spec in (opts.integration_parameter_range or []):
    _name, _, _rng = _spec.partition(':')
    if _name not in _extra_puff:
        parser.error("--integration-parameter-range {}: {} is not an extra column of --inj-file puffed with "
                     "--parameter (extra columns: {})".format(_spec, _name, list(_extra_all)))
    _extra_ranges[_name] = [float(v) for v in eval(_rng)]
if _extra_all:
    _bad = [flag for flag, on in (("--puff-coordinate-system", opts.puff_coordinate_system),
                                  ("--eccentric-phase-coordinates", opts.eccentric_phase_coordinates)) if on]
    _bad += ["--random-parameter " + n for n in opts.random_parameter if n in _extra_all]
    if _bad:
        parser.error("--inj-file carries extra column(s) {}; not supported with {}".format(list(_extra_all), _bad))
    if _extra_puff and not [n for n in coord_names if n not in _extra_puff]:
        parser.error("--parameter puffs only extra column(s) {}: also puff at least one intrinsic "
                     "parameter (the mass downselects need one; a lambda-only puff would export "
                     "no rows)".format(_extra_puff))
    for _name in _extra_puff:
        if _name not in _extra_ranges:
            parser.error("extra column {} is puffed (--parameter): give its range with "
                         "--integration-parameter-range {}:[a,b]".format(_name, _name))
    print(" Extra grid columns: puffed ", _extra_ranges, "; passed through ",
          [n for n in _extra_all if n not in _extra_puff])

downselect_dict = {}
reflect_dict={}

# Add some pre-built downselects, to avoid common out-of-range-error problems
# Don't add full spin constraint unless called for. If so, we need to retain transverse values!  That will be done AT END
#downselect_dict['chi1'] = [0,1]
#downselect_dict['chi2'] = [0,1]
downselect_dict['eta'] = [0,0.25]
if opts.eta_range:
    downselect_dict['eta'] = eval(opts.eta_range)
downselect_dict['m1'] = [0,1e10]
downselect_dict['m2'] = [0,1e10]
if opts.mc_range:
    downselect_dict['mc'] = eval(opts.mc_range)
if opts.mtot_range:
    downselect_dict['mtot'] = eval(opts.mtot_range)

if opts.downselect_parameter:
    dlist = opts.downselect_parameter
    dlist_ranges  = list(map(eval,opts.downselect_parameter_range))
else:
    dlist = []
    dlist_ranges = []
    opts.downselect_parameter =[]
if len(dlist) != len(dlist_ranges):
    print(" downselect parameters inconsistent", dlist, dlist_ranges)
for indx in np.arange(len(dlist_ranges)):
    downselect_dict[dlist[indx]] = dlist_ranges[indx]
for _name in _extra_puff:
    downselect_dict[_name] = _extra_ranges[_name]

indx_reflect=[]
rlist=[]
if opts.reflect_parameter and not opts.puff_coordinate_system:
    rlist  = opts.reflect_parameter
    indx_reflect = [coord_names.index(param) for param in opts.reflect_parameter]
if len(rlist) > len(coord_names):
    print(" reflection parameters inconsistent", rlist, coord_names)
    raise Exception(" Reflection only allowed for coordinates ")
for indx in np.arange(len(rlist)):
    if not(rlist[indx] in coord_names):
        raise Exception(" Reflection only allowed for coordinates (--parameter) ")
    if not(rlist[indx] in downselect_dict):
        raise Exception(" Reflection requires parameter range specified as a downselection ")
    reflect_dict[rlist[indx]] = downselect_dict[rlist[indx]]

# periodic parameters to unwrap before the covariance is measured: validate
unwrap_dict = {}
for name in (opts.unwrap_parameter or []):
    if not(name in coord_names):
        raise Exception(" --unwrap-parameter {} must also be specified as a --parameter ".format(name))
    if not(name in lalsimutils.periodic_params):
        raise Exception(" --unwrap-parameter {} is not periodic: lalsimutils.periodic_params has {} ".format(name, list(lalsimutils.periodic_params.keys())))
    if coord_names.count(name) != 1:
        parser.error('--unwrap-parameter requires a unique coordinate: ' + name)
    if name in reflect_dict:
        parser.error('--unwrap-parameter cannot reflect the same angular coordinate: ' + name)
    unwrap_dict[name] = lalsimutils.periodic_params[name]

# --puff-factor-parameter: one scale per coordinate, applied in both the multi- and one-coordinate branches
puff_scale = np.ones(len(coord_names))
for spec in (opts.puff_factor_parameter or []):
    nm, _, val = spec.partition(":")
    if nm not in coord_names:
        parser.error("--puff-factor-parameter names a coordinate that is not a --parameter: " + nm)
    try:
        puff_scale[coord_names.index(nm)] = float(val)
    except ValueError:
        parser.error("--puff-factor-parameter needs NAME:VALUE with a numeric VALUE: " + spec)
    if not (np.isfinite(puff_scale[coord_names.index(nm)]) and puff_scale[coord_names.index(nm)] > 0):
        # A zero scale makes the covariance singular, and the regularization below then
        # replaces it with a 1e6 variance: the opposite of pinning the coordinate.
        parser.error("--puff-factor-parameter needs a finite positive scale: " + spec)
if opts.force_away_quantile is not None:
    if not (0.0 < opts.force_away_quantile < 1.0):
        parser.error("--force-away-quantile must be in (0,1)")
    if len(unwrap_dict) + bool(opts.eccentric_phase_coordinates) > 1:
        # The exact periodic-lattice test with two or more periodic coordinates returns only
        # inside/outside a fixed radius, not the distances a quantile needs.
        parser.error("--force-away-quantile cannot be combined with two or more periodic (unwrapped or eccentric-phase) coordinates")



# ----------------------------------------------------------------------
# Hyperpipeline ASCII grid I/O (opt-in via env var or auto-detected on
# read).  When active, --inj-file is read as a hyperpipeline .dat instead
# of XML, and --inj-file-out is written in the same format below.  The
# input file's column header is preserved on output so puffball is a
# format pass-through (perturbed rows, same columns).
# ----------------------------------------------------------------------
_hpip_in = _hpio.is_active() or _hpio.sniff(opts.inj_file)
if _hpip_in:
    print(" Hyperpipeline ASCII input detected for --inj-file ", opts.inj_file)
    P_list, _hpip_in_columns = _hpio.read_grid_to_P_list(
        opts.inj_file,
        P_factory=lalsimutils.ChooseWaveformParams,
        lal_module=lal,
        valid_params=lalsimutils.valid_params)
    if _extra_all:
        # read_table rows are in the same order as read_grid_to_P_list's P_list
        _arr_in, _ = _hpio.read_table(opts.inj_file)
        _lam_in = np.column_stack([np.atleast_1d(_arr_in[n]).astype(float) for n in _extra_all])
else:
    _hpip_in_columns = None
    # Load data
    P_list = lalsimutils.xml_to_ChooseWaveformParams_array(opts.inj_file)

if opts.puff_coordinate_system:
    from RIFT.misc import mu_puffball
    if len(dlist) != len(dlist_ranges):
        parser.error('mu puff requires one range for every downselect parameter')
    P_out, summary = mu_puffball.waveform_proposals(
        P_list, count=opts.mu_puff_n_proposals, scale=opts.puff_factor,
        transverse_max=opts.mu_puff_transverse_max, rng=opts.random_seed,
        reflect_parameters=opts.reflect_parameter,
        downselect=downselect_dict, fref=opts.fref, fmin=opts.fmin,
        duration_bound=opts.enforce_duration_bound)
    print(' Mu/random-transverse puff:', json.dumps(summary, sort_keys=True))
    if opts.fail_if_empty and not P_out:
        raise ValueError('mu/random-transverse puff has no surviving proposals')
    if _hpip_in or _hpio.is_active():
        columns = _hpip_in_columns if _hpip_in_columns is not None else _hpio.build_column_list()
        _hpio.write_grid_from_P_list(opts.inj_file_out, P_out, columns,
                                    lal_module=lal, lalsimutils_module=lalsimutils)
    else:
        # An empty export must not refer to a nonexistent last proposed object.
        output_fref = opts.fref if opts.fref is not None else P_list[0].fref
        lalsimutils.ChooseWaveformParams_array_to_xml(
            P_out, fname=opts.inj_file_out, fref=output_fref)
    with open(opts.inj_file_out + '_mu_puff.json', 'w') as f:
        json.dump(dict(summary, random_seed=opts.random_seed), f, indent=2)
    sys.exit(0)

# extract parameters to measure the coordinates. 
dat_out = []
for P in P_list:
    # Force override of fmin, fref ... not always correctly populated. DANGEROUS, relies on helper to pass correct arguments
    if not(opts.fmin is None):
        P.fmin = opts.fmin
    if not(opts.fref is None):
        P.fref = opts.fref
    line_out = np.zeros(len(coord_names))
    for x in np.arange(len(coord_names)):
        fac=1
        if coord_names[x] in ['mc','m1','m2','mtot']:
            fac = lal.MSUN_SI
        if coord_names[x] in _extra_puff:
            line_out[x] = _lam_in[len(dat_out), _extra_all.index(coord_names[x])]
            continue
        line_out[x] = P.extract_param(coord_names[x])/fac
        
    dat_out.append(line_out)

# Scale out physical mass

# relabel data
dat_out = np.array(dat_out)
X =dat_out[:,0:len(coord_names)]
if opts.eccentric_phase_coordinates:
    phase_column = coord_names.index('meanPerAno')
    theta = eccentric_phase.forward(
        np.array([p.m1/lal.MSUN_SI for p in P_list]),
        np.array([p.m2/lal.MSUN_SI for p in P_list]),
        np.array([p.eccentricity for p in P_list]),X[:,phase_column],
        reference_frequency=opts.eccentric_phase_reference_frequency,
        target_frequency=opts.eccentric_phase_target_frequency,
        s1z=np.array([p.s1z for p in P_list]),s2z=np.array([p.s2z for p in P_list]),
        **eccentric_phase_models.worker_options(opts))
    X[:,phase_column], phase_center = eccentric_phase_puff.centered_angles(theta)

# Perform log transformation on variables
for indx, name  in enumerate(coord_names):
    if name in log_coord_names:
        print(" log transform for ", name)
        X[:,indx] = np.log(X[:,indx])

# Unwrap periodic parameters, so that the covariance below is measured on ONE connected cloud
#   rather than on a cloud split across the 0/period seam (which inflates the variance and flips the sign of correlations)
for name, period in unwrap_dict.items():
    indx = coord_names.index(name)
    ang = np.mod(X[:,indx], period)
    s_ang = np.sort(ang); gaps = np.diff(np.r_[s_ang, s_ang[0]+period]); k_gap = np.argmax(gaps)       # largest empty arc of the samples
    resultant = np.abs(np.mean(np.exp(2j*np.pi*ang/period)))
    if opts.unwrap_center == 'mean':
        center = np.mod(np.angle(np.mean(np.exp(2j*np.pi*ang/period))), 2*np.pi)*period/(2*np.pi)    # circular mean
    else:
        center = np.mod(s_ang[k_gap] + gaps[k_gap]/2. + period/2., period)                          # cut in the middle of the largest empty arc
    std_raw = np.std(ang)
    X[:,indx] = center + (np.mod(ang - center + period/2., period) - period/2.)                       # now within +- period/2 of the center
    print(" Unwrapped {} ({} rule): center {:.4f}, cut at {:.4f}, period {:.4f}; std {:.4f} -> {:.4f}; largest empty arc {:.3f}; mean resultant length {:.3f}".format(name, opts.unwrap_center, center, np.mod(center+period/2., period), period, std_raw, np.std(X[:,indx]), gaps[k_gap], resultant))
    if gaps[k_gap] < period/6.:
        print(" ===> WARNING: {} samples leave no large empty arc on the circle (largest empty arc {:.3f} < period/6): unwrapping is not meaningful here <=== ".format(name, gaps[k_gap]))

# Measure covariance matrix and generate random errors
if len(coord_names) >1:
    cov_in = np.cov(X.T)
    cov = cov_in*opts.puff_factor*opts.puff_factor

    # ANISOTROPIC PUFF.
    #
    # Previously the WHOLE covariance was scaled by puff_factor^2, so buying transverse reach also
    # buys displacement in mc/eta/s1z_bar, which is where the likelihood falls off a cliff.  Measured
    # on S240629by arm D: puff points reach chi1_perp>bilby-p90 at 20.7% (grid: 1.0%) but sit at
    # median Mahalanobis 6.15 from the lnL shell in (mc,eta,chi_eff), only 0.97% of them parallel-
    # close, and P(shell | transversely out, parallel far) ~ 0.001.  The reach is delivered dead.
    #
    # cov -> D cov D with D = diag(s_i) lets the transverse coordinates keep (or exceed) their spread
    # while the constrained ones are pulled in.  Scaling the covariance this way preserves the
    # CORRELATION structure and stays positive semi-definite by construction, which the downstream
    # icov/force-away logic relies on.
    # The scaling is applied AFTER the singular-matrix regularization below: scaling first can push
    # a nearly singular direction under the pinv cutoff, and the regularization then gives it the
    # fallback variance (1e6), widening the direction the option was asked to narrow.

    # Check for singularities
    if np.min(np.linalg.eig(cov)[0])<1e-10 and not ((opts.eccentric_phase_coordinates or unwrap_dict) and opts.puff_factor==0):
        print(" ===> WARNING: SINGULAR MATRIX: are you sure you varied this parameters? <=== ")
        icov_pseudo = np.linalg.pinv(cov)
        # Prior range for each parameter is 1000, so icov diag terms are 10^(-6)
        # This is somewhat made up, but covers most things
        diag_terms = 1e-6*np.ones(len(cov))
        # 
        icov_proposed = icov_pseudo+np.diag(diag_terms)
        cov= np.linalg.inv(icov_proposed)

    if opts.puff_factor_parameter:
        D = np.diag(puff_scale)
        cov = D @ cov @ D
        print(" ANISOTROPIC puff: per-parameter scales ", dict(zip(coord_names, puff_scale)))

    cov_orig = np.array(cov)  # force copy
    # FORCE-AWAY METRIC.
    #
    # The previous code copied cov_orig HERE, i.e. AFTER the puff-factor and anisotropy scaling, so
    # --force-away measures distance in units of the PUFFED cloud.  That is backwards: shrinking the
    # puff makes the metric tighter and rejects FEWER points, and the threshold's meaning changes
    # every time the puff shape changes.  Measured on the real grid, --force-away 0.05 rejects
    # exactly ZERO points in every configuration tried -- it is a no-op, not a filter.
    #
    # cov_unpuffed is the raw grid covariance, so a threshold of 1.0 means "one grid-sigma from the
    # nearest existing point" and keeps that meaning across puff shapes.  Because the collapsed core
    # is dense and the transverse tail is sparse, rejecting on this metric preferentially discards
    # core-duplicating points and keeps tail points -- which is what force-away was for.
    cov_unpuffed = np.array(cov_in)
    # Remove targeted covariances
    if not(corr_list is None):
      for my_pair in corr_list:
        if my_pair[0] != my_pair[1]:
            cov[my_pair[0],my_pair[1]]=0
            cov[my_pair[1],my_pair[0]]=0
            

    # Compute errors
    rv = scipy.stats.multivariate_normal(mean=np.zeros(len(coord_names)), cov=cov,allow_singular=True)  # they are just complaining about dynamic range of parameters, usually
    delta_X = rv.rvs(size=len(X))
    X_out = X+delta_X
    # Reflection
    for indx in indx_reflect:
        param = coord_names[indx]
        # put in range [0,2 L]
        tmp = reflect_dict[param][0] + np.mod(X_out[:,indx] - reflect_dict[param][0], 2*(reflect_dict[param][1] - reflect_dict[param][0]) )
        # final reflection
        tmp = np.where( tmp > reflect_dict[param][1], 2*reflect_dict[param][1] - tmp, tmp)
        X_out[:,indx] = tmp
        # DELETE parameter from downselet_dict : no longer needed
        del downselect_dict[param]

    # perform manual requirement
    if 'eta' in coord_names:
        indx_eta = coord_names.index('eta')
        X_out[:,indx_eta] = np.where(X_out[:,indx_eta] > 1/4, 1/2- X_out[:,indx_eta], X_out[:,indx_eta]) # reflection boundary condition, preserve points
        X_out[:,indx_eta] = np.where(X_out[:,indx_eta] < 0, -X_out[:,indx_eta], X_out[:,indx_eta]) # reflection on other side
else:
    sigma = np.std(X) * (opts.puff_factor if unwrap_dict else 1.)
    if opts.puff_factor_parameter:
        # The legacy one-coordinate puff ignores --puff-factor (unless unwrapped).  With the new
        # option, the coordinate scale multiplies the global factor, as in the multi-coordinate branch.
        sigma = np.std(X) * opts.puff_factor * puff_scale[0]
        print(" ANISOTROPIC puff: per-parameter scales ", dict(zip(coord_names, puff_scale)))
    cov = sigma*sigma
    cov_orig = np.atleast_2d(cov)
    cov_unpuffed = np.atleast_2d(np.var(X))
    delta_X = np.random.normal(size=len(X) if unwrap_dict else len(coord_names), scale=sigma)
    if unwrap_dict:
        delta_X = delta_X[:, None]
    X_out = X+delta_X
    if 'eta' in coord_names:
        indx_eta = coord_names.index('eta')
        X_out[:,indx_eta] = np.where(X_out[:,indx_eta] > 1/4, 1/2- X_out[:,indx_eta], X_out[:,indx_eta]) # reflection boundary condition, preserve points
        X_out[:,indx_eta] = np.where(X_out[:,indx_eta] < 0, -X_out[:,indx_eta], X_out[:,indx_eta]) # reflection on other side
        
# Undo natural logarithm
for indx, name  in enumerate(coord_names):
    if name in log_coord_names:
        print(" undoing log transform for ", name)
        X_out[:,indx] = np.exp(X_out[:,indx])


# Sanity check parameters
#for indx in np.arange(len(coord_names)):
    # if coord_names[indx] == 'eta':
    #     X_out[:,indx] = np.minimum(X_out[:,indx], 0.25)
    #     X_out[:,indx] = np.maximum(X_out[:,indx], opts.internal_eta_min)  # overrides downselect_dict
    # if coord_names[indx] == 's1z' or coord_names[indx]=='s2z':
    #     X_out[:,indx] = np.minimum(X_out[:,indx], 0.99)
    #     X_out[:,indx] = np.maximum(X_out[:,indx], -0.99)

# Apply downselect constraints, using conversion utility for speed
#   WARNING: For spin, we are NOT retaining transverse DOF by default!
names_downselect = list(set(downselect_dict.keys()) - set(rlist))
names_downselect_extra = [p for p in names_downselect if p in _extra_puff]   # tested directly on X_out
names_downselect = [p for p in names_downselect if p not in _extra_puff]
# chieff_aligned holds each point's own s1z, s2z difference, which the converter (fresh spin-free P
# per row) cannot see.  Test spin-dependent ranges on the assigned point instead, below.
names_downselect_late = []
if 'chieff_aligned' in coord_names:
    spin_names = ['chi1', 'chi2', 's1z', 's2z', 's1z_bar', 's2z_bar', 'xi', 'chiz_plus', 'chiz_minus',
                  'chi1_perp', 'chi2_perp', 'cos_theta1', 'cos_theta2', 'theta1', 'theta2']
    names_downselect_late = [p for p in names_downselect if p in spin_names and p not in coord_names]
    names_downselect = [p for p in names_downselect if p not in names_downselect_late]
if opts.eccentric_phase_coordinates:
    P_list, X_native = eccentric_phase_puff.native_proposals(
        P_list,X_out,coord_names,opts.eccentric_phase_reference_frequency,
        opts.eccentric_phase_target_frequency,**eccentric_phase_models.worker_options(opts))
    # Each candidate already holds the spins the loop below writes, unless a mass coordinate follows
    # chieff_aligned or a coordinate outside this list has its own spin setter.
    mass_names = ['mc', 'delta_mc', 'eta', 'm1', 'm2', 'mtot', 'q']
    if names_downselect_late and not opts.internal_scalar_spin_downselect and \
            all(coord_names.index(p) < coord_names.index('chieff_aligned') for p in coord_names if p in mass_names) and \
            set(coord_names) <= set(mass_names) | {'chieff_aligned', 'eccentricity', 'meanPerAno', 'lambda1', 'lambda2',
                                                   'LambdaTilde', 'DeltaLambdaTilde', 'a6c', 'E0', 'p_phi0', 'dist'}:
        names_downselect += names_downselect_late
        names_downselect_late = []
    # Mass and Cartesian-spin names convert in one pass; the rest are read from each candidate.
    names_cart = [p for p in names_downselect if not opts.internal_scalar_spin_downselect and
                  (p in mass_names + ['chi1', 'chi2', 's1z', 's2z'] or (p == 'xi' and lalsimutils.spin_convention == 'L'))]
    x_cart = lalsimutils.convert_waveform_coordinates(
        np.array([[p.m1/lal.MSUN_SI, p.m2/lal.MSUN_SI, p.s1x, p.s1y, p.s1z, p.s2x, p.s2y, p.s2z] for p in P_list]).reshape(-1, 8),
        coord_names=names_cart, low_level_coord_names=['m1', 'm2', 's1x', 's1y', 's1z', 's2x', 's2y', 's2z'])
    x_out_down = np.array([[p.extract_param(name)/(lal.MSUN_SI if name in ['mc','m1','m2','mtot'] else 1.)
                            if name not in names_cart else 0. for name in names_downselect] for p in P_list]).reshape(-1, len(names_downselect))
    for indx, name in enumerate(names_cart):
        x_out_down[:, names_downselect.index(name)] = x_cart[:, indx]
elif _extra_puff:
    X_native = X_out
    # lalsimutils cannot convert lambda (its per-row fallback would assign it to P and exit):
    # convert the standard columns alone.
    _std = [i for i, n in enumerate(coord_names) if n not in _extra_puff]
    # Physical cuts use wrapped angles, as in the branch below (O4d #528).
    _X_std = X_out[:, _std].copy()
    for _col, _i in enumerate(_std):
        if coord_names[_i] in lalsimutils.periodic_params:
            _X_std[:, _col] %= lalsimutils.periodic_params[coord_names[_i]]
    x_out_down = lalsimutils.convert_waveform_coordinates(_X_std, coord_names=names_downselect,
                                                          low_level_coord_names=[coord_names[i] for i in _std])
else:
    X_native = X_out
    # Physical cuts use wrapped angles; keep the covariance chart for distances.
    X_wrapped = X_out.copy()
    for column, name in enumerate(coord_names):
        if name in lalsimutils.periodic_params:
            X_wrapped[:, column] %= lalsimutils.periodic_params[name]
    if unwrap_dict and len(coord_names) == 1:
        # A lone angle does not supply masses to the vector converter. Preserve
        # each parent's physical masses/spins when testing the default eta cut.
        candidates = [p.copy() for p in P_list]
        for p, row in zip(candidates, X_wrapped):
            p.assign_param(coord_names[0], row[0])
        x_out_down = np.array([[p.extract_param(name)/(lal.MSUN_SI if name in ['mc','m1','m2','mtot'] else 1.)
                                for name in names_downselect] for p in candidates])
    else:
        x_out_down = lalsimutils.convert_waveform_coordinates(X_wrapped, coord_names=names_downselect, low_level_coord_names=coord_names)
indx_ok = np.ones(len(x_out_down),dtype=bool)
for name in names_downselect_extra:
    _v = X_out[:, coord_names.index(name)]
    indx_ok &= (_v >= downselect_dict[name][0]) & (_v <= downselect_dict[name][1])
    print('   Increment downselect : {} {} '.format(name, np.sum(indx_ok) ))
if opts.eccentric_phase_coordinates:
    indx_ok &= np.all(np.isfinite(X_native),axis=1)
for indx, name in enumerate(names_downselect):
    indx_ok = np.logical_and(indx_ok,  np.logical_not(np.isnan(x_out_down[:,indx])))
    indx_ok = np.logical_and(indx_ok,  x_out_down[:,indx]<= downselect_dict[name][1] )
    indx_ok = np.logical_and(indx_ok,  x_out_down[:,indx]>= downselect_dict[name][0] )
    print('   Increment downselect : {} {} '.format(name, np.sum(indx_ok) ))
# Vectorized form of the late spin test: when a mass pair assigned before chieff_aligned fixes the
# masses, the written s1z, s2z follow from X_native and each P's current spins.  Rows whose mass
# assignment the loop below skips, other coordinate sets, and other names keep the per-point test.
late_rows = np.ones(len(X_native), dtype=bool)
names_late_rows_only = []
names_vec = [p for p in names_downselect_late
             if p in ['chi1', 'chi2', 's1z', 's2z'] or (p == 'xi' and lalsimutils.spin_convention == 'L')]
others = [p for p in coord_names if p != 'chieff_aligned']
pair = [p for p in others if p in ['mc', 'delta_mc', 'eta', 'm1', 'm2']]
if names_vec and not opts.eccentric_phase_coordinates and not opts.internal_scalar_spin_downselect and \
        set(pair) in [{'mc', 'delta_mc'}, {'mc', 'eta'}, {'m1', 'm2'}] and \
        max(coord_names.index(p) for p in pair) < coord_names.index('chieff_aligned') and \
        set(others) - set(pair) <= {'lambda1', 'lambda2', 'LambdaTilde', 'DeltaLambdaTilde', 'eccentricity', 'a6c', 'E0', 'p_phi0', 'dist'}:
    m12 = lalsimutils.convert_waveform_coordinates(X_native[:, [coord_names.index(p) for p in pair]],
                                                   coord_names=['m1', 'm2'], low_level_coord_names=pair)
    spins = np.array([[p.s1x, p.s1y, p.s1z, p.s2x, p.s2y, p.s2z] for p in P_list]).reshape(-1, 6)
    spins[:, 2], spins[:, 5] = lalsimutils.chieff_aligned_spins(m12[:, 0], m12[:, 1], spins[:, 2], spins[:, 5],
                                                                X_native[:, coord_names.index('chieff_aligned')])
    x_spin = lalsimutils.convert_waveform_coordinates(np.c_[m12, spins], coord_names=names_vec,
                                                      low_level_coord_names=['m1', 'm2', 's1x', 's1y', 's1z', 's2x', 's2y', 's2z'])
    if 'delta_mc' in pair:
        dmc = X_native[:, coord_names.index('delta_mc')]
        late_rows = (dmc < 0) | (dmc > 1)
    elif 'eta' in pair:
        eta = X_native[:, coord_names.index('eta')]
        late_rows = (eta < 1e-5) | (eta > 0.25)
    else:
        late_rows = np.zeros(len(X_native), dtype=bool)
    for indx, name in enumerate(names_vec):
        val = x_spin[:, indx]
        indx_ok &= late_rows | ((val >= downselect_dict[name][0]) & (val <= downselect_dict[name][1]))
        print('   Increment downselect : {} {} '.format(name, np.sum(indx_ok)))
    names_downselect_late = [p for p in names_downselect_late if p not in names_vec]
    names_late_rows_only = names_vec
print(" Range downselect : ", np.sum(indx_ok), len(indx_ok))
X_out = X_out[indx_ok]
X_native = X_native[indx_ok]
late_rows = late_rows[indx_ok]
if _extra_all:
    _lam_in = _lam_in[indx_ok]
P_list = list(itertools.compress(P_list, indx_ok))  # https://stackoverflow.com/questions/18665873/filtering-a-list-based-on-a-list-of-booleans

# Discard points which are 'close' to the original data set
#   - there are MUCH faster codes eg in scipy which should do this
if opts.force_away > 0 or opts.force_away_quantile is not None:
    _fa_cov = cov_unpuffed if opts.force_away_unpuffed else cov_orig
    icov= np.linalg.pinv(_fa_cov)
    periodic_columns = [coord_names.index(n) for n in unwrap_dict]
    periodic_periods = list(unwrap_dict.values())
    if opts.eccentric_phase_coordinates:
        periodic_columns += [phase_column]
        periodic_periods += [2*np.pi]
    # Covariance was measured before exponentiating tidal coordinates.
    # Exclusion must use that same chart, not physical lambda values.
    # The legacy --force-away path keeps its historical chart, so its output is unchanged; the
    # quantile and unpuffed modes always measure in the covariance chart.
    X_metric = X_out.copy()
    if periodic_columns or opts.force_away_quantile is not None or opts.force_away_unpuffed:
        for column, name in enumerate(coord_names):
            if name in log_coord_names:
                X_metric[:, column] = np.log(X_metric[:, column])
    if len(X_out) == 0:
        # Nothing survived the range downselect: no distances to rank.  Fall through to the
        # normal empty-output handling, so --fail-if-empty decides the outcome.
        Y = np.zeros(0)
    elif not np.any(icov):
        # A zero-factor puff has zero distance to its parents. No angular
        # inverse exists, but every proposal belongs to the exclusion set.
        Y = np.zeros(len(X_out))
    elif len(periodic_columns) > 1:
        from RIFT.misc import periodic_puff
        outside = periodic_puff.outside_neighborhood(
            X, X_metric, icov, periodic_columns, periodic_periods, opts.force_away)
        Y = np.where(outside, np.inf, 0.)
    elif opts.eccentric_phase_coordinates:
        Y = eccentric_phase_puff.minimum_periodic_distances(X,X_metric,icov,phase_column)
    elif unwrap_dict:
        from RIFT.misc import eccentric_phase_puff
        name, period = next(iter(unwrap_dict.items()))
        column = coord_names.index(name)
        # Reuse the exact one-angle metric in its 2pi units.
        factors = np.ones(len(coord_names))
        factors[column] = 2*np.pi/period
        Y = eccentric_phase_puff.minimum_periodic_distances(
            X*factors, X_metric*factors, icov/np.outer(factors, factors), column)
    else:
        Y = np.min(scipy.spatial.distance.cdist(X,X_metric, metric='mahalanobis',VI=icov),axis=0)
    _fa_thresh = opts.force_away
    if opts.force_away_quantile is not None and len(Y) == 0:
        print(" force-away QUANTILE mode: no proposals survive the range downselect")
    elif opts.force_away_quantile is not None:
        # Reject exactly floor(q N) proposals, the closest first.  A threshold with a strict '>'
        # rejects every proposal tied at the cutoff, including a sole survivor.  A stable sort
        # breaks ties by row order.
        _n_reject = int(np.floor(opts.force_away_quantile * len(Y)))
        _order = np.argsort(Y, kind='stable')
        _fa_thresh = float(Y[_order[_n_reject - 1]]) if _n_reject else 0.
        print(" force-away QUANTILE mode: target rejection {:.0%} -> rejecting {} of {}, cutoff {:.4f} grid-sigma"
              " (d={}, N_grid={}, puffed-to-grid NN median {:.3f})".format(
                  opts.force_away_quantile, _n_reject, len(Y), _fa_thresh, len(coord_names), len(X), float(np.median(Y))))
    if opts.force_away_quantile is not None:
        Y_id = np.ones(len(Y), dtype=bool)
        if len(Y):
            Y_id[_order[:_n_reject]] = False
    else:
        Y_id = Y > _fa_thresh
    if opts.force_away_unpuffed:
        # report where the rejections land, so it is visible whether the filter is doing the job it
        # exists for (killing core duplicates) or just thinning everything uniformly
        _cp = None
        try:
            _i = coord_names.index('chi1_perp_u')
            _cp = X_out[:, _i]
        except ValueError:
            pass
        print(" force-away metric: UNPUFFED grid covariance; threshold {} grid-sigma".format(_fa_thresh))
        if len(Y):
            print(" force-away distance percentiles (5/25/50/75/95): {}".format(
                np.round(np.percentile(Y, [5, 25, 50, 75, 95]), 3)))
        if _cp is not None and np.sum(~Y_id) > 0:
            print(" force-away rejected: n={} median chi1_perp_u {:.3f} vs kept median {:.3f}".format(
                int(np.sum(~Y_id)), float(np.median(_cp[~Y_id])), float(np.median(_cp[Y_id])) if np.sum(Y_id) else float('nan')))
    print(" Puffball distance rejection size change " , np.sum(Y_id), len(Y_id))
    X_out = X_out[Y_id]
    X_native = X_native[Y_id]
    late_rows = late_rows[Y_id]
    if _extra_all:
        _lam_in = _lam_in[Y_id]
    P_list = list(itertools.compress(P_list, Y_id))  # https://stackoverflow.com/questions/18665873/filtering-a-list-based-on-a-list-of-booleans


    # X_out_shorter = []
    # P_list_shorter = []
    # for indx in np.arange(len(X_out)):
    #     if test_index_distance(indx): #test_point_distance(X_out[indx]):
    #         X_out_shorter.append(X_out[indx])
    #         P_list_shorter.append(P_list[indx])
    # X_out_shorter=np.array(X_out_shorter)
    # print(" Puffball distance rejection size change " , len(X_out), len(X_out_shorter))
    # X_out = X_out_shorter
    # P_list = P_list_shorter



#print X_out
cov_out = np.cov(X_out.T)
print(" Covariance change: The following two matrices should be (A) and (1+puff^2)A, where puff= ", opts.puff_factor)
print(cov)
print(cov_out)
if len(coord_names)>1:
    print(" The one dimensional widths are ", np.sqrt(np.diag(cov_out)))
else:
    print(" The one dimensional width is", np.sqrt(cov_out))

print(" The number of raw points is ", len(P_list))

# Wrap unwrapped periodic parameters back into [0,period)  (the export loop below assigns from X_native)
for name, period in unwrap_dict.items():
    indx = coord_names.index(name)
    X_out[:,indx] = np.mod(X_out[:,indx], period)
    X_native[:,indx] = np.mod(X_native[:,indx], period)



# Copy parameters back in.  MAKE SURE THIS IS POSSIBLE
P_out = []
_lam_out = []   # one lambda row (ordered as _extra_all) per P_out entry
for indx_P in np.arange(len(P_list)):
    include_item=True
    P = P_list[indx_P]
    if _extra_all:
        _lam_row = np.array(_lam_in[indx_P], dtype=float)   # pass-through values
        for _name in _extra_puff:
            _lam_row[_extra_all.index(_name)] = X_native[indx_P, coord_names.index(_name)]
    for indx in np.arange(len(coord_names)):
        if coord_names[indx] in _extra_puff:
            continue   # carried in _lam_row, not on P
        fac=1
        # sanity check restrictions, which may cause problems with the coordinate converters
        if coord_names[indx] == 'eta' and (X_out[indx_P,indx]>0.25 or X_out[indx_P,indx]<1e-5) :
            continue
        if coord_names[indx] == 'delta_mc' and (X_out[indx_P,indx]>1 or X_out[indx_P,indx]<0.) :
            continue
        if coord_names[indx] in ['mc','m1','m2','mtot']:
            fac = lal.MSUN_SI
        if coord_names[indx] in lalsimutils.periodic_params:
            X_native[indx_P,indx] = np.mod(X_native[indx_P,indx], lalsimutils.periodic_params[coord_names[indx]])
        P_list[indx_P].assign_param( coord_names[indx], X_native[indx_P,indx]*fac)

    if not np.all(np.isfinite([P.m1, P.m2, P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z])):  # don't allow nan mass or spin
        continue

    if not(opts.enforce_duration_bound is None):
      if lalsimutils.estimateWaveformDuration(P)> opts.enforce_duration_bound:
        include_item = False
    # Apply unit spin magnitude constraint, which can ONLY be applied with the P_list construction, which has all spin information
    if P_list[indx_P].extract_param('chi1')>1 or P_list[indx_P].extract_param('chi2')>1:
        include_item =False
    for param in names_downselect_late + (names_late_rows_only if late_rows[indx_P] else []):
        val = P.extract_param(param)
        if not (downselect_dict[param][0] <= val <= downselect_dict[param][1]):
            include_item = False
    # for param in downselect_dict:
    #     val = P.extract_param(param)
    #     if np.isnan(val):
    #         include_item=False   # includes check on m1,m2
    #         continue # stop trying to calculate with this parameter
    #     if param in ['mc','m1','m2','mtot']:
    #         val = val/ lal.MSUN_SI
    #     if val < downselect_dict[param][0] or val > downselect_dict[param][1]:
    #         include_item =False
    if opts.force_scatter:
        if include_item==False:
            # no need to evaluate if the point is already downselected out
            pass
        else:
            # removes non-scatter points from the hyperbolic grid
            hypclass = P.extract_param('hypclass')
            if hypclass == 'scatter':
                include_item = True
            else:
                include_item = False
    if opts.force_plunge:
        if include_item==False:
            # no need to evaluate if the point is already downselected out
            pass
        else:
            # removes non-scatter points from the hyperbolic grid
            hypclass = P.extract_param('hypclass')
            if hypclass == 'plunge':
                include_item = True
            else:
                include_item = False
    if opts.force_zoomwhirl:
        if include_item==False:
            # no need to evaluate if the point is already downselected out
            pass
        else:
            # removes non-scatter points from the hyperbolic grid
            hypclass = P.extract_param('hypclass')
            if hypclass == 'zoomwhirl':
                include_item = True
            else:
                include_item = False
    if include_item:
        P_out.append(P)
        if _extra_all:
            _lam_out.append(_lam_row)




# Randomize parameters that have been requested to be randomized
#   - note there is NO SANITY CHECKING if you do this
#   - target: tidal parameters, more efficiently hammer on low-tide corner if necessary
if len(opts.random_parameter) >0:
  random_ranges = {}   
  for indx in np.arange(len(opts.random_parameter)):
    param = opts.random_parameter[indx]
    random_ranges[param] = np.array(eval(opts.random_parameter_range[indx]))
  for P in P_out: 
    for param in opts.random_parameter:
        val = np.random.uniform( random_ranges[param][0], random_ranges[param][1])
        if param in ['mc','m1','m2','mtot']:
            val = val* lal.MSUN_SI
        P.assign_param(param,val)

# APPEND-mode randomized coverage ("tail-guard").  Placed AFTER all puff/downselect/
# randomize logic so the appended points are extra rows on top of the normal output.
if opts.append_with_random_parameter:
  if len(P_out) < 1:
    print(" append-with-random: no base points survived the puff; nothing to append")
  else:
    _app_params = opts.append_with_random_parameter
    # spin-magnitude caps: reuse the pipeline's own chi1/chi2 downselect bounds if given
    _chi1_cap = downselect_dict['chi1'][1] if 'chi1' in downselect_dict else 1.0
    _chi2_cap = downselect_dict['chi2'][1] if 'chi2' in downselect_dict else 1.0
    _app_default_range = {'chi1_perp': [0., _chi1_cap], 'chi2_perp': [0., _chi2_cap]}
    _app_ranges = {}
    for _indx, _param in enumerate(_app_params):
        if opts.append_with_random_parameter_range and _indx < len(opts.append_with_random_parameter_range):
            _app_ranges[_param] = np.array(eval(opts.append_with_random_parameter_range[_indx]))
        elif _param in _app_default_range:
            _app_ranges[_param] = np.array(_app_default_range[_param])
        else:
            raise Exception(" --append-with-random-parameter {} requires --append-with-random-parameter-range".format(_param))
    _n_extra = int(np.ceil(opts.append_with_random_fraction * len(P_out)))
    P_extra = []
    _lam_extra = []
    for _indx_base in np.random.randint(0, len(P_out), size=_n_extra):
        P = P_out[_indx_base].manual_copy()
        if _extra_all:
            _lam_row = np.array(_lam_out[_indx_base], dtype=float)
        _ok = True
        for _param in _app_params:
            _lo, _hi = _app_ranges[_param]
            if _param in _extra_all:
                _lam_row[_extra_all.index(_param)] = np.random.uniform(_lo, _hi)
            elif _param in ['chi1_perp', 'chi2_perp']:
                # re-draw the transverse magnitude AND azimuth (azimuth is undefined for
                # aligned points, which dominate contracted grids), capping so the total
                # spin magnitude respects the chi bound
                _sz = P.s1z if _param == 'chi1_perp' else P.s2z
                _cap = _chi1_cap if _param == 'chi1_perp' else _chi2_cap
                _hi_eff = min(_hi, np.sqrt(max(_cap**2 - _sz**2, 0.)))
                if _hi_eff <= _lo:
                    _ok = False; break
                _R = np.random.uniform(_lo, _hi_eff)
                _ph = np.random.uniform(0, 2*np.pi)
                if _param == 'chi1_perp':
                    P.s1x = _R*np.cos(_ph); P.s1y = _R*np.sin(_ph)
                else:
                    P.s2x = _R*np.cos(_ph); P.s2y = _R*np.sin(_ph)
            else:
                _val = np.random.uniform(_lo, _hi)
                if _param in ['mc', 'm1', 'm2', 'mtot']:
                    _val = _val*lal.MSUN_SI
                P.assign_param(_param, _val)
        if not _ok:
            continue
        if np.isnan(P.m1) or np.isnan(P.m2):
            continue
        if P.extract_param('chi1') > _chi1_cap or P.extract_param('chi2') > _chi2_cap:
            continue
        if not(opts.enforce_duration_bound is None):
            if lalsimutils.estimateWaveformDuration(P) > opts.enforce_duration_bound:
                continue
        P_extra.append(P)
        if _extra_all:
            _lam_extra.append(_lam_row)
    print(" append-with-random: appended {} randomized points ({} requested) in {}".format(len(P_extra), _n_extra, _app_params))
    P_out = P_out + P_extra
    # SHUFFLE the combined rows: downstream consumers may read grids in order and/or
    # truncate to the first N rows; without a shuffle the appended tail-coverage points
    # sit at the END and can be silently dropped, defeating the tail-guard.
    _perm = np.random.permutation(len(P_out))
    P_out = [P_out[_i] for _i in _perm]
    if _extra_all:
        _lam_out = _lam_out + _lam_extra
        _lam_out = [_lam_out[_i] for _i in _perm]

print(" The number of exported points is ", len(P_out))
if opts.eccentric_phase_coordinates:
    with open(opts.inj_file_out+'_eccentric_phase.json','w') as f:
        json.dump(dict(coordinate='effective_eccentric_phase',
            reference_frequency=opts.eccentric_phase_reference_frequency,
            target_frequency=opts.eccentric_phase_target_frequency,
            **eccentric_phase_models.worker_options(opts),
            circular_chart_center=phase_center,exported_points=len(P_out),
            original_waveform_parameters=['eccentricity','meanPerAno'],
            prior_change=False),f,indent=2)

if opts.fail_if_empty and len(P_out)<1:
    raise Exception(" Puff file will be empty ! Fail  without output ! You probably have settings which lead to either (a) a singular puff matrix (eg., duplicated coordinates or unused variables) or (b) your puff is far too large")

# Export
# Hyperpipeline ASCII output mirrors the input schema (so puff is a
# format-preserving operation: perturb rows, keep columns).  When the
# input was XML but the env var is set, we still emit hyperpipeline using
# the default 10-column schema.
if _hpip_in or _hpio.is_active():
    _cols_out = _hpip_in_columns if _hpip_in_columns is not None \
        else _hpio.build_column_list()
    _extra_cols_out = None
    if _extra_all:
        _cols_out = tuple(c for c in _cols_out if c not in _extra_all)
        _lam_mat = np.asarray(_lam_out, dtype=float).reshape(len(P_out), len(_extra_all))
        _extra_cols_out = [(n, _lam_mat[:, k]) for k, n in enumerate(_extra_all)]
    _hpio.write_grid_from_P_list(opts.inj_file_out, P_out, _cols_out,
                                 lal_module=lal,
                                 lalsimutils_module=lalsimutils,
                                 extra_columns=_extra_cols_out)
else:
    lalsimutils.ChooseWaveformParams_array_to_xml(P_out,fname=opts.inj_file_out,fref=P.fref)

    

