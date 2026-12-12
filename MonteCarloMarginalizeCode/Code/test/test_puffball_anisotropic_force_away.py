"""util_ParameterPuffball.py: --puff-factor-parameter, --force-away-quantile, --force-away-unpuffed.

Each test pins one failure from the PR 271 review: pipeline scales naming coordinates the
helper did not choose (high-mass mc,delta_mc and the mtot variants), force-away distances
taken between a log(lambda) grid and exponentiated proposals, quantile mode on zero
survivors, and the new options in the one-coordinate branch.
"""
import ast, os, re, shlex, subprocess, sys
from pathlib import Path
import numpy as np
import pytest

lal = pytest.importorskip('lal')
CODE = Path(__file__).resolve().parents[1]
from RIFT import lalsimutils  # noqa: E402


def _grid(path, n=200, seed=5, tidal=False, outlier=False):
    rng = np.random.default_rng(seed)
    P_list = []
    for i in range(n):
        P = lalsimutils.ChooseWaveformParams()
        if tidal:
            P.m1, P.m2 = rng.uniform(1.4, 1.5) * lal.MSUN_SI, rng.uniform(1.25, 1.35) * lal.MSUN_SI
            P.lambda1, P.lambda2 = rng.uniform(200, 800), rng.uniform(300, 900)
        else:
            P.m1, P.m2 = rng.uniform(34, 38) * lal.MSUN_SI, rng.uniform(28, 32) * lal.MSUN_SI
            for k in (1, 2):
                a, cz, ph = rng.uniform(0.1, 0.8), rng.uniform(-0.9, 0.9), rng.uniform(0, 2 * np.pi)
                sp = a * np.sqrt(1 - cz ** 2)
                setattr(P, 's%dx' % k, sp * np.cos(ph)); setattr(P, 's%dy' % k, sp * np.sin(ph)); setattr(P, 's%dz' % k, a * cz)
        if outlier and i == n - 1:
            P.m1 = P.m2 = 69 * lal.MSUN_SI   # mc ~ 60, far from the rest (mc ~ 29)
        P.fmin = P.fref = 20.
        P_list.append(P)
    lalsimutils.ChooseWaveformParams_array_to_xml(P_list, fname=str(path))
    return P_list


def _run(tmp_path, args, out='out', tidal=False, puff_factor='0.5', outlier=False):
    if not (tmp_path / 'in.xml.gz').exists():
        _grid(tmp_path / 'in', tidal=tidal, outlier=outlier)
    env = dict(os.environ, PYTHONPATH=str(CODE) + os.pathsep + os.environ.get('PYTHONPATH', ''), OMP_NUM_THREADS='1')
    cmd = [sys.executable, str(CODE / 'bin/util_ParameterPuffball.py'), '--inj-file', str(tmp_path / 'in.xml.gz'),
           '--inj-file-out', str(tmp_path / out), '--puff-factor', puff_factor, '--fref', '20', '--fmin', '20',
           '--random-seed', '11'] + list(args)
    return subprocess.run(cmd, cwd=tmp_path, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          universal_newlines=True, timeout=300)


def _pipeline_transverse(puff_params):
    """Apply pseudo_pipe's --internal-puff-transverse block to a helper puff line."""
    import types
    source = (CODE / 'bin/util_RIFT_pseudo_pipe.py').read_text()
    block = next(n for n in ast.parse(source).body
                 if isinstance(n, ast.If) and ast.unparse(n.test) == 'opts.internal_puff_transverse')
    ns = {'opts': types.SimpleNamespace(internal_puff_transverse=True), 'puff_params': puff_params}
    exec(compile(ast.Module(body=[block], type_ignores=[]), 'pseudo_pipe_puff_transverse', 'exec'), ns)
    return ns['puff_params']


# The four mass pairs helper_LDG_Events.py chooses, plus pseudo_pipe's high-q delta_mc -> eta swap.
HELPER_MASS_PAIRS = ['mc eta', 'mc delta_mc', 'mtot delta_mc', 'mtot q']


@pytest.mark.parametrize('pair', HELPER_MASS_PAIRS)
def test_anisotropic_scales_follow_resolved_coordinates(tmp_path, pair):
    from RIFT.misc import anisotropic_puff_pipeline
    helper = ' '.join('--parameter ' + p for p in pair.split()) + ' --parameter chieff_aligned'
    puff = _pipeline_transverse(helper)
    scales = anisotropic_puff_pipeline.arguments(puff)
    named = re.findall(r'--puff-factor-parameter (\w+):', scales)
    assert sorted(named) == sorted(pair.split() + ['s1z_bar', 's2z_bar'])
    proc = _run(tmp_path, shlex.split(puff + scales))
    assert proc.returncode == 0, proc.stdout[-2000:]
    assert 'ANISOTROPIC puff' in proc.stdout


def test_pseudo_pipe_takes_scales_from_resolved_puff_line():
    source = (CODE / 'bin/util_RIFT_pseudo_pipe.py').read_text()
    assert 'anisotropic_puff_pipeline.arguments(puff_args)' in source
    assert 'puff-factor-parameter eta:' not in source and 'puff-factor-parameter mc:' not in source


def test_quantile_force_away_measures_tidal_distances_in_log_chart(tmp_path):
    proc = _run(tmp_path, ['--parameter', 'mc', '--parameter', 'eta', '--parameter', 'lambda1', '--parameter', 'lambda2',
                           '--force-away-quantile', '0.5', '--force-away-unpuffed'], tidal=True)
    assert proc.returncode == 0, proc.stdout[-2000:]
    median = float(re.search(r'puffed-to-grid NN median ([0-9.eE+-]+)', proc.stdout).group(1))
    # A puff of 0.5 grid-sigma in 4 dimensions lands about one grid-sigma from its nearest parent.
    # Mixing log(lambda) with lambda puts it hundreds of grid-sigma away.
    assert 0.05 < median < 5, median
    kept, total = map(int, re.search(r'Puffball distance rejection size change\s+(\d+)\s+(\d+)', proc.stdout).groups())
    assert kept == total - int(np.floor(0.5 * total)), (kept, total)


def test_quantile_keeps_a_sole_survivor(tmp_path):
    # Only the outlier's proposal passes the mc cut.  Rejecting 30% of one point rejects none.
    proc = _run(tmp_path, ['--parameter', 'mc', '--parameter', 'eta', '--downselect-parameter', 'mc',
                           '--downselect-parameter-range', '[50,80]', '--force-away-quantile', '0.3',
                           '--force-away-unpuffed', '--fail-if-empty'], outlier=True)
    assert 'Range downselect :  1 200' in proc.stdout, [l for l in proc.stdout.splitlines() if 'downselect' in l]
    assert proc.returncode == 0, proc.stdout[-2000:]
    assert len(lalsimutils.xml_to_ChooseWaveformParams_array(str(tmp_path / 'out.xml.gz'))) == 1


@pytest.mark.parametrize('flags', [[], ['--force-away-quantile', '0.3', '--force-away-unpuffed']])
def test_zero_survivors_reach_fail_if_empty(tmp_path, flags):
    base = ['--parameter', 'mc', '--parameter', 'eta', '--downselect-parameter', 'mc', '--downselect-parameter-range', '[1000,1001]']
    proc = _run(tmp_path, base + flags, out='open')
    assert proc.returncode == 0, proc.stdout[-2000:]
    proc = _run(tmp_path, base + flags + ['--fail-if-empty'], out='strict')
    assert proc.returncode != 0
    assert 'IndexError' not in proc.stdout, proc.stdout[-2000:]


def test_one_coordinate_quantile_force_away_runs(tmp_path):
    proc = _run(tmp_path, ['--parameter', 'mc', '--force-away-quantile', '0.3', '--force-away-unpuffed'])
    assert proc.returncode == 0, proc.stdout[-2000:]
    assert 'force-away QUANTILE mode' in proc.stdout


def _one_coordinate_shifts(tmp_path, cases):
    _grid(tmp_path / 'in')
    P_in = lalsimutils.xml_to_ChooseWaveformParams_array(str(tmp_path / 'in.xml.gz'))   # as stored
    # Spins are untouched by an mc-only puff: they identify each output row's parent.  The
    # legacy one-coordinate path can drop a row at the eta=1/4 edge, so match rather than zip.
    key = lambda P: (P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z)
    mc_in = {key(P): P.extract_param('mc') / lal.MSUN_SI for P in P_in}
    shifts = []
    for k, (puff_factor, extra) in enumerate(cases):
        name = 'case%d' % k
        proc = _run(tmp_path, ['--parameter', 'mc'] + extra, out=name, puff_factor=puff_factor)
        assert proc.returncode == 0, proc.stdout[-2000:]
        out = lalsimutils.xml_to_ChooseWaveformParams_array(str(tmp_path / (name + '.xml.gz')))
        assert len(out) >= 0.95 * len(P_in)
        shifts.append({key(P): P.extract_param('mc') / lal.MSUN_SI - mc_in[key(P)] for P in out})
    common = sorted(set.intersection(*(set(s) for s in shifts)))
    shifts = [np.array([s[k] for k in common]) for s in shifts]
    assert np.abs(shifts[0]).max() > 0
    return shifts


def test_one_coordinate_puff_factor_parameter_scales_the_shift(tmp_path):
    # The legacy one-coordinate puff ignores --puff-factor; at factor 1 the option scales it by s.
    control, narrow = _one_coordinate_shifts(tmp_path, [('1', []), ('1', ['--puff-factor-parameter', 'mc:0.03125'])])
    # masses round-trip through the XML at ~1e-6 Msun
    np.testing.assert_allclose(narrow, 0.03125 * control, rtol=1e-3, atol=1e-5)


def test_one_coordinate_scale_multiplies_global_puff_factor(tmp_path):
    small, large = _one_coordinate_shifts(tmp_path, [('0.2', ['--puff-factor-parameter', 'mc:0.5']),
                                                     ('2.0', ['--puff-factor-parameter', 'mc:0.5'])])
    np.testing.assert_allclose(large, 10 * small, rtol=1e-3, atol=1e-5)


@pytest.mark.parametrize('spec', ['mc:0', 'mc:-0.5', 'mc:nan', 'mc:inf'])
def test_puff_factor_parameter_requires_finite_positive_scale(tmp_path, spec):
    proc = _run(tmp_path, ['--parameter', 'mc', '--parameter', 'eta', '--puff-factor-parameter', spec])
    assert proc.returncode != 0
    assert 'finite positive' in proc.stdout, proc.stdout[-1000:]


def test_puff_factor_parameter_must_name_a_parameter(tmp_path):
    proc = _run(tmp_path, ['--parameter', 'mc', '--puff-factor-parameter', 'eta:0.5'])
    assert proc.returncode != 0
    assert 'not a --parameter: eta' in proc.stdout


def test_quantile_refused_with_two_periodic_coordinates(tmp_path):
    proc = _run(tmp_path, ['--parameter', 'mc', '--parameter', 'phi1', '--parameter', 'phi2',
                           '--unwrap-parameter', 'phi1', '--unwrap-parameter', 'phi2', '--force-away-quantile', '0.3'])
    assert proc.returncode != 0
    assert '--force-away-quantile' in proc.stdout and 'periodic' in proc.stdout


NEW_PUFF_FLAGS = ' --puff-factor-parameter mc:0.03125 --force-away-quantile 0.3 --force-away-unpuffed'


def test_mu_discovery_stage_drops_covariance_flags_and_refinement_keeps_them():
    from RIFT.misc import mu_puffball_pipeline as policy
    legacy = ('--parameter mc --parameter delta_mc --parameter s1z_bar --parameter s2z_bar '
              '--puff-factor 2 --force-away 0.05 --fref 20' + NEW_PUFF_FLAGS)
    first, refine = policy.stage_arguments(['3 --parameter mc', 'G2 --parameter mu1'], legacy)
    for flag in ('--puff-factor-parameter', '--force-away-quantile', '--force-away-unpuffed'):
        assert flag not in first and flag in refine


def test_mu_random_transverse_build_with_anisotropic_quantile_puff(tmp_path):
    from test_q_time_pregrid_dag import _build
    result, run = _build(tmp_path, 'scheduled', [
        '--internal-puff-mu-random-transverse', '--internal-n-iterations-subdag-max', '2',
        '--rf-transverse-spin-coordinates', 'geometric4', '--internal-force-puff-iterations', '20',
        '--internal-puff-transverse', '--internal-puff-anisotropic', '--internal-puff-force-away-quantile', '0.3'])
    assert result.returncode == 0, result.stdout[-6000:]
    puff = (run / 'args_puff_list.txt').read_text().splitlines()
    assert '--puff-coordinate-system mu-random-transverse' in puff[0]
    assert '--puff-factor-parameter' not in puff[0] and '--force-away-quantile' not in puff[0]
    assert all('--puff-factor-parameter' in x and '--force-away-quantile 0.3' in x for x in puff[1:])


def test_scale_narrows_a_nearly_singular_mass_direction(tmp_path):
    # Chirp mass fixed up to float32 storage (std ~5e-7 Msun): the covariance is regularized.
    # Scaling before the regularization pushed mc below the pinv cutoff, and the fallback
    # variance (1e6) then made the "narrowed" puff 1000 Msun wide.
    rng = np.random.default_rng(2)
    P_list = []
    for _ in range(200):
        P = lalsimutils.ChooseWaveformParams()
        m1, m2 = lalsimutils.m1m2(28.0, rng.uniform(0.2, 0.245))
        P.m1, P.m2 = m1 * lal.MSUN_SI, m2 * lal.MSUN_SI
        P.s1z, P.s2z = rng.uniform(-0.9, 0.9), rng.uniform(-0.9, 0.9)
        P.fmin = P.fref = 20.
        P_list.append(P)
    lalsimutils.ChooseWaveformParams_array_to_xml(P_list, fname=str(tmp_path / 'in'))
    width = {}
    for scale in ('1', '0.03125'):
        proc = _run(tmp_path, ['--parameter', 'mc', '--parameter', 'eta', '--parameter', 's1z', '--parameter', 's2z',
                               '--puff-factor-parameter', 'mc:' + scale], out='s' + scale, puff_factor='1')
        assert proc.returncode == 0, proc.stdout[-2000:]
        assert 'SINGULAR' in proc.stdout
        out = lalsimutils.xml_to_ChooseWaveformParams_array(str(tmp_path / ('s' + scale + '.xml.gz')))
        width[scale] = np.std([P.extract_param('mc') / lal.MSUN_SI for P in out])
    assert width['1'] < 1e-5, width
    assert width['0.03125'] <= width['1'], width
