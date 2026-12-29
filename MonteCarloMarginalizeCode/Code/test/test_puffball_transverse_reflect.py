"""util_ParameterPuffball.py with the arguments pseudo_pipe passes for --internal-puff-transverse.

Puffing s1z_bar, s2z_bar, chi1_perp_u, chi2_perp_u, phi1, phi2 must reflect excursions back
into the spin box (not discard them), wrap only the azimuths, and never write non-finite spins.
"""
import os, subprocess, sys
from pathlib import Path
import numpy as np
import pytest

lal = pytest.importorskip('lal')
CODE = Path(__file__).resolve().parents[1]
from RIFT import lalsimutils  # noqa: E402

def _pipeline_puff_args():
    """Puff arguments exactly as util_RIFT_pseudo_pipe.py builds them for --internal-puff-transverse."""
    import ast, shlex, types
    source = (CODE / 'bin/util_RIFT_pseudo_pipe.py').read_text()
    block = next(n for n in ast.parse(source).body
                 if isinstance(n, ast.If) and ast.unparse(n.test) == 'opts.internal_puff_transverse')
    ns = {'opts': types.SimpleNamespace(internal_puff_transverse=True),
          'puff_params': '--parameter mc --parameter delta_mc --parameter chieff_aligned'}
    exec(compile(ast.Module(body=[block], type_ignores=[]), 'pseudo_pipe_puff_transverse', 'exec'), ns)
    return shlex.split(ns['puff_params'])


TRANSVERSE = _pipeline_puff_args()


def _grid(path, n=400, seed=3, tides=False):
    """Points crowded against |chi|=1 and the poles, so a large puff crosses every box edge."""
    rng = np.random.default_rng(seed)
    P_list = []
    for _ in range(n):
        P = lalsimutils.ChooseWaveformParams()
        P.m1, P.m2 = rng.uniform(34, 38) * lal.MSUN_SI, rng.uniform(28, 32) * lal.MSUN_SI
        for k in (1, 2):
            a, cz, ph = rng.uniform(0.85, 0.99), rng.uniform(-0.98, 0.98), rng.uniform(0, 2 * np.pi)
            sp = a * np.sqrt(1 - cz ** 2)
            setattr(P, 's%dx' % k, sp * np.cos(ph)); setattr(P, 's%dy' % k, sp * np.sin(ph)); setattr(P, 's%dz' % k, a * cz)
        P.fmin = P.fref = 20.
        if tides:
            P.lambda1, P.lambda2 = rng.uniform(150, 900, 2)
        P_list.append(P)
    lalsimutils.ChooseWaveformParams_array_to_xml(P_list, fname=str(path))
    return P_list


def _puff(tmp_path, params=TRANSVERSE, tides=False):
    _grid(tmp_path / 'in', tides=tides)
    env = dict(os.environ, PYTHONPATH=str(CODE) + os.pathsep + os.environ.get('PYTHONPATH', ''), OMP_NUM_THREADS='1')
    cmd = [sys.executable, str(CODE / 'bin/util_ParameterPuffball.py'), '--inj-file', str(tmp_path / 'in.xml.gz'),
           '--inj-file-out', str(tmp_path / 'out'), '--puff-factor', '3', '--fref', '20', '--fmin', '20',
           '--downselect-parameter', 'chi1', '--downselect-parameter-range', '[0,1]',
           '--downselect-parameter', 'chi2', '--downselect-parameter-range', '[0,1]'] + list(params)
    proc = subprocess.run(cmd, cwd=tmp_path, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          universal_newlines=True, timeout=300)
    assert proc.returncode == 0, proc.stdout[-3000:]
    return proc.stdout, lalsimutils.xml_to_ChooseWaveformParams_array(str(tmp_path / 'out.xml.gz'))


def test_transverse_puff_reflects_and_keeps_points(tmp_path):
    log, out = _puff(tmp_path)
    assert 'Range downselect :  400 400' in log, [l for l in log.splitlines() if 'downselect' in l]
    assert len(out) == 400
    s = np.array([[P.s1x, P.s1y, P.s1z, P.s2x, P.s2y, P.s2z] for P in out])
    assert np.isfinite(s).all()
    assert (np.linalg.norm(s[:, :3], axis=1) <= 1 + 1e-12).all() and (np.linalg.norm(s[:, 3:], axis=1) <= 1 + 1e-12).all()


def test_only_azimuths_are_wrapped(tmp_path):
    # The periodic wrap once applied np.mod(2 pi) to the whole row, folding every coordinate assigned
    # after an azimuth. Put mc (~29) last so that bug would fold it to ~4.
    i = TRANSVERSE.index('mc') - 1
    _, out = _puff(tmp_path, TRANSVERSE[:i] + TRANSVERSE[i+2:] + TRANSVERSE[i:i+2])
    mc = np.array([P.extract_param('mc') / lal.MSUN_SI for P in out])
    assert np.median(mc) > 20, np.median(mc)


def _one_parameter(tmp_path, *args, name='mc'):
    """Puff one coordinate alone.  Returns (log, parent values, puffed values)."""
    fac = lal.MSUN_SI if name == 'mc' else 1.
    log, out = _puff(tmp_path, ['--parameter', name, '--random-seed', '11'] + list(args))
    before, after = (np.array([P.extract_param(name) / fac for P in x])
                     for x in (lalsimutils.xml_to_ChooseWaveformParams_array(str(tmp_path / 'in.xml.gz')), out))
    return log, before, after


def test_one_parameter_puff_is_per_row_and_scaled(tmp_path):
    """One --parameter: every row got the same shift, and --puff-factor (3 here) was ignored."""
    log, before, after = _one_parameter(tmp_path)
    assert len(after) == len(before) == 400, log[-2000:]
    shift = after - before
    assert abs(np.std(shift) / (3 * np.std(before)) - 1) < 0.15   # 400 rows: 3.5% scatter
    assert abs(np.mean(shift)) < 0.25 * np.std(shift)


def test_one_parameter_cuts_use_each_points_own_masses(tmp_path):
    """The cuts were tested on a placeholder binary, which dropped every row for eta, q or a spin."""
    log, before, after = _one_parameter(tmp_path, name='q')
    assert len(after) == 400 and abs(np.std(after - before) / (3 * np.std(before)) - 1) < 0.15, log[-2000:]
    log, before, after = _one_parameter(tmp_path, '--mc-range', '[27,31]')
    assert 100 < len(after) < 390 and after.min() >= 27 - 1e-6 and after.max() <= 31 + 1e-6, log[-2000:]


def test_one_parameter_delta_mc_writes_no_parent_copies(tmp_path):
    """delta_mc pushed below 0 is skipped at export, which would write the parent back."""
    log, before, after = _one_parameter(tmp_path, name='delta_mc')
    assert len(after) == 400 and after.min() >= 0, log[-2000:]
    assert np.sum(np.abs(after - before) < 1e-9) == 0


def test_one_parameter_puff_reflects(tmp_path):
    log, before, after = _one_parameter(tmp_path, '--mc-range', '[27,31]', '--reflect-parameter', 'mc')
    assert len(after) == 400, log[-2000:]
    assert after.min() >= 27 - 1e-6 and after.max() <= 31 + 1e-6
    assert np.std(after) > 0.8


@pytest.mark.parametrize('names, masses', [(['lambda1'], []), (['lambda1', 'lambda2'], ['--parameter', 'mc', '--parameter', 'delta_mc'])])
def test_tidal_reflection_uses_physical_units(tmp_path, names, masses):
    """The puff is drawn in log(lambda); the range is not a log.  lambda=200 came out near 1e84."""
    args = ['--random-seed', '11'] + masses
    for name in names:
        args += ['--parameter', name, '--downselect-parameter', name, '--downselect-parameter-range', '[100,1000]',
                 '--reflect-parameter', name]
    log, out = _puff(tmp_path, args, tides=True)
    assert len(out) > 300, log[-2000:]
    for name in names:
        x = np.array([P.extract_param(name) for P in out])
        assert x.min() >= 100 - 1e-6 and x.max() <= 1000 + 1e-6 and np.std(x) > 100
