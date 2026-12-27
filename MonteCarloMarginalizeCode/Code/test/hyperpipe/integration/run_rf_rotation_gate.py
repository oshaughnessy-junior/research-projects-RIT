"""EOS_POST chart fixture. Use bounded physical spins and a known oblique likelihood."""
import contextlib
from pathlib import Path
import tempfile

import numpy as np

from RIFT.misc.rf_transverse_spin import GEOMETRIC4_NAMES, PHASE_EXCESS_NAMES, geometric4

LOW = ['m1', 'm2', 's1x', 's1y', 's1z', 's2x', 's2y', 's2z']
FIXED = ['m1', 'm2', 's1z', 's2z']
CHARTS = {
    'geometric4': dict(parameters=FIXED + list(GEOMETRIC4_NAMES)),
    'geometric4-phase-excess': dict(parameters=FIXED + list(PHASE_EXCESS_NAMES)),
    'polar': dict(parameters=FIXED + ['phi1', 'phi2', 'chi1_perp', 'chi2_perp']),
}


def convert_coordinates(x_in, coord_names, low_level_coord_names, chart, **kwargs):
    cols = dict(zip(low_level_coord_names, np.asarray(x_in, dtype=float).T))
    if chart in ('geometric4', 'geometric4-phase-excess'):
        s1 = np.column_stack([cols[c] for c in LOW[2:5]])
        s2 = np.column_stack([cols[c] for c in LOW[5:]])
        g = geometric4(cols['m1'], cols['m2'], s1, s2, frequency=20., phase_excess=chart.endswith("phase-excess"))
        cols.update(zip(CHARTS[chart]["parameters"][-4:], g.T))
    elif chart == 'polar':
        for i in (1, 2):
            x, y = cols[f's{i}x'], cols[f's{i}y']
            cols[f'phi{i}'] = np.arctan2(y, x)
            cols[f'chi{i}_perp'] = np.hypot(x, y)
    else:
        raise ValueError(chart)
    return np.column_stack([cols[c] for c in coord_names])


def main():
    from rf_chart_runner import invoke

    bounds = [(9, 11), (5, 7)] + [(-.55, .55)]*6
    rng = np.random.default_rng(9)
    points = rng.uniform(*np.array(bounds).T, size=(5000, 8))
    n = 1800
    for chart, spec in CHARTS.items():
        names = spec['parameters']
        z = convert_coordinates(points, names, LOW, chart)
        truth = 10 - 8*(z[:, -2] + .6*z[:, -1])**2
        np.savetxt('all.net', np.c_[truth[:n], np.full(n, .1), points[:n]],
                   header='lnL sigma_lnL ' + ' '.join(LOW))
        args = ('--fname all.net --fit-method rf --rf-seed 42 --n-max 10000 '
                '--n-step 10000 --n-eff 100 --n-output-samples 128 '
                f'--supplementary-coordinate-code {Path(__file__).resolve()} '
                f'--supplementary-coordinate-chart {chart} ')
        for col, (lo, hi) in zip(LOW, bounds):
            args += f'--parameter-nofit {col} --integration-parameter-range {col}:[{lo},{hi}] '
        args += ''.join(f'--parameter-implied {col} ' for col in names)
        rms = []
        pair = '--rf-rotate-pair ' + ','.join(names[-2:])
        for extra in ('', pair, pair + ' --rf-rotation-window 15'):
            np.random.seed(56)
            post = invoke('util_ConstructEOSPosterior.py', args + extra)
            assert list(post['low_level_coord_names']) == LOW
            assert list(post['coord_names']) == names
            held = post['convert_coords'](points[n:])
            np.testing.assert_allclose(held, z[n:])
            pred = post['my_fit'](held) + post['lnL_shift']
            rms.append(float(np.mean((truth[n:] - pred)**2)**.5))
            samples = np.loadtxt('output-EOS-samples.dat')
            assert samples.shape == (128, 10)
            assert np.all((samples[:, 2:] >= np.array(bounds)[:, 0]) &
                          (samples[:, 2:] <= np.array(bounds)[:, 1]))
        print(chart, 'original, global and local RMS', rms)
        assert max(rms[1:]) < .65*rms[0]


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as tmp, contextlib.chdir(tmp):
        main()
