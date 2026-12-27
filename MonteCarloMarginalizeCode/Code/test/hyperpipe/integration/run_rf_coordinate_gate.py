"""Exercise the EOS_POST parser, sampler and predictor with known joint structure."""
import contextlib
import tempfile

import numpy as np

from rf_chart_runner import invoke


def main():
    rng = np.random.default_rng(77)
    x = rng.uniform(-2, 2, (800, 2))
    y = 10 - (x[:, 0] + x[:, 1])**2
    test = rng.uniform(-2, 2, (3000, 2))
    truth = 10 - test.sum(axis=1)**2
    np.savetxt('all.net', np.c_[y, np.ones(len(y))*.1, x], header='lnL sigma_lnL a b')
    args = ('--fname all.net --parameter a --parameter b --rf-seed 42 '
            '--integration-parameter-range a:[-2,2] --integration-parameter-range b:[-2,2] '
            '--n-max 10000 --n-step 10000 --n-eff 100 --n-output-samples 128 ')
    results = []
    for arm, extra in [('original', ''), ('discover', '--rf-discover-coordinates b,a')]:
        np.random.seed(81)
        post = invoke('util_ConstructEOSPosterior.py', args+'--fname-output-samples '+arm+' '+extra)
        pred = post['my_fit'](test) + post['lnL_shift']
        results.append(np.mean((pred-truth)**2)**.5)
        assert np.loadtxt(arm+'.dat').shape == (128, 4)
        assert np.all(np.isfinite(pred))
        if extra:
            invalid = post['my_fit'](np.array([[np.nan, 0.], [1e30, 1e30]]))
            assert np.all(invalid == post['rf_nonfinite_fill'])
    print('Held-out RMS, original and discovered:', results)
    assert results[1] < results[0] / 2
    try:
        invoke('util_ConstructEOSPosterior.py', args+'--fit-method gp --rf-discover-coordinates a,b')
    except SystemExit as exc:
        assert exc.code == 2
    else:
        raise AssertionError('non-RF method accepted RF discovery')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as tmp, contextlib.chdir(tmp):
        main()
