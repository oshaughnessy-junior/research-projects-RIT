"""Synthetic adaptive-tail validation. See ADAPTIVE_PROTOCOL.md before use."""
import argparse
from pathlib import Path
from time import perf_counter

import numpy as np

from RIFT.LISA import emri_kerr as kerr
from RIFT.LISA import emri_tfwaves as tf
from RIFT.LISA.emri_observation import AETObservation, distance_curve
if __package__:
    from .source1 import SOURCE, MODES, score
    from .compare_tfwaves import check_parity
else:
    from source1 import SOURCE, MODES, score
    from compare_tfwaves import check_parity

# Ghosh et al., arXiv:2612.26755v1 Table I, same prograde conventions as source1.
SOURCES = {
    # Local identifier for the independent synthetic rapid-inspiral test.
    90: kerr.KerrSource(2000000., 20., .9, 4., .2, 2., 1.1, 2.2, .7, 1.6, .3, 2.8),
    1: SOURCE,
    2: kerr.KerrSource(3542800., 80.0673, .95, 7.389, .316, 4.8581, 2.042,
                       5.7872, 1.6633, 1.743, 2.4044, .9742),
    5: kerr.KerrSource(10000000., 10., .998, 2.12, .425, 4.3131, .628,
                       1.256, 2.7, 2.62, 4.1163, .981),
}


def dense(source, root, orbit, *, stop_limit=518):
    from few.trajectory.inspiral import EMRIInspiral
    from few.trajectory.ode import KerrEccEqFlux
    from few.utils.constants import YRSID_SI

    tr = EMRIInspiral(func=KerrEccEqFlux)
    args = source.few_args()
    t = tr(*args[:6], Phi_phi0=args[11], Phi_theta0=args[12], Phi_r0=args[13],
           T=520*kerr.DAY/YRSID_SI, dt=kerr.DT)[0]
    stop = min(stop_limit, int((t[-1]-kerr.PAD*kerr.DT)//kerr.DAY))
    print('trajectory days', t[-1]/kerr.DAY, 'exclusive stop', stop, flush=True)
    if stop <= 8:
        raise ValueError('not enough complete windows')
    mid = (np.arange(1, stop)+.5)*kerr.DAY
    times = tr.integrator_spline_t
    j = np.searchsorted(times, mid)-1
    width = times[j+1]-times[j]
    u = (mid-times[j])/width
    s = np.polynomial.Polynomial([0., 1.])
    basis = [1+0*s, s, s*(1-s), s**2*(1-s), s**2*(1-s)**2,
             s**3*(1-s)**2, s**3*(1-s)**3, s**4*(1-s)**3]
    deriv = np.stack([p.deriv()(u) for p in basis], axis=1)
    phase = np.einsum('ijk,ik->ij', tr.integrator_spline_phase_coeff[j], deriv)
    centers = (phase @ np.array(MODES)[:, 1:].T)*kerr.DAY/(2*np.pi*width[:, None])
    print('bin range', centers.min(), centers.max(), flush=True)
    np.save(root/'centers.npy', centers)
    output = np.lib.format.open_memmap(root/'days.npy', mode='w+', dtype=float,
                                      shape=(stop-1, 3, kerr.N))
    start = perf_counter()
    for day, y in kerr.dense_days(source, MODES, orbit, first_day=1, stop_day=stop):
        output[day-1] = y
        if day % 100 == 1 or day == stop-1:
            print('dense day', day, perf_counter()-start, flush=True)
    output.flush()


def observation(root, device='cpu'):
    centers = np.load(root/'centers.npy')
    bins = [np.unique(np.rint(row).astype(int)[:, None]+np.arange(-5, 6)) for row in centers]
    psd = np.load(root.parent/'psd.npy')[:, np.concatenate(bins)-1]
    return AETObservation(dt=kerr.DT, samples=kerr.N, first_sample=kerr.N,
                          bins=bins, psd=psd, device=device)


def check_tracks(source, root):
    """Check individual tracks across FEW versions, even where strips overlap."""
    target = np.load(root/'centers.npy')
    stop = len(target)+1
    modes = [(l, m, n) for l, m, k, n in MODES]
    wave = tf._trajectory(source, modes, stop)
    mid = (np.arange(1, stop)+.5)*kerr.DAY
    actual = wave.compute_frequencies(mid).T*kerr.DAY
    np.testing.assert_array_equal(np.rint(actual), np.rint(target))
    if tf.adaptive_tail_days(actual) != tf.adaptive_tail_days(target):
        raise AssertionError('inconsistent switch')
    print('maximum unrounded difference (bins)', np.max(abs(actual-target)))


def prepare(source, root, orbit, label):
    obs = observation(root)
    centers = np.load(root/'centers.npy')
    fixed = 7 if label == 'hybrid' else 0
    expected = tf.adaptive_tail_days(centers) if label == 'adaptive' else fixed
    start = perf_counter()
    model = tf.prepare_tfwaves(source, MODES, orbit, obs, dense_tail_days=fixed,
                               adaptive=label == 'adaptive')
    print(label, 'preparation seconds', perf_counter()-start, 'dense days', len(model.tail))
    if len(model.tail) != expected:
        raise AssertionError('dense and sparse trajectories disagree on switch')
    np.savez(root/(label+'.npz'), arms=model.arms, transfer=model.transfer,
             tail=model.tail, bins=np.concatenate(obs.bins), offsets=obs.offsets)


def load(root, obs, name, tail):
    with np.load(root/(name+'.npz')) as rec:
        np.testing.assert_array_equal(rec['bins'], np.concatenate(obs.bins))
        np.testing.assert_array_equal(rec['offsets'], obs.offsets)
        if len(rec['tail']) != tail:
            raise ValueError('incorrect dense fraction')
        return tf.PreparedResponse(1, obs.bins, rec['arms'], rec['transfer'], rec['tail'],
                                   adaptive=name == 'adaptive')


def models(root, obs, days):
    centers = np.load(root/'centers.npy')
    n = tf.adaptive_tail_days(centers)
    sparse = load(root, obs, 'sparse', 0)
    adaptive = load(root, obs, 'adaptive', n)
    cut = obs.offsets[len(days)-n]
    for key in ('arms', 'transfer'):
        np.testing.assert_array_equal(getattr(sparse, key)[:cut], getattr(adaptive, key))
    errors = np.linalg.norm((adaptive.tail-days[-n:]).reshape(n, -1), axis=1)
    errors /= np.linalg.norm(days[-n:].reshape(n, -1), axis=1)
    if not np.max(errors) < 1.e-7:
        raise AssertionError('tail/time-domain disagreement')
    # If the policies agree they are exactly the same calculation. Otherwise
    # use the independently prepared seven-day control, not reference samples.
    fixed = adaptive if n == 7 else load(root, obs, 'hybrid', 7)
    return dict(sparse=sparse, fixed=fixed, adaptive=adaptive), float(np.max(errors))


def evaluate(root, device, *, build=models):
    import json

    cpu = observation(root)
    obs = observation(root, device)
    xp = obs.xp
    host = np.asarray if device == 'cpu' else xp.asnumpy
    if device == 'gpu':
        print('GPU', xp.cuda.runtime.getDeviceProperties(0)['name'], xp.__version__)
    days = np.load(root/'days.npy', mmap_mode='r')
    if days.shape != (len(obs.bins), 3, kerr.N) or days.dtype != np.float64:
        raise ValueError('invalid daily data')
    candidates, error = build(root, obs, days)
    grid = np.linspace(.6, 1.4, 40001)
    ratios = xp.asarray(grid)

    def project(plan):
        return plan.xp.concatenate([plan.project(plan.xp.asarray(y), first_sample=i*kerr.N)
                                    for i, y in enumerate(days, 1)], axis=1)

    def clock():
        if device == 'gpu':
            xp.cuda.get_current_stream().synchronize()
        return perf_counter()

    reference = project(cpu)
    data = xp.asarray(reference)
    summary = dict(days=len(days), bins=obs.shape[1], snr=float(np.linalg.norm(reference)),
                   max_drift=float(abs(np.diff(np.load(root/'centers.npy'), axis=0)).max()),
                   max_tail_error=error, models={})
    for name in ('dense', *candidates):
        timings = []
        for _ in range(4):
            t0 = clock()
            model = project(obs) if name == 'dense' else candidates[name].evaluate(obs)
            moments = obs.distance_moments(data, model)
            curve = distance_curve(moments, ratios, device=device)
            truth = obs.log_likelihood(data, model)
            timings.append(clock()-t0)
        if not all(isinstance(a, xp.ndarray) for a in (model, moments, curve)):
            raise AssertionError('unexpected device fallback')
        cpu_model = reference if name == 'dense' else candidates[name].evaluate(cpu)
        errors = check_parity(reference, cpu_model, grid, host(model), host(moments),
                              host(curve), host(truth))
        cpu_curve = distance_curve(cpu.distance_moments(reference, cpu_model), grid)
        np.testing.assert_allclose(host(curve), cpu_curve, atol=1e-9, rtol=0, equal_nan=False)
        pooled = score(host(moments))
        daily = []
        for lo, hi in zip(obs.offsets, obs.offsets[1:]):
            d = data[:, lo:hi]
            r = model[:, lo:hi]-d
            m = xp.stack((xp.vdot(d, d).real, xp.vdot(d, r).real, xp.vdot(r, r).real))
            daily.append(score(host(m)))
        daily = np.asarray(daily)
        if not np.isfinite(daily).all() or not np.isfinite(pooled).all():
            raise ValueError('invalid distance scores')
        failed = np.flatnonzero((daily[:, 1] >= .1) | (abs(daily[:, 2]) >= .1))+1
        row = dict(tail=len(days) if name == 'dense' else len(candidates[name].tail),
                   timings=timings, pooled=list(map(float, pooled)),
                   worst_day=int(daily[:, 1].argmax()+1), worst_p99=float(daily[:, 1].max()),
                   max_abs_shift=float(abs(daily[:, 2]).max()), failed=failed.tolist(),
                   max_cpu_curve=float(abs(host(curve)-cpu_curve).max()),
                   parity=list(map(float, errors)))
        print(name, row, flush=True)
        summary['models'][name] = row
        np.savetxt(root/(device+'-'+name+'.txt'), daily, fmt='%.14g')
    (root/(device+'.json')).write_text(json.dumps(summary, indent=2, allow_nan=False)+'\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('number', type=int, choices=SOURCES)
    parser.add_argument('action', choices=('tracks', 'dense', 'sparse', 'hybrid', 'adaptive', 'cpu', 'gpu'))
    parser.add_argument('--orbit', type=Path)
    args = parser.parse_args()
    root = Path('s'+str(args.number))
    source = SOURCES[args.number]
    if args.action in ('cpu', 'gpu'):
        evaluate(root, args.action)
    elif args.action == 'tracks':
        check_tracks(source, root)
    elif not args.orbit:
        parser.error('generation requires --orbit')
    elif args.action == 'dense':
        dense(source, root, args.orbit)
    else:
        prepare(source, root, args.orbit, args.action)
