"""Experimental sparse leakage check. See LEAKAGE.md for protocol and limitations."""
import argparse
import json
from pathlib import Path
from time import perf_counter

import numpy as np

if __package__:
    from .adaptive import SOURCES, MODES, check_parity, distance_curve, kerr, load, observation, score, tf
else:
    from adaptive import SOURCES, MODES, check_parity, distance_curve, kerr, load, observation, score, tf


def diagnostic(obs, h, w):
    """Return per-day linearized p99 and one-based dense days, using templates only."""
    xp = obs.xp
    bounds = xp.asarray(obs.offsets)
    v = xp.stack(((h.conj()*(h-w)).real.sum(axis=0), (h.conj()*h).real.sum(axis=0)))
    sums = xp.concatenate((xp.zeros((2, 1)), xp.cumsum(v, axis=1)), axis=1)
    cross, power = xp.diff(sums[:, bounds], axis=1)
    if not bool(xp.all(xp.isfinite(cross) & xp.isfinite(power) & (power > 0))):
        raise ValueError('invalid sparse diagnostic')
    proxy = 2.576*xp.abs(cross)/xp.sqrt(power)
    mask = proxy >= .1
    mask[-7:] = True
    if xp is not np:
        proxy, mask = xp.asnumpy(proxy), xp.asnumpy(mask)
    return proxy, np.flatnonzero(mask)+1


def broad(sp, arms):
    if arms.shape != sp.arms.shape or not np.isfinite(arms).all():
        raise ValueError('bad all-mode arms')
    return tf.PreparedResponse(1, sp.bins, arms, sp.transfer, sp.tail)


def prepare(number, orbit):
    root = Path(f's{number}')
    obs = observation(root)
    sp = load(root, obs, 'sparse', 0)
    source = SOURCES[number]
    n = len(obs.bins)
    start = perf_counter()
    wave = tf._trajectory(source, [(l, m, j) for l, m, k, j in MODES], n+1)
    timing = {'trajectory': perf_counter()-start}
    centers = wave.compute_frequencies((np.arange(n)+1.5)*kerr.DAY).T*kerr.DAY
    np.testing.assert_array_equal(np.rint(centers), np.rint(np.load(root/'centers.npy')))
    for label in ('narrow', 'wide'):
        start = perf_counter()
        arms = []
        for i, keep in enumerate(obs.bins):
            strips = (np.rint(centers[i]).astype(int)[:, None]+np.arange(-5, 6)
                      if label == 'narrow' else np.tile(keep, (len(MODES), 1)))
            a, m = tf._window(wave, source, orbit, (i+1.5)*kerr.DAY, strips, keep)
            lo, hi = obs.offsets[i:i+2]
            np.testing.assert_array_equal(m, sp.transfer[lo:hi])
            arms.append(a)
        arms = np.concatenate(arms)
        timing[label] = perf_counter()-start
        if label == 'narrow':
            np.testing.assert_array_equal(arms, sp.arms)
    start = perf_counter()
    proxy, flags = diagnostic(obs, sp.evaluate(obs), broad(sp, arms).evaluate(obs))
    timing['screen'] = perf_counter()-start
    print(number, timing, 'flags', flags, flush=True)
    windows = []
    start = perf_counter()
    for run in np.split(flags, np.flatnonzero(np.diff(flags) != 1)+1):
        for j in range(0, len(run), 8):
            chunk = run[j:j+8]
            tf._check_tail(wave, MODES, int(chunk[-1])+1, len(chunk))
            first = int(chunk[0])*kerr.N-kerr.PAD
            t = (first+np.arange(len(chunk)*kerr.N+2*kerr.PAD))*kerr.DT
            strain = np.conj(wave.compute_strain(t, ssb=True))
            if strain.shape != t.shape or not np.isfinite(strain).all():
                raise ValueError('invalid selected strain')
            windows.append(kerr._response(strain, first, len(chunk), orbit, source))
    timing['selected'] = perf_counter()-start
    np.savez(f'probe{number}.npz', arms=arms, flags=flags, proxy=proxy,
             windows=np.concatenate(windows), **timing)
    print('selected seconds', timing['selected'])


def evaluate(number, device, drift):
    root = Path(f's{number}')
    cpu, obs = observation(root), observation(root, device)
    xp = obs.xp
    host = np.asarray if xp is np else xp.asnumpy
    sp = load(root, cpu, 'sparse', 0)
    with np.load(f'probe{number}.npz') as probe:
        wide = broad(sp, probe['arms'])
        flags, windows, proxy = (probe[key] for key in ('flags', 'windows', 'proxy'))
        prep = {key: float(probe[key]) for key in ('trajectory', 'narrow', 'wide', 'screen', 'selected')}
    tag = f'{number}-{device}'
    if drift:
        tag += '-drift'
        n = len(cpu.bins)
        length = tf.adaptive_tail_days(np.load(root/'centers.npy'))
        adaptive = load(root, cpu, 'adaptive', length)
        tail = np.arange(n-length+1, n+1)
        earlier = flags <= n-length
        windows = np.concatenate((windows[earlier], adaptive.tail))
        flags = np.union1d(flags, tail)
    days = np.load(root/'days.npy', mmap_mode='r')
    if len(days) != len(cpu.bins) or windows.shape != (len(flags), 3, kerr.N):
        raise ValueError('invalid data dimensions')
    ref = days[flags-1]
    error = np.linalg.norm((windows-ref).reshape(len(flags), -1), axis=1)
    error /= np.linalg.norm(ref.reshape(len(flags), -1), axis=1)
    if not error.max() < 1e-7:
        raise ValueError('selected response disagrees with reference')
    reference = np.concatenate([cpu.project(y, first_sample=i*kerr.N)
                                for i, y in enumerate(days, 1)], axis=1)
    data = xp.asarray(reference)
    grid = np.linspace(.6, 1.4, 40001)
    ratios = xp.asarray(grid)
    report = dict(days=len(days), flags=flags.tolist(), preparation=prep,
                  max_tail_error=float(error.max()), models={})

    def clock():
        if xp is not np:
            xp.cuda.get_current_stream().synchronize()
        return perf_counter()

    def replace(plan, base, selected, blocks):
        result = base.copy()
        for i, y in zip(selected, blocks):
            a, b = plan.offsets[i-1:i+1]
            result[:, a:b] = plan.project(plan.xp.asarray(y), first_sample=int(i)*kerr.N)
        return result

    ch, cw = sp.evaluate(cpu), wide.evaluate(cpu)
    labels = ('selective',) if drift else ('selective', 'wide', 'wide_week', 'sparse')
    for label in labels:
        timings, screens = [], []
        for _ in range(4):
            t = clock()
            if label == 'selective':
                h, w = sp.evaluate(obs), wide.evaluate(obs)
                got, selected = diagnostic(obs, h, w)
                if drift:
                    selected = np.union1d(selected, tail)
                screens.append(clock()-t)
                model = replace(obs, h, selected, windows)
            elif label == 'wide_week':
                model = replace(obs, wide.evaluate(obs), flags[-7:], windows[-7:])
            else:
                model = (sp if label == 'sparse' else wide).evaluate(obs)
            moments = obs.distance_moments(data, model)
            curve = distance_curve(moments, ratios, device=device)
            truth = obs.log_likelihood(data, model)
            timings.append(clock()-t)
        if not all(isinstance(a, xp.ndarray) for a in (model, moments, curve)):
            raise AssertionError('device fallback')
        if label == 'selective':
            np.testing.assert_array_equal(selected, flags)
            np.testing.assert_allclose(got, proxy, atol=1e-9, rtol=0)
            report.update(screen_seconds=screens, proxy=got.tolist())
        expected = {'wide': cw, 'sparse': ch}.get(label)
        if expected is None:
            expected = (replace(cpu, ch, flags, windows) if label == 'selective' else
                        replace(cpu, cw, flags[-7:], windows[-7:]))
        parity = check_parity(reference, expected, grid, host(model), host(moments),
                              host(curve), host(truth))
        pooled = score(host(moments))
        daily = []
        for a, b in zip(obs.offsets, obs.offsets[1:]):
            d = data[:, a:b]
            r = model[:, a:b]-d
            daily.append(score(host(xp.stack((xp.vdot(d, d).real, xp.vdot(d, r).real,
                                              xp.vdot(r, r).real)))))
        daily = np.array(daily)
        if not np.isfinite(daily).all() or not np.isfinite(pooled).all():
            raise ValueError('invalid scores')
        failed = np.flatnonzero((daily[:, 1] >= .1) | (abs(daily[:, 2]) >= .1))+1
        row = dict(pooled=list(map(float, pooled)), worst=float(max(daily[:, 1])),
                   shift=float(max(abs(daily[:, 2]))), failed=failed.tolist(),
                   parity=list(map(float, parity)), seconds=timings)
        print(number, label, row, flush=True)
        report['models'][label] = row
        np.savetxt(f'{tag}-{label}.txt', daily, fmt='%.16g')
    Path(f'{tag}.json').write_text(json.dumps(report, allow_nan=False, indent=2))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('number', type=int, choices=SOURCES)
    parser.add_argument('action', choices=('prepare', 'cpu', 'gpu'))
    parser.add_argument('--orbit', type=Path)
    parser.add_argument('--drift', action='store_true', help='also use the archived adaptive tail')
    args = parser.parse_args()
    if args.action == 'prepare':
        if not args.orbit:
            parser.error('supply --orbit')
        prepare(args.number, args.orbit)
    else:
        evaluate(args.number, args.action, args.drift)
