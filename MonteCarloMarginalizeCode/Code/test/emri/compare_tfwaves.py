"""Reproduce the source 1 sparse and hybrid comparison on NumPy or CuPy."""
import argparse
import hashlib
from pathlib import Path
from time import perf_counter

import numpy as np

from RIFT.LISA.emri_kerr import DT, N
from RIFT.LISA.emri_observation import AETObservation, distance_curve
from RIFT.LISA.emri_tfwaves import PreparedResponse, prepare_tfwaves

if __package__:
    from .source1 import EXPECTED, HASHES, MODES, SOURCE, score
else:
    from source1 import EXPECTED, HASHES, MODES, SOURCE, score


def setup(root, device):
    for name, sha in HASHES.items():
        if hashlib.sha256((root/name).read_bytes()).hexdigest() != sha:
            raise ValueError(f'incorrect archive: {name}')
    with np.load(root/'reference.npz') as record:
        bins = [np.unique(np.rint(row).astype(int)[:, None]+np.arange(-5, 6))
                for row in record['cent']]
        data = record['b']
    if hashlib.sha256((root/'psd.npy').read_bytes()).hexdigest() != (
            'a860b083a81fed581cfd4d8811d42fb5adb112a1543286a28638695a2886f1f9'):
        raise ValueError('wrong source 1 PSD')
    psd = np.load(root/'psd.npy')
    obs = AETObservation(dt=DT, samples=N, first_sample=N, bins=bins,
                         psd=psd[:, np.concatenate(bins)-1], device=device)
    return obs, data


def prepare(root, orbit, output, tail):
    obs, _ = setup(root, 'cpu')
    start = perf_counter()
    model = prepare_tfwaves(SOURCE, MODES, orbit, obs, dense_tail_days=tail)
    print('prepare CPU seconds', perf_counter()-start, flush=True)
    name = 'hybrid' if tail else 'sparse'
    got = model.evaluate(obs)
    expected = np.load(root/(name+'.npy'))
    np.testing.assert_allclose(got, expected, atol=1e-9, rtol=1e-7)
    print(name, 'relative model error', np.linalg.norm(got-expected)/np.linalg.norm(expected))
    with np.load(root/'reference.npz') as reference:
        for i, y in enumerate(model.tail, 511):
            target = reference[str(i)]
            if not np.linalg.norm(y-target)/np.linalg.norm(target) < 1e-7:
                raise AssertionError(f'dense tail disagreement on day {i}')
    np.savez(output/(name+'.npz'), arms=model.arms, transfer=model.transfer, tail=model.tail,
             bins=np.concatenate(model.bins), offsets=obs.offsets)


def load_prepared(path, obs, tail_days):
    with np.load(path) as record:
        np.testing.assert_array_equal(record['bins'], np.concatenate(obs.bins))
        np.testing.assert_array_equal(record['offsets'], obs.offsets)
        if len(record['tail']) != tail_days:
            raise ValueError('wrong tail length')
        return PreparedResponse(1, obs.bins, record['arms'], record['transfer'], record['tail'])


def host_template(name, obs, days, models):
    """Repeat the full projection on NumPy, independent of the device output."""
    if name != 'dense':
        return models[name].evaluate(obs)
    return np.concatenate([obs.project(y, first_sample=i*N)
                           for i, y in enumerate(days, 1)], axis=1)


def check_parity(data, cpu_model, grid, model, moments, curve, at_truth):
    """Inputs are host arrays. Never seed the reference with device reductions."""
    r = cpu_model-data
    expected = np.array([np.sum(abs(data)**2), np.sum((data.conj()*r).real),
                         np.sum(abs(r)**2)])
    np.testing.assert_allclose(moments, expected, atol=1e-9, rtol=0, equal_nan=False)
    rel = np.linalg.norm(model-cpu_model)/np.linalg.norm(cpu_model)
    if not rel < 1e-12:
        raise AssertionError(f'template disagreement {rel}')
    # Different expansion from distance_curve: directly use data/model products.
    dm = np.sum((data.conj()*cpu_model).real)
    mm = np.sum(abs(cpu_model)**2)
    oracle = -.5*(expected[0]-2*dm/grid+mm/grid**2)
    ids = np.array([0, 19500, 20000, 20500, 40000])
    direct = np.array([-.5*np.linalg.norm(data-cpu_model/grid[i])**2 for i in ids])
    for got, want in [(curve, oracle), (curve[ids], direct), (at_truth, direct[2])]:
        np.testing.assert_allclose(got, want, atol=1e-9, rtol=0, equal_nan=False)
    return rel, np.max(abs(curve-oracle)), np.max(abs(curve[ids]-direct))


def compare(root, prepared, device):
    start = perf_counter()
    obs, reference = setup(root, device)
    xp = obs.xp
    host = np.asarray if device == 'cpu' else xp.asnumpy

    def clock():
        if device == 'gpu':
            xp.cuda.get_current_stream().synchronize()
        return perf_counter()

    if device == 'gpu':
        print('CUDA', xp.__version__, xp.cuda.runtime.getDeviceProperties(0)['name'])
    days = np.load(root/'days.npy', mmap_mode='r')
    if days.shape != (517, 3, N):
        raise ValueError('wrong number of AET windows')
    models = {name: load_prepared(prepared/(name+'.npz'), obs, n)
              for name, n in [('sparse', 0), ('hybrid', 7)]}
    grid = xp.linspace(.6, 1.4, 40001)
    data = xp.asarray(reference)
    print('setup including files', clock()-start)
    cpu = setup(root, 'cpu')[0] if device == 'gpu' else obs
    ratios = np.linspace(.6, 1.4, 40001)
    np.testing.assert_allclose(host(grid), ratios, rtol=0, atol=5e-16)
    for name in ('dense', 'sparse', 'hybrid'):
        elapsed = []
        for _ in range(4):
            t0 = clock()
            if name == 'dense':
                model = xp.concatenate([obs.project(xp.asarray(y), first_sample=i*N)
                                        for i, y in enumerate(days, 1)], axis=1)
            else:
                model = models[name].evaluate(obs)
            moments = obs.distance_moments(data, model)
            curve = distance_curve(moments, grid, device=device)
            at_truth = obs.log_likelihood(data, model)
            elapsed.append(clock()-t0)
        if not all(isinstance(a, xp.ndarray) for a in (model, moments, curve)):
            raise AssertionError('unexpected device fallback')
        expected = reference if name == 'dense' else np.load(root/(name+'.npy'))
        np.testing.assert_allclose(host(model), expected, atol=1e-9, rtol=1e-7)
        cpu_model = host_template(name, cpu, days, models)
        errors = check_parity(reference, cpu_model, ratios, host(model), host(moments),
                              host(curve), host(at_truth))
        cpu_curve = distance_curve(cpu.distance_moments(reference, cpu_model), ratios)
        np.testing.assert_allclose(host(curve), cpu_curve, rtol=0, atol=1e-9, equal_nan=False)
        print(name, 'relative template, max curve and direct residual errors', errors,
              'max difference from CPU curve', np.max(abs(host(curve)-cpu_curve)))
        result = score(host(moments))
        np.testing.assert_allclose(result, EXPECTED[name], atol=1e-6, rtol=0)
        np.testing.assert_allclose(host(at_truth), result[0], atol=1e-9)
        print(name, 'timings', elapsed, 'relative error',
              np.linalg.norm(host(model)-expected)/np.linalg.norm(expected),
              'score', np.asarray(result), flush=True)
        if name == 'dense':
            continue
        failures = []
        for day, (lo, hi) in enumerate(zip(obs.offsets, obs.offsets[1:]), 1):
            d = data[:, lo:hi]
            r = model[:, lo:hi]-d
            daily = xp.stack((xp.vdot(d, d).real, xp.vdot(d, r).real, xp.vdot(r, r).real))
            _, p99, shift = score(host(daily))
            if p99 >= .1 or abs(shift) >= .1:
                failures.append(day)
        np.testing.assert_array_equal(failures, [497, 515, 517] if name == 'sparse' else [497])
        print(name, 'failed days', failures)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    parser.add_argument('prepared', type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--orbit', type=Path)
    group.add_argument('--device', choices=('cpu', 'gpu'))
    parser.add_argument('--dense-tail-days', type=int, choices=(0, 7), default=0)
    args = parser.parse_args()
    if args.orbit:
        prepare(args.archive, args.orbit, args.prepared, args.dense_tail_days)
    else:
        compare(args.archive, args.prepared, args.device)
