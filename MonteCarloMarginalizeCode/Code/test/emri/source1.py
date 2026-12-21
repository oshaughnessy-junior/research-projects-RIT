"""Synthetic source 1 from arXiv:2612.26755v1 Table I and Fig. 1."""
import hashlib
from pathlib import Path

import numpy as np

from RIFT.LISA.emri_observation import AETObservation, distance_curve
from RIFT.LISA.emri_kerr import KerrSource, dense_days, N, DT

SOURCE = KerrSource(2798900., 15.3944, .9725, 4.862, .1402, 1.8685, 1.4099,
                    5.2355, 2.8301, 5.7135, 3.9359, 4.8738)
MODES = [(l, m, 0, n) for l, m, n in [
    (2, 2, 0), (3, 3, 0), (4, 4, 0), (2, 2, 1), (3, 3, 1), (4, 4, 1),
    (3, 2, 0), (3, 3, -1), (5, 5, 0), (2, 2, -1), (4, 4, -1), (5, 5, 1)]]

# Cardassia comparison, 2026-12-20. Each triple is (BB, B·(model-B), ||model-B||²).
EARLY = np.array([14873.235078429867, -15.536238642588668, 14.072360411469052])
LATE = np.array([1017.5998954150677, -6.714950962749498, 7.211147572751921])
REPLACEMENT = np.array([LATE[0], -1.248685974114708e-10, 1.1497635824755016e-17])
DAY497 = np.array([183.24942070188172, -.804131933481193, .2534858531472637])
EXPECTED = {
    'dense': (0., 0., 0.),
    'sparse': (-10.641754, .021022, -.007652),
    'hybrid': (-7.036180, .030193, -.011599),
    'day497': (-.126743, .108980, -.039166),
}
HASHES = {
    'reference.npz': '395a8ee502e618c7da251bca30bde5b9d82b2562f6bc979748c0f45b72d92018',
    'sparse.npy': '76eb8b4fb75c4d88e3bb7d08a4f728b9911ed8f64a8eb5aa29e53118c284585c',
    'hybrid.npy': '4f94dfbad2f44350674143ccb66b70c9cdb8c708360d96d39525290af9e127e6',
}


def score(moments):
    """At truth, absolute centered error p99 and signed mean shift in dense SD."""
    x = np.linspace(.6, 1.4, 40001)
    ref = -.5*moments[0]*(1-1/x)**2
    alt = distance_curve(moments, x)

    def posterior(logl):
        p = np.exp(logl-logl.max())
        return p/p.sum()

    p, q = posterior(ref), posterior(alt)
    mu = np.sum(p*x)
    sd = np.sqrt(np.sum(p*(x-mu)**2))
    err = alt-ref
    z = abs(err-np.sum(p*err))
    order = z.argsort()
    return (alt[len(x)//2], np.interp(.99, p[order].cumsum(), z[order]),
            (np.sum(q*x)-mu)/sd)


def check_archive(root, *, orbit=None, cached_days=None):
    """Regenerate the dense waveform or replay separately generated AET windows."""
    for name, sha in HASHES.items():
        if hashlib.sha256((root/name).read_bytes()).hexdigest() != sha:
            raise ValueError(f'wrong source 1 archive file: {name}')
    with np.load(root/'reference.npz') as record:
        b = record['b']
        centers = record['cent']
        witnesses = {i: record[str(i)] for i in range(511, 518)}
        bins = [np.unique(np.rint(row).astype(int)[:, None]+np.arange(-5, 6)) for row in centers]
        np.testing.assert_array_equal([len(row) for row in bins], record['lens'])
    from lisatools.sensitivity import A2TDISens, E2TDISens, T2TDISens
    f = np.arange(1, N//2)/(DT*N)
    psd = np.array([c.get_Sn(f, model='sangria') for c in (A2TDISens, E2TDISens, T2TDISens)])
    obs = AETObservation(dt=DT, samples=N, first_sample=N, bins=bins,
                         psd=psd[:, np.concatenate(bins)-1])
    if cached_days is None:
        days = dense_days(SOURCE, MODES, orbit, first_day=1, stop_day=518)
    else:
        days = enumerate(np.load(cached_days, mmap_mode='r'), 1)
    pieces = []
    worst = 0.
    for day, aet in days:
        if day in witnesses:
            ref = witnesses[day]
            err = np.linalg.norm(aet-ref)/np.linalg.norm(ref)
            if not err < 1e-7:
                raise AssertionError((day, err))
            worst = max(worst, err)
        pieces.append(obs.project(aet, first_sample=day*N))
    if len(pieces) != 517 or obs.shape != (3, 60912):
        raise AssertionError('incomplete observation')
    data = np.hstack(pieces)
    np.testing.assert_allclose(data, b, atol=1e-8, rtol=1e-7)
    print('dense relative error', np.linalg.norm(data-b)/np.linalg.norm(b),
          'max tail time-domain relative error', worst)
    sparse, hybrid = (np.load(root/name) for name in ('sparse.npy', 'hybrid.npy'))
    cut = obs.offsets[510]
    np.testing.assert_array_equal(sparse[:, :cut], hybrid[:, :cut])
    for name, model in [('dense', data), ('sparse', sparse), ('hybrid', hybrid)]:
        result = score(obs.distance_moments(data, model))
        np.testing.assert_allclose(result, EXPECTED[name], atol=1e-6, rtol=0)
        np.testing.assert_allclose(obs.log_likelihood(data, model), result[0], atol=1e-10)
        print(name, result)
        if name == 'dense':
            continue
        failures = []
        for day, (lo, hi) in enumerate(zip(obs.offsets, obs.offsets[1:]), 1):
            d = data[:, lo:hi]
            r = model[:, lo:hi]-d
            moments = np.array([np.vdot(d, d).real, np.vdot(d, r).real, np.vdot(r, r).real])
            _, p99, shift = score(moments)
            if p99 >= .1 or abs(shift) >= .1:
                failures.append(day)
        np.testing.assert_array_equal(failures, [497, 515, 517] if name == 'sparse' else [497])
        print(name, 'failed days', failures)


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=check_archive.__doc__)
    parser.add_argument('archive', type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--orbit', type=Path)
    group.add_argument('--cached-days', type=Path)
    args = parser.parse_args()
    check_archive(args.archive, orbit=args.orbit, cached_days=args.cached_days)
