"""Prospective synthetic tests of the fixed all-mode final-week response."""
import argparse
from pathlib import Path
from time import perf_counter

import numpy as np

if __package__:
    from . import adaptive as runner
else:
    import adaptive as runner

KerrSource = runner.kerr.KerrSource
CASES = {
    101: KerrSource(1.6e6, 16., .93, 4.3, .12, 1.7, .9, 4.1, 1.3, 2.6, .6, 3.4),
    102: KerrSource(2.5e6, 40., .85, 4.35, .25, 3., 2.4, 1.5, 2.1, .8, 5.2, 1.2),
    103: KerrSource(1.e6, 10., .96, 4.6, .28, 2.4, 1.7, 3.8, .4, 4.4, 2.7, 5.7),
    104: KerrSource(4.e6, 12., .8, 6., .18, 1.9, .5, .7, 2.7, 5.1, 4.3, .9),
}


def candidate(root, obs, days):
    model = runner.load(root, obs, 'union', 7)
    ref = days[-7:].reshape(7, -1)
    errors = np.linalg.norm(model.tail.reshape(7, -1)-ref, axis=1)/np.linalg.norm(ref, axis=1)
    if not errors.max() < 1e-7:
        raise ValueError('tail/time-domain disagreement')
    return {'union': model}, float(errors.max())


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('number', type=int, choices=CASES)
    parser.add_argument('action', choices=('dense', 'union', 'tracks', 'cpu', 'gpu'))
    parser.add_argument('--orbit', type=Path)
    args = parser.parse_args()
    root = Path(f's{args.number}')
    source = CASES[args.number]
    start = perf_counter()
    if args.action in ('cpu', 'gpu'):
        runner.evaluate(root, args.action, build=candidate)
    elif args.action == 'tracks':
        runner.check_tracks(source, root)
    elif not args.orbit:
        parser.error('generation requires --orbit')
    elif args.action == 'dense':
        runner.dense(source, root, args.orbit, stop_limit=121)
    else:
        obs = runner.observation(root)
        model = runner.tf.prepare_tfwaves(source, runner.MODES, args.orbit, obs,
                                          dense_tail_days=7, all_modes=True)
        np.savez(root/'union.npz', arms=model.arms, transfer=model.transfer,
                 tail=model.tail, bins=np.concatenate(obs.bins), offsets=obs.offsets)
    print(args.action, 'seconds', perf_counter()-start)
