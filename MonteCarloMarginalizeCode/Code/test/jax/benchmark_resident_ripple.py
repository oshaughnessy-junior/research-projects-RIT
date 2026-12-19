"""Standalone XPHM GPU experiment. Run in a fresh process, never during concurrent traces."""

import argparse
import copy
import os
import subprocess
import threading
import time

start = time.perf_counter()
from scipy.special import logsumexp
from scipy.stats import qmc
from unittest.mock import patch
from RIFT.likelihood import factored_likelihood as fl
from RIFT.likelihood.jax_ile import core
from RIFT import lalsimutils as lsu
import numpy as np
import lal, lalsimulation as ls
import jax, jax.numpy as jnp
from RIFT.likelihood.jax_ile import ripple_modes as rm
from RIFT.likelihood import gpu_precompute as gp


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--seconds", type=int, choices=[8, 16], default=8)
parser.add_argument("--batch", type=int, default=12)
parser.add_argument(
    "--dense-reference",
    action="store_true",
    help="Separately gate against LAL without multibanding, retaining native injections and reporting native residuals",
)
opts = parser.parse_args()
count = opts.batch
if (
    count < 3
    or not jax.config.x64_enabled
    or jax.default_backend() != "gpu"
    or not __debug__
):
    raise RuntimeError("Need batch >=3, GPU, x64 and assertions")
peak = [0]


def sample(proc):
    for line in proc.stdout:
        fields = line.strip().split(", ")
        if len(fields) == 2 and fields[0] == str(os.getpid()) and fields[1].isdigit():
            peak[0] = max(peak[0], int(fields[1]))


N = 4096 * opts.seconds
df = 1 / opts.seconds
f = (np.arange(N) - N // 2) * df
band = (abs(f) >= 20) & (abs(f) < 800)
w = np.zeros(N)
w[band] = [1 / ls.SimNoisePSDaLIGOZeroDetHighPower(abs(x)) for x in f[band]]
a = rm.RippleXPHMModes(f, 20.0, 800.0 - df, 20.0, l_max=4, dist_mpc=400.0)
assert jax.config.x64_enabled
points = [
    (30.0, 20.0, [0.4, 0.1, 0.2], [0.0, 0.1, -0.1]),
    (40.0, 20.0, [0.2, 0.0, 0.3], [0.0, 0.05, -0.2]),
    (48.0, 12.0, [0.35, -0.12, -0.3], [0.1, 0.2, 0.4]),
]


@jax.jit
def extract(m1, m2, c1, c2):
    # Observe the exact angle used by the unmodified rotation, at trace time.
    rot = a._X.apply_polarization_rotation
    seen = []

    def trace(z, hp, hc):
        seen.append(z)
        return rot(z, hp, hc)

    a._X.apply_polarization_rotation = trace
    try:
        h = a._modes(m1, m2, c1, c2)
    finally:
        a._X.apply_polarization_rotation = rot
    return h, seen[0]


gen = jax.jit(jax.vmap(extract))


def points_for(rep):
    rng = np.random.default_rng(901 + rep)
    return [
        (m + (rng.uniform(-1, 1) if i >= 3 else 0), n, c, b)
        for i in range(count)
        for m, n, c, b in [points[i % 3]]
    ]


def generate(pts):
    return gen(*[jnp.asarray(np.array(x)) for x in zip(*pts)])


clock = time.perf_counter


def main():
    print("setup", opts, jax.devices()[0].device_kind, jax.__version__, clock() - start)
    t = clock()
    h, z = jax.block_until_ready(generate(points_for(0)))
    print("cold-generation", h.shape, clock() - t)
    run(h, z)


def params(p):
    P = lsu.ChooseWaveformParams()
    P.m1, P.m2 = p[0] * lal.MSUN_SI, p[1] * lal.MSUN_SI
    P.s1x, P.s1y, P.s1z = p[2]
    P.s2x, P.s2y, P.s2z = p[3]
    P.phiref, P.incl, P.dist = 0.2, 0.3, 400e6 * lal.PC_SI
    P.fmin, P.fref, P.deltaF, P.deltaT = 25.0, 20.0, df, 1 / (N * df)
    P.approx = ls.IMRPhenomXPHM
    return P


def reference(p):
    P = params(p)
    get = lsu.SphHarmFrequencySeries_to_dict

    def feed(obj, lmax):
        out = get(obj, lmax)
        assert set(out) == set(a.lms)
        for key in a.lms:
            x = out[key].data.data
            x[:-1][~band] = 0
            x[-1] = 0
        return out

    with patch.object(lsu, "SphHarmFrequencySeries_to_dict", side_effect=feed) as hook:
        H, C = lsu.std_and_conj_hlmoff(P, 4, fd_L_frame=True, fd_standoff_factor=0.8)
        assert hook.call_count == 1
        return [np.stack([D[k].data.data for k in a.lms]) for D in (H, C)]


w[abs(f) < 25] = 0

clock = time.perf_counter
detectors = ["H1", "L1"]
dt = 1 / (N * df)
tref = 1126259462.0
times = np.arange(-128, 129) * dt
mpc = 1e6 * lal.PC_SI
assert fl.distMpcRef == 1000
nl = fl.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop
print(
    "path",
    nl.__name__,
    jax.devices(),
    jax.devices()[0].device_kind,
    "setup",
    clock() - start,
)
inj = np.array([1.0, 0.2, 0.7, 0.9, 0.4])


def inject(h):
    ra, dec, psi, inc, phase = inj
    y = np.array(
        [lal.SpinWeightedSphericalHarmonic(inc, -phase, -2, *key) for key in a.lms]
    )
    ht = np.fft.ifft(np.fft.ifftshift(y @ h))
    D = {}
    for det in detectors:
        F = fl.ComplexAntennaFactor(det, ra, dec, psi, tref)
        delay = lal.TimeDelayFromEarthCenter(
            ls.DetectorPrefixToLALDetector(det).location, ra, dec, lal.LIGOTimeGPS(tref)
        )
        D[det] = fractional((F * ht).real, delay)
    rho = np.sqrt(sum(2 * df * np.sum(abs(x) ** 2 * w) for x in D.values()))
    return {d: x * 20 / rho for d, x in D.items()}, 400 * rho / 20


def rows(d, seed=None):
    u = qmc.Sobol(
        6, scramble=True, seed=seed if seed is not None else 410
    ).random_base2(9 if seed is not None else 6)
    x, y, z, v, b, r = u.T
    out = np.column_stack(
        [
            2 * np.pi * x,
            np.arcsin(2 * y - 1),
            np.pi * z,
            np.arccos(2 * v - 1),
            2 * np.pi * b,
            d * (0.75**3 + r * (1.6**3 - 0.75**3)) ** (1 / 3),
        ]
    )
    if seed is None:
        special = np.tile(np.r_[inj, d], (5, 1))
        special[1:, 2] = [0.0, np.pi / 4, np.pi / 2, np.pi * 0.99]
        out = np.vstack([special, out])
    return out


def fractional(x, delay):
    y = np.fft.rfft(x) * np.exp(-2j * np.pi * np.fft.rfftfreq(len(x), dt) * delay)
    y[-1] = 0
    return np.fft.fftshift(np.fft.fft(np.fft.irfft(y)))


def prepare(H, C, D):
    Q, U, V = {}, {}, {}
    for det in detectors:
        q, u, v = gp.compound_precompute_arrays(
            0.4 * H[None], 0.4 * C[None], D[det], w, df, dt, N - 256, 512, backend=np
        )
        Q[det], U[det], V[det] = q[0], u[0, 0], v[0, 0]
    return Q, U, V


calls = 0


def evaluate(pack, r, raw, stencil):
    global calls
    P = lsu.ChooseWaveformParams()
    P.tref = tref
    P.deltaT = dt
    P.radec = True
    P.phi, P.theta, psi, P.incl, P.phiref, d = r.T
    P.psi = psi
    P.dist = d * mpc
    calls += 1
    result = nl(
        times,
        P,
        {det: np.array(a.lms) for det in detectors},
        *pack,
        {det: tref - 256 * dt for det in detectors},
        Lmax=4,
        xpy=np,
        time_interp=stencil,
        return_lnLt=raw
    )
    assert np.isfinite(result).all() and result.shape == (
        (len(r), 257) if raw else (len(r),)
    ), result.shape
    return result


def err(x, y):
    return np.max(abs(x - y))


def setup(p):
    P = params(p)
    alpha, beta, gamma = lsu.extract_JL_angles(P, return_inverse=True)
    rot = np.array(
        [
            [
                (
                    lal.WignerDMatrix(l, m, mm, -gamma - np.pi / 2, -beta, -alpha)
                    if ll == l
                    else 0j
                )
                for ll, mm in a.lms
            ]
            for l, m in a.lms
        ]
    )
    n = max(int(0.01 * N), int(1 / (25 * dt)))
    s = ls.SimInspiralFinalBlackHoleSpinBound(P.s1z, P.s2z)
    bound = ls.SimInspiralMergeTimeBound(P.m1, P.m2) + ls.SimInspiralRingdownTimeBound(
        P.m1 + P.m2, s
    )
    i = min(N - n, int(0.9 * N) + int((bound + 3 / 25) / dt))
    win = np.ones(N)
    win[:n] = 0.5 - 0.5 * np.cos(np.pi * np.arange(n) / n)
    win[i : i + n] = win[:n][::-1]
    win[i + n :] = 0
    return rot, win


hp = (
    np.where(abs(f) < 25, 0.5 + 0.5 * np.cos(np.pi * (abs(f) / 25 - 1) / 0.2), 1.0)
    * band
)


def condition(h, win):
    # Global sign flip cancels extra pi/2 polarization. Common tapers commute with R.
    y = jnp.fft.ifft(jnp.fft.ifftshift(h * hp, axes=-1), axis=-1)
    y = jnp.roll(y, -int(N * (1 - 0.9)), axis=-1) * win

    return jnp.fft.fftshift(jnp.fft.fft(y, axis=-1), axes=-1)


def post(late):
    def one(h, z, R, win, D, W):
        H = condition(h, win)
        rotation = R * (0.4 * jnp.exp(-2j * z))
        if late:
            return jax.vmap(
                lambda data: rm.reduce_rotated_qvu(
                    H, rotation, data, W, df, N - 256, 512, 800 * opts.seconds - 1
                )
            )(D)
        return jax.vmap(
            lambda data: rm.reduce_qvu(
                (R @ H) * jnp.exp(-2j * z) * 0.4, data, W, df, N - 256, 512
            )
        )(D)

    return jax.jit(jax.vmap(one, in_axes=(0, 0, 0, 0, 0, None)))


def unpack(res, i):
    return tuple(
        {det: (x[i, j].T if k == 0 else x[i, j]) for j, det in enumerate(detectors)}
        for k, x in enumerate(res)
    )


def joint(x):
    return logsumexp(x) - np.log(len(x)) - np.log(times[-1] - times[0])


def likelihood(template, stencil):
    def one(q, u, v, r, raw):
        obj = copy.copy(template)
        obj.detectors = {
            d: dict(template.detectors[d], Q=q[j], U=u[j], V=v[j])
            for j, d in enumerate(detectors)
        }
        return core.fused_log_likelihood(
            obj, *r.T, interp=stencil, time_quad="simpson", return_lnLt=raw
        )

    def make(raw, final):
        def call(q, u, v, r):
            L = jax.vmap(lambda *p: one(*p, raw))(q, u, v, r)
            if not final:
                return L
            return jax.scipy.special.logsumexp(L, axis=1) - jnp.log(
                L.shape[1] * (times[-1] - times[0])
            )

        return jax.jit(call)

    return make(True, False), make(False, False), make(False, True)


def dense_reference(p):
    choose = ls.SimInspiralChooseFDModes

    def dense(*args):
        options = args[-2] if args[-2] is not None else lal.CreateDict()
        ls.SimInspiralWaveformParamsInsertPhenomXHMThresholdMband(options, 0.0)
        ls.SimInspiralWaveformParamsInsertPhenomXPHMThresholdMband(options, 0.0)
        return choose(*args[:-2], options, args[-1])

    with patch.object(ls, "SimInspiralChooseFDModes", side_effect=dense) as hook:
        result = reference(p)
        assert hook.call_count == 1
        return result


def run(h, z):
    dense_refs = []
    refs = []
    signals = []
    draws = []
    fixed_rows = []
    assert not np.any(w[~band])
    t = clock()
    for p in points:
        H, C = reference(p)
        D, d = inject(H)
        signals.append(np.array(list(D.values())))
        refs.append(prepare(H, C, D))
        if opts.dense_reference:
            dense_refs.append(prepare(*dense_reference(p), D))
        fixed_rows.append(rows(d))
        draws.append(rows(d, 411))
    template = core.build_likelihood_data(
        {
            d: dict(
                lms=a.lms,
                rholmArray=refs[0][0][d],
                U=refs[0][1][d],
                V=refs[0][2][d],
                epoch=tref - 256 * dt,
            )
            for d in detectors
        },
        dt,
        tref,
        times,
    )

    print("references", clock() - t)

    def inputs(pts):
        R, win = map(np.asarray, zip(*map(setup, pts)))
        D = np.stack([signals[i % 3] for i in range(count)])
        M = np.stack([draws[i % 3] for i in range(count)])
        return R, win, D, w, M

    F = np.stack([fixed_rows[i % 3] for i in range(count)])
    *args, M = inputs(points_for(0))
    routes = {"dense": post(False), "late": post(True)}
    pilot = {}
    for name, fn in routes.items():
        t = clock()
        pilot[name] = jax.block_until_ready(fn(h, z, *args))
        print("cold-post", name, clock() - t)
    base = jax.device_get(pilot["dense"])
    trial = jax.device_get(pilot["late"])
    for x, y in zip(base, trial):
        rel = np.linalg.norm(x - y, axis=(-2, -1)) / np.linalg.norm(x, axis=(-2, -1))
        print("relative", rel.max())
        assert rel.max() < 1e-10
    calls_by_stencil = {}
    for stencil in ["sinc", "cubic"]:
        fixed, marg, full = likelihood(template, stencil)
        calls_by_stencil[stencil] = full
        t = clock()
        gx = np.asarray(fixed(*pilot["late"], F))
        gy = np.asarray(marg(*pilot["late"], M))
        gz = np.asarray(full(*pilot["late"], M))
        print("cold-likelihood", stencil, clock() - t)

        def errors(pack, i):
            x = evaluate(pack, F[i], True, stencil)
            y = evaluate(pack, M[i], False, stencil)
            return np.array([err(x, gx[i]), err(y, gy[i]), abs(joint(y) - gz[i])])

        cpu = np.stack([errors(unpack(base, i), i) for i in range(count)])
        anchors = np.stack([errors(ref, i) for i, ref in enumerate(refs)])
        print("cpu", stencil, *cpu.max(0))
        print("lal", stencil, *anchors.max(0))
        assert np.isfinite(anchors).all()
        target = anchors
        if opts.dense_reference:
            target = np.stack([errors(ref, i) for i, ref in enumerate(dense_refs)])
            print("dense-lal", stencil, *target.max(0))
            for i in range(3):
                print("anchor", stencil, i, *anchors[i], *target[i])
        assert cpu.max() < 1e-7 and np.all(target.max(0) < [0.05, 0.05, 0.01])
    print("gate-pass", calls, clock() - start)
    del pilot, h, z
    for rep in range(7):
        pts = points_for(rep + 1)
        for stencil, full in calls_by_stencil.items():
            outputs = []
            for name in list(routes)[:: (-1) ** rep]:
                t = clock()
                *args, M = inputs(pts)
                t1 = clock()
                modes = jax.block_until_ready(generate(pts))
                t2 = clock()
                res = jax.block_until_ready(routes[name](*modes, *args))
                t3 = clock()
                out = np.asarray(full(*res, M))
                end = clock()
                print(
                    "bench",
                    rep,
                    stencil,
                    name,
                    t1 - t,
                    t2 - t1,
                    t3 - t2,
                    end - t3,
                    end - t,
                )
                outputs.append(out)
                del modes, res
            delta = err(*outputs)
            print("delta", rep, stencil, delta)
            assert delta < 1e-7
    print("done", calls, clock() - start)


if __name__ == "__main__":
    with subprocess.Popen(
        [
            "nvidia-smi",
            "--query-compute-apps=pid,used_memory",
            "--format=csv,noheader,nounits",
            "-lms",
            "100",
        ],
        stdout=subprocess.PIPE,
        text=True,
    ) as proc:
        worker = threading.Thread(target=sample, args=(proc,), daemon=True)
        worker.start()
        try:
            main()
        finally:
            proc.terminate()
            worker.join(timeout=2)
            print(
                "peak-MiB",
                peak[0],
                "allocator-peak-bytes",
                jax.devices()[0].memory_stats().get("peak_bytes_in_use"),
            )
