"""Dense 8.0.2 XPNR GPU development path. GPL-2.0-or-later.

Use setup.c for SpinTaylor evolution, calibrated knots, phase constants
and coprecessing seeds. No J modes arrive from the host. See the 8.0.2
LALSimIMRPhenomX_PNR_internals, _AntisymmetricWaveform and XPHM sources.
"""

from pathlib import Path
import subprocess
import numpy as np
import cupy as cp
import lal
import lalsimulation as ls
from RIFT.likelihood.gpu_waveform_xphm_hm import LMS, _column, _powers


# Store [lower, diagonal, upper, rhs] per interior knot. Each elimination
# step reads the old system only, so all rows can run concurrently.
_reduce = cp.RawKernel(
    r"""
extern "C" __global__ void eliminate(const double4 *a,double4 *out,int n,int stride) {
    int i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n)return;
    a+=blockIdx.y*n;
    double4 z=a[i];
    double4 r=make_double4(0,z.y,0,z.w);
    if(i>=stride) {
        double4 left=a[i-stride];
        double q=-z.x/left.y;
        r.x=q*left.x;
        r.y+=q*left.z;
        r.w+=q*left.w;
    }
    if(i+stride<n) {
        double4 right=a[i+stride];
        double q=-z.z/right.y;
        r.z=q*right.z;
        r.y+=q*right.x;
        r.w+=q*right.w;
    }
    out[blockIdx.y*n+i]=r;
}
""",
    "eliminate",
)


def cubic(x, y):
    """Natural cubic coefficients by parallel cyclic reduction."""
    h = cp.diff(x)
    slope = cp.diff(y, axis=-1) / h
    rhs = 3 * cp.diff(slope, axis=-1)
    n = x.size - 2
    rows = cp.empty((*rhs.shape, 4), dtype=cp.float64)
    rows[..., 0] = h[:-1]
    rows[..., 1] = 2 * (h[:-1] + h[1:])
    rows[..., 2] = h[1:]
    rows[..., 3] = rhs
    # Boundary coefficients multiply zero (natural end conditions).
    other = cp.empty_like(rows)
    stride = 1
    while stride < n:
        _reduce(
            ((n + 127) // 128, rhs.size // n),
            (128,),
            (rows, other, np.int32(n), np.int32(stride)),
        )
        rows, other = other, rows
        stride *= 2
    b = cp.zeros_like(y)
    b[..., 1:-1] = rows[..., 3] / rows[..., 1]
    return cp.stack(
        [
            y[..., :-1],
            slope - h * (2 * b[..., :-1] + b[..., 1:]) / 3,
            b[..., :-1],
            cp.diff(b, axis=-1) / (3 * h),
        ]
    )


def angles(x, a, b):
    ca, cb = cubic(x, cp.stack([a, b])).transpose(1, 0, 2)
    h = cp.diff(x)
    val = cp.zeros_like(h)
    for r, w in [(0, 7), (0.25, 32), (0.5, 12), (0.75, 32), (1, 7)]:
        d = h * r
        adot = ca[1] + d * (2 * ca[2] + 3 * d * ca[3])
        beta = cb[0] + d * (cb[1] + d * (cb[2] + d * cb[3]))
        val -= w * adot * cp.cos(beta)
    gamma = cp.r_[0.0, cp.cumsum(val * h / 90)]
    return cp.stack([ca, cb, cubic(x, gamma)]), gamma


def evaluate(x, coeff, f):
    i = cp.clip(cp.searchsorted(x, f) - 1, 0, x.size - 2)
    d = f - x[i]
    a, b, c, g = coeff[:, :, i].transpose(1, 0, 2)
    return a + d * (b + d * (c + d * g))


def mapped(mf, k, rd, params, inspiral):
    lo, hi, harmonic = params
    if inspiral:
        return 2 * mf / k
    if hi <= lo:
        raise ValueError("degenerate PNR map")
    start = 2 * lo / k
    end = hi - (harmonic - rd)
    return cp.where(
        mf <= lo,
        2 * mf / k,
        cp.where(
            mf > hi, mf - (harmonic - rd), start + (mf - lo) * (end - start) / (hi - lo)
        ),
    )


# In-place smoothing in LAL is recurrent, not a centered convolution.
_smooth = cp.RawKernel(
    r"""
extern "C" __global__ void smooth(double *v,int n) {
    for(int i=0;i<n-81;++i){
        double sum=0;
        for(int j=0;j<=80;++j)sum+=v[i+j];
        v[i+40]=sum/81.;
    }
}
""",
    "smooth",
)


def asymmetric(mf, rd, h, params, phi, alpha):
    slope, offset, late, phi_j, eta, delta, theta, chi = params
    v = cp.cbrt(cp.pi * cp.minimum(mf, rd))
    fit = 18.0387 + 15.4509 * eta + 55.1140 * theta - 203.6290 * eta * theta
    num = 21 * v**2 * (1 + delta) * chi * np.sin(theta)
    den = 2 * (
        42
        + 84 * cp.pi * v**3
        + v**2 * (55 * eta - 107)
        - 28 * v**3 * (1 + delta - eta) * chi * np.cos(theta)
    )
    ratio = num / den * (1 + fit * v**5)
    _smooth((1,), (1,), (ratio, np.int32(mf.size)))
    phase = phi_j + cp.where(
        mf < 0.85 * rd, phi / 2 + alpha + slope * mf + offset, phi + late
    )
    return cp.abs(h) * ratio * cp.exp(1j * phase)


def parameters(
    m1,
    m2,
    chi1,
    chi2,
    distance,
    phi_ref,
    inclination,
    f_min,
    f_ref,
    delta_f,
    n_freq,
):
    if (
        ls.__version__ != "7.0.1"
        or delta_f not in (0.125, 0.0625)
        or f_min != 20
        or f_ref != 20
        or (n_freq - 1) * delta_f != 2048
    ):
        raise ValueError("requires 8.0.2, 20 Hz reference/start, 4096 Hz, 8 or 16 s")
    args = np.asarray(
        [
            m1 * lal.MSUN_SI,
            m2 * lal.MSUN_SI,
            *chi1,
            *chi2,
            distance,
            phi_ref,
            inclination,
            delta_f,
        ],
        dtype=np.float64,
    )
    if (
        args.size != 12
        or not np.isfinite(args).all()
        or not (
            m1 > m2 > 0
            and distance > 0
            and 45 <= m1 + m2 <= 65
            and m1 / m2 <= 5
            and max(np.linalg.norm(chi1), np.linalg.norm(chi2)) < 1
        )
    ):
        raise ValueError("outside development range")
    return args


def prepare(
    m1,
    m2,
    chi1,
    chi2,
    distance,
    phi_ref,
    inclination,
    f_min,
    f_ref,
    delta_f,
    n_freq,
    *,
    cuda_evolution=False
):
    args = parameters(
        m1,
        m2,
        chi1,
        chi2,
        distance,
        phi_ref,
        inclination,
        f_min,
        f_ref,
        delta_f,
        n_freq,
    )
    name = "evolve802" if cuda_evolution else "setup802"
    raw = subprocess.run(
        [str(Path(__file__).with_name(name))],
        input=args.tobytes(),
        stdout=subprocess.PIPE,
        check=True,
        timeout=60,
    ).stdout
    return np.frombuffer(raw, dtype=np.float64)


def twist(packet, df, *, symmetric=False, verify=False):
    first = int(20 / df)
    mid = int(2048 / df)
    out = cp.zeros((21, 2 * mid), dtype=cp.complex128)
    data = cp.asarray(packet)
    pos = 0

    def take(size, device=False):
        nonlocal pos
        pos += size
        if pos > packet.size:
            raise ValueError("short setup output")
        return (data if device else packet)[pos - size : pos]

    for l in (2, 3, 4):
        for group in range(1, l + 1):
            n, nk, ms, rd, ao, eo, insp = take(7)
            n, nk = int(n), int(nk)
            if not (81 < n <= mid - first and 4 <= nk <= 1000000):
                raise ValueError("unexpected PNR grid")
            x, a, b, g = take(4 * nk, True).reshape(4, nk)
            coeff, gamma = angles(x, a, b)
            if verify:
                cp.testing.assert_allclose(gamma, g, rtol=0, atol=1e-9)
            mf = cp.arange(first, first + n) * (df * ms)
            for k in range(4 if l == 4 else l - 1, l + 1):
                quad = l == 2 and k == 2
                if quad:
                    params = take(8)
                    phi, alpha = take(2 * n, True).reshape(2, n)
                mapping = take(3)
                # Packet fields are only 8-byte aligned. Realign before complex reads.
                h = take(2 * n, True).copy().view(cp.complex128)
                f = (mf if quad else mapped(mf, k, rd, mapping, insp)) / ms
                if bool(cp.any((f < x[0]) | (f > x[-1]))):
                    raise ValueError("outside PNR knots")
                al, be, ga = evaluate(x, coeff, f)
                phase = cp.exp(1j * k * (ga + eo))
                corr = (
                    asymmetric(mf, rd, h, params, phi, alpha)
                    if quad and not symmetric
                    else 0.0
                )
                c = _powers(cp.abs(cp.cos(be / 2)))
                s = _powers(cp.abs(cp.sin(be / 2)))
                for m in (-1, 0, 1) if group == 1 else (-group, group):
                    row = out[LMS.index((l, m))]
                    rot = cp.exp(-1j * m * (al - ao))
                    row[mid + first : mid + first + n] += (
                        (h + corr) * phase * rot * _column(l, m, -k, c, s)
                    )
                    row[mid - first - n + 1 : mid - first + 1] += (
                        ((-1) ** l)
                        * (phase * (h - corr)).conj()
                        * rot
                        * _column(l, m, k, c, s)
                    )[::-1]
    if pos != packet.size or not bool(cp.isfinite(out).all()):
        raise ValueError("invalid XPNR data")
    return out
