"""Gaussian marginalization for affine FD template responses at fixed phase.

For the RIFT exponential phase spline this is a tangent approximation.
See Alvey et al. (arXiv:2612.28780, App. B) for the related expansion
after phase marginalization. Here the sampled phase stays in the waveform.
"""
import numpy as np
from scipy.interpolate import CubicSpline


def response_basis(prior, T_segment, dT, fmin, fmax):
    """Turn generate_realizations.node_prior into packed [median, derivatives].

    Each derivative includes one prior standard deviation. The coefficient
    multiplying it is a real independent unit normal. Use the same band
    limits as node_prior and apply to packed data without conjugation.
    """
    nodes = prior["node_log_f"]
    amp, phase = np.split(prior["mean"], 2)
    sigma = np.asarray(prior["sigma"])
    if (sigma.shape != (2 * len(nodes),) or np.any(sigma < 0)
            or not np.all(np.isfinite(sigma)) or not np.all(np.isfinite(prior["mean"]))):
        raise ValueError("expected finite node means and nonnegative widths")
    n = int(T_segment / dT)
    f = (n / 2 - np.arange(n)) / T_segment
    band = (abs(f) >= fmin) & (abs(f) <= fmax)
    S = CubicSpline(nodes, np.eye(len(nodes)))(np.log10(abs(f[band])))
    sign = np.sign(f[band])
    rot = np.exp(1j * sign * (S @ phase))
    median = rot * (S @ amp)
    result = np.zeros((n, 1 + len(sigma)), dtype=complex)
    result[:, 0] = 1
    result[band, 0] = median
    result[band, 1:] = np.column_stack((rot[:, None] * S,
                                       (1j * sign * median)[:, None] * S)) * sigma
    return result


def gram_weight_blocks(response, weights):
    """Upper triangle of Re(C_i* C_j)/PSD for the U and V contractions."""
    n = response.shape[1]
    pairs = list(zip(*np.triu_indices(n)))
    # Do not retain a full frequency grid for every pair on long segments.
    size = max(1, (32 << 20) // weights.nbytes)
    for start in range(0, len(pairs), size):
        block = pairs[start:start+size]
        count = len(block)
        w = np.empty((count, len(weights)))
        for k, (i, j) in enumerate(block):
            w[k] = weights * (response[:, i].conj() * response[:, j]).real
        yield dict(weights2side=w, alpha=np.eye(count), rank=count, n_cal=count)


def marginal(q, upper, correction=None, projection=None, draw_rng=None):
    """q[point, basis, time], upper[triangular pair, point] in physical units.

    With H the template Gram matrix, the linear score is q_i - H_i0
    and the posterior precision is I + H_ij for i,j > 0. Solve for all
    arrival times with one Cholesky factor per point. With draw_rng, pass
    only the selected bin of each row and return one standardized draw.
    """
    points, n, _ = q.shape
    i, j = np.triu_indices(n)
    H = np.empty((points, n, n))
    H[:, i, j] = H[:, j, i] = upper.T
    L = np.linalg.cholesky(H[:, 1:, 1:] + np.eye(n - 1))
    score = q[:, 1:] - H[:, 1:, :1]
    y = np.linalg.solve(L, score)
    if draw_rng is not None:
        if q.shape[-1] != 1:
            raise ValueError("posterior draws require one selected time per row")
        if correction is None or correction.linear:
            rhs = y + draw_rng.standard_normal(y.shape)
            return np.linalg.solve(L.swapaxes(1, 2), rhs)[..., 0]
        k = (n-1)//2
        return correction.apply(L, y, H[:, k+1:, k+1:], *projection, draw_rng=draw_rng)
    penalty = np.log(L.diagonal(axis1=1, axis2=2)).sum(axis=1)
    value = (q[:, 0] - 0.5 * H[:, 0, :1] - penalty[:, None]
            + 0.5 * np.einsum("bit,bit->bt", y, y))
    if correction is not None:
        k = (n-1)//2
        value += correction.apply(L, y, H[:, k+1:, k+1:], *projection)
    return value


class ExponentialCorrection:
    """Conditional importance correction for one detector and intrinsic point.

    Use a fixed bank of standard normals for repeatable likelihood and time
    export calls. Each point and time transports that bank through its own
    posterior. Draws must be independent between detectors.
    """

    def __init__(self, prior, T_segment, dT, fmin, fmax, draws, rng):
        if draws < 2:
            raise ValueError("need at least two conditional draws")
        n = int(T_segment / dT)
        f = (n / 2 - np.arange(n)) / T_segment
        self.band = (abs(f) >= fmin) & (abs(f) <= fmax)
        self.omega = -2j * np.pi * f[self.band] * dT
        nodes = prior["node_log_f"]
        S = CubicSpline(nodes, np.eye(len(nodes)))(np.log10(abs(f[self.band])))
        self.phase = S * np.sign(f[self.band, None]) * prior["sigma"][len(nodes):]
        # Stratified defensive mixture. The full phase response is periodic
        # and bounded, while the tangent posterior can have much thinner tails.
        self.n_prior = max(1, draws // 8)
        self.linear = not np.any(self.phase)
        self.normals = rng.standard_normal((2 * len(nodes), draws))
        self.reset_statistics()

    def reset_statistics(self):
        self.min_ess = float(self.normals.shape[1])
        self.max_abs_change = 0.
        self.evaluations = 0

    def bind(self, basis, modes, data, ip, shift, window):
        """Retain only the in-band integrands for the nonlinear remainder."""
        if basis.shape != (len(self.band), 1 + self.normals.shape[0]):
            raise ValueError("conditional draw dimension does not match response basis")
        k = self.normals.shape[0] // 2
        if not np.allclose(basis[self.band, k+1:], 1j * self.phase * basis[self.band, :1],
                           atol=1e-14, rtol=1e-12):
            raise ValueError("conditional phase prior differs from the tangent basis")
        self.shift, self.window = shift, window
        self.amplitude = basis[self.band, :k+1]
        common = 2 * data.deltaF * data.data.data[self.band] * ip.weights2side[self.band]
        self.spectra = {lm: h.data.data[self.band].conj() * common for lm, h in modes.items()}

    def apply(self, L, y, phase_gram, coefficients, modes, starts, draw_rng=None):
        """Evaluate the correction or resample the same weighted bank at a chosen time."""
        from scipy.special import logsumexp
        result = np.empty((len(starts), y.shape[-1]))
        if self.linear:
            self.evaluations += result.size
            return np.zeros_like(result)
        spectra = np.stack([self.spectra[tuple(lm)] for lm in modes])
        k = self.normals.shape[0] // 2
        if draw_rng is not None:
            result = np.empty((len(starts), 2*k))
        fraction = self.n_prior / self.normals.shape[1]
        for e, start in enumerate(starts):
            projection = coefficients[e] @ spectra
            has_data = np.any(projection)
            # M = LL^T and y = L^-1 g. Thus z = L^-T (y + normal).
            solved = np.linalg.solve(L[e].T, np.column_stack((y[e], self.normals)))
            logdet = np.log(L[e].diagonal()).sum()
            for t in range(y.shape[-1]):
                z = solved[:, t:t+1] + solved[:, y.shape[-1]:]
                z[:, :self.n_prior] = self.normals[:, :self.n_prior]
                # Balance heuristic: q(z)/[(1-f) q(z) + f prior(z)].
                # q is the normalized conditional tangent posterior.
                centered = L[e].T @ z - y[e, :, t:t+1]
                log_q_over_prior = logdet + .5 * ((z*z).sum(0) - (centered*centered).sum(0))
                p = z[k:]
                # Exact squared response is amplitude squared. The tangent
                # norm has one additional phase-only quadratic term.
                diff = .5 * np.einsum('id,ij,jd->d', p, phase_gram[e], p)
                if 0 <= start+t < self.window and has_data:
                    cross = projection * np.exp(self.omega * (self.shift + start + t))
                    # Bound temporary frequency x draw matrices.
                    block = max(1, (1 << 18) // p.shape[1])
                    for i in range(0, len(cross), block):
                        sl = slice(i, i+block)
                        angle = self.phase[sl] @ p
                        da = self.amplitude[sl, 1:] @ z[:k]
                        delta = np.expm1(1j * angle)
                        rem = self.amplitude[sl, :1] * (delta - 1j * angle) + da * delta
                        diff += (cross[sl] @ rem).real
                diff -= np.logaddexp(np.log1p(-fraction), np.log(fraction) - log_q_over_prior)
                if not np.isfinite(diff).all():
                    raise FloatingPointError("nonfinite calibration importance ratio")
                norm = logsumexp(diff)
                if draw_rng is not None:
                    weights = np.exp(diff - norm)
                    result[e] = z[:, draw_rng.choice(diff.size, p=weights/weights.sum())]
                    continue
                result[e, t] = norm - np.log(diff.size)
                ess = 1 / np.sum(np.exp(diff - norm)**2)
                self.min_ess = min(self.min_ess, ess)
                self.max_abs_change = max(self.max_abs_change, abs(result[e, t]))
                self.evaluations += 1
        return result

def physical_nodes(draws, prior):
    """Convert standardized detector draws to template-response spline nodes."""
    z = np.concatenate([draws[ifo] for ifo in prior["dets"]], axis=1)
    if z.shape[1] != len(prior["prior_mean"]) or not np.isfinite(z).all():
        raise ValueError("invalid calibration posterior draws")
    return prior["prior_mean"] + prior["prior_sigma"] * z


def store_nodes(samples, nodes, detectors, count):
    """Append template amplitude and phase columns in the legacy schema."""
    for i, det in enumerate(detectors):
        start = 2 * i * count
        for k in range(count):
            samples[f"cal_{det}_amp_{k}"] = nodes[:, start+k]
            samples[f"cal_{det}_phase_{k}"] = nodes[:, start+count+k]


def write_samples(prefix, samples, nrows, detectors, count, event):
    """Keep the full, row-aligned calibration sibling shared by all modes."""
    keys = sorted(k for k in samples if isinstance(k, str) and np.ndim(samples[k]) == 1
                  and np.size(samples[k]) == nrows)
    matrix = np.column_stack([np.asarray(samples[k], dtype=float) for k in keys])
    filename = f"{prefix}_{event}_cal.dat"
    np.savetxt(filename, matrix, header=" ".join(keys))
    print(f" Calibration posterior (full fair draws + cal nodes) -> {filename} ; "
          f"{nrows} samples x {len(keys)} cols ({2*count*len(detectors)} cal cols over {detectors})")
