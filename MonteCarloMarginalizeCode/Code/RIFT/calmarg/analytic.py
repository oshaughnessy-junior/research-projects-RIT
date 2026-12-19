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


def gram_weights(response, weights):
    """Upper triangle of Re(C_i* C_j)/PSD for the U and V contractions."""
    n = response.shape[1]
    count = n * (n + 1) // 2
    w = np.empty((count, len(weights)))
    for k, (i, j) in enumerate(zip(*np.triu_indices(n))):
        w[k] = weights * (response[:, i].conj() * response[:, j]).real
    return dict(weights2side=w, alpha=np.eye(count), rank=count, n_cal=count)


def marginal(q, upper):
    """q[point, basis, time], upper[triangular pair, point] in physical units.

    With H the template Gram matrix, the linear score is q_i - H_i0
    and the posterior precision is I + H_ij for i,j > 0. Solve for all
    arrival times with one Cholesky factor per point.
    """
    points, n, _ = q.shape
    i, j = np.triu_indices(n)
    H = np.empty((points, n, n))
    H[:, i, j] = H[:, j, i] = upper.T
    L = np.linalg.cholesky(H[:, 1:, 1:] + np.eye(n - 1))
    score = q[:, 1:] - H[:, 1:, :1]
    y = np.linalg.solve(L, score)
    penalty = np.log(L.diagonal(axis1=1, axis2=2)).sum(axis=1)
    return (q[:, 0] - 0.5 * H[:, 0, :1] - penalty[:, None]
            + 0.5 * np.einsum("bit,bit->bt", y, y))
