"""Prior, coordinates and reported parameters of a ledger run.

Supported quasi-circular binary priors are uniform in (m1, m2) inside a chirp-mass and
symmetric-mass-ratio box, with one of five spin priors (`SPIN_PRIORS`):

- `precessing` (default): isotropic spins uniform in magnitude on [0, chi_max]
- `precessing-volumetric`: uniform in the 3-D spin balls |s_i| <= chi_max (normalised on the ball)
- `aligned-uniform`: aligned spins s1z, s2z uniform on [-chi_max, chi_max]
- `aligned-zprior`: aligned spins with p(sz) = ln(chi_max / |sz|) / (2 chi_max)
- `aligned-volumetric`: aligned spins with p(sz) = 3/(4 chi_max) * (1 - (sz / chi_max)^2)

An intrinsic point is 8 numbers in two blocks:

    block A   mc, delta = (m1 - m2)/(m1 + m2), s1z, s2z
    block B   s1p, phi1, s2p, phi2      (in-plane spin magnitude and azimuth; zero for aligned)

In these coordinates the prior factorises (`p(mc, delta) = mc (1 - delta^2)^(-6/5) / norm`),
and for precessing priors `draw_B` samples (s_perp, phi) conditionally given sz so block B
cancels in importance weights.  With a tidal prior, lambda1 and lambda2 are uniform and
independent, and by default both are in block B.

With `tidal_block` "lambda_tilde" block A has a fifth coordinate, lambda_tilde = w1 lambda1 +
w2 lambda2 with w1, w2 > 0 functions of delta (tidal_weights).  Its prior given delta is the density of a
sum of two uniforms, of widths a1 = w1 (hi1 - lo1) and a2 = w2 (hi2 - lo2): with t the distance
of lambda_tilde above its smallest value,

    p(lambda_tilde | delta) = min(t, a1, a2, a1 + a2 - t) / (a1 a2),

or uniform when one width is zero.  Block B then holds the position on the segment of constant
lambda_tilde inside the prior rectangle, on which the prior is uniform.

With `eccentric_block` "adaptive", eccentricity stays in block B (with `meanPerAno` still on its
uniform prior) and fitted proposals replace the eccentricity prior with a bounded 1-D defensive
mixture on `[e_min, e_max]` (in `e` for uniform, in `ln e` for log_uniform).

With `inplane_block` "adaptive" the four in-plane spin components join block A as Cartesian
columns s1x, s1y, s2x, s2y, and block B is empty (inplane.py).  For precessing priors without
tides or eccentricity.  "adaptive-azimuth" is the same for a likelihood already averaged over the common
azimuth of both in-plane spins about L (engine setting joint_azimuth): block A has seven columns, with s1p the
size of the primary's in-plane spin and (s2x, s2y) the secondary's along and across it, that is its size and
the azimuth between the two.  For p8 the prior density of the eight Cartesian numbers, which does not depend on
the common azimuth, the seven have

    p7 = 2 pi s1p p8(..., s1p, 0, s2x, s2y).

A grid row of such a point has the primary's in-plane spin along +x: a1y = 0.

Grid rows are `m1 m2 a1x a1y a1z a2x a2y a2z`,
masses in solar masses, as in a hyperpipeline grid.
"""
import numpy as np
from scipy import integrate

GRID_COLUMNS = ("m1", "m2", "a1x", "a1y", "a1z", "a2x", "a2y", "a2z")
ECC_COLUMNS = ("eccentricity",)
ECC_MPA_COLUMNS = ("eccentricity", "meanPerAno")
ECC_PRIORS = ("uniform", "log_uniform")
INPLANE_BLOCKS = ("prior", "adaptive", "adaptive-azimuth")      # in-plane spins from the prior; adapted; adapted less their common azimuth
INPLANE_COLUMNS = {"adaptive": ("s1x", "s1y", "s2x", "s2y"), "adaptive-azimuth": ("s1p", "s2x", "s2y")}
ECCENTRIC_BLOCKS = ("prior", "adaptive")      # whether eccentricity is drawn from the prior or adapted
TIDAL_COLUMNS = ("lambda1", "lambda2")
TIDAL_GRID_COLUMNS = GRID_COLUMNS + TIDAL_COLUMNS
PARAMS = ("mc", "q", "chi_eff", "chi_p")
TIDAL_PARAMS = ("lambda_tilde", "delta_lambda_tilde")
ECC_PARAMS = ("eccentricity",)
A_DIM = 4                                     # of block A without a tidal coordinate
REFLECT = np.array([1.0, -1.0, 1.0, 1.0])     # the fold in delta
A_COLUMNS = ("mc", "delta", "s1z", "s2z")
TIDAL_BLOCKS = ("prior", "lambda_tilde")      # what block A learns of the tides
SPIN_PRIORS = (
    "precessing",               # isotropic, uniform spin magnitude on [0, chi_max]
    "precessing-volumetric",    # uniform in the 3-D spin ball |s_i| <= chi_max
    "aligned-uniform",          # aligned spins s1z, s2z uniform on [-chi_max, chi_max]
    "aligned-zprior",           # aligned spins with p(sz) = ln(chi_max / |sz|) / (2 chi_max)
    "aligned-volumetric",       # aligned spins with p(sz) = 3/(4 chi_max) * (1 - (sz/chi_max)^2)
)


def _validate_tidal_range(name, rng):
    if len(rng) != 2:
        raise ValueError("bad %s range %r (expected [low, high])" % (name, rng))
    lo, hi = float(rng[0]), float(rng[1])
    if not (np.isfinite(lo) and np.isfinite(hi) and 0.0 <= lo <= hi):
        raise ValueError("bad %s range %r" % (name, rng))
    return (lo, hi)


def _validate_ecc_range(rng, ecc_prior):
    if len(rng) != 2:
        raise ValueError("bad ecc_range %r (expected [low, high])" % (rng,))
    lo, hi = float(rng[0]), float(rng[1])
    if ecc_prior == "log_uniform":
        if not (np.isfinite(lo) and np.isfinite(hi) and 0.0 < lo < hi < 1.0):
            raise ValueError("log_uniform eccentricity prior requires 0 < ecc_min < ecc_max < 1, got %r" % (rng,))
    else:
        if not (np.isfinite(lo) and np.isfinite(hi) and 0.0 <= lo <= hi < 1.0):
            raise ValueError("bad ecc_range %r (expected 0 <= low <= high < 1)" % (rng,))
    return (lo, hi)


class Box:
    """The prior box.  All densities are functions of block A."""

    def __init__(self, mc_range, eta_range, chi_max, lambda1_range=None, lambda2_range=None,
                 tidal_block="prior", spin_prior="precessing",
                 ecc_range=None, ecc_prior="uniform", use_mean_per_ano=False,
                 eccentric_block="prior", inplane_block="prior"):
        self.mc_range = (float(mc_range[0]), float(mc_range[1]))
        self.eta_range = (float(eta_range[0]), float(eta_range[1]))
        self.chi_max = float(chi_max)
        if not (0 < self.mc_range[0] < self.mc_range[1]):
            raise ValueError("bad chirp-mass range %r" % (self.mc_range,))
        if not (0 < self.eta_range[0] < self.eta_range[1] <= 0.25):
            raise ValueError("bad eta range %r" % (self.eta_range,))
        if not (0 < self.chi_max <= 1):
            raise ValueError("bad chi_max %r" % (self.chi_max,))
        if spin_prior not in SPIN_PRIORS:
            raise ValueError("spin_prior must be one of %s, got %r" % (SPIN_PRIORS, spin_prior))
        self.spin_prior = spin_prior
        self.is_aligned = spin_prior.startswith("aligned-")
        self.is_precessing = not self.is_aligned
        if ecc_prior not in ECC_PRIORS:
            raise ValueError("ecc_prior must be one of %s, got %r" % (ECC_PRIORS, ecc_prior))
        self.has_eccentricity = ecc_range is not None
        if self.has_eccentricity:
            self.ecc_prior = ecc_prior
            self.ecc_range = _validate_ecc_range(ecc_range, ecc_prior)
            self.has_mean_per_ano = bool(use_mean_per_ano)
        else:
            if ecc_prior != "uniform":
                raise ValueError("ecc_prior %r requires ecc_range" % (ecc_prior,))
            if use_mean_per_ano:
                raise ValueError("use_mean_per_ano requires ecc_range")
            self.ecc_prior = "uniform"
            self.ecc_range = None
            self.has_mean_per_ano = False
        if eccentric_block not in ECCENTRIC_BLOCKS:
            raise ValueError("eccentric_block must be one of %s, got %r" % (ECCENTRIC_BLOCKS, eccentric_block))
        if eccentric_block == "adaptive":
            if not self.has_eccentricity or self.ecc_range[0] == self.ecc_range[1]:
                raise ValueError("eccentric_block 'adaptive' needs an eccentric prior in which eccentricity varies")
        self.eccentric_block = eccentric_block
        self.has_tides = lambda1_range is not None or lambda2_range is not None
        if self.has_tides:
            self.lambda1_range = _validate_tidal_range("lambda1", (0.0, 0.0) if lambda1_range is None else lambda1_range)
            self.lambda2_range = _validate_tidal_range("lambda2", (0.0, 0.0) if lambda2_range is None else lambda2_range)
        else:
            self.lambda1_range = None
            self.lambda2_range = None
        if tidal_block not in TIDAL_BLOCKS:
            raise ValueError("tidal_block must be one of %s, got %r" % (TIDAL_BLOCKS, tidal_block))
        self.tidal_block, self.a_columns = tidal_block, A_COLUMNS
        spin_a_u = 2 if spin_prior == "aligned-uniform" else 4
        spin_b_u = 0 if self.is_aligned else 4
        # Match RIFT.misc.hyperpipeline_io.build_column_list order:
        # m1..a2z, [eccentricity, [meanPerAno]], [lambda1, lambda2].
        ecc_cols = (ECC_MPA_COLUMNS if self.has_mean_per_ano else ECC_COLUMNS) if self.has_eccentricity else ()
        tidal_cols = TIDAL_COLUMNS if self.has_tides else ()
        self.grid_columns = GRID_COLUMNS + ecc_cols + tidal_cols
        self.ecc_grid_col = self.grid_columns.index("eccentricity") if self.has_eccentricity else None
        if tidal_block == "lambda_tilde":
            if not self.has_tides or (self.lambda1_range[0] == self.lambda1_range[1]
                                      and self.lambda2_range[0] == self.lambda2_range[1]):
                raise ValueError("tidal_block 'lambda_tilde' needs a tidal prior in which lambda1 or lambda2 varies")
            self.a_columns = A_COLUMNS + ("lambda_tilde",)
            self.a_uniforms = 2 + spin_a_u + 2
            self.b_uniforms = spin_b_u + len(ecc_cols) + 1
        else:
            self.a_uniforms = 2 + spin_a_u
            self.b_uniforms = spin_b_u + len(ecc_cols) + (2 if self.has_tides else 0)
        if inplane_block not in INPLANE_BLOCKS:
            raise ValueError("inplane_block must be one of %s, got %r" % (INPLANE_BLOCKS, inplane_block))
        self.inplane_block, self.four = inplane_block, None
        self.learns_inplane, self.no_azimuth = inplane_block != "prior", inplane_block == "adaptive-azimuth"
        if self.learns_inplane:
            if self.is_aligned or self.has_tides or self.has_eccentricity:
                raise ValueError("inplane_block %r needs a precessing prior without tides or eccentricity" % inplane_block)
            self.four = Box(mc_range, eta_range, chi_max, spin_prior=spin_prior)     # the same prior in two blocks
            self.a_columns = A_COLUMNS + INPLANE_COLUMNS[inplane_block]
            self.a_uniforms, self.b_uniforms = self.four.a_uniforms + self.four.b_uniforms, 0
        self.a_dim = len(self.a_columns)
        # pseudo_pipe ends the eta range just below 0.25, so delta starts just above zero
        self.delta_min = float(np.sqrt(max(0.0, 1.0 - 4.0 * self.eta_range[1])))
        self.delta_max = float(np.sqrt(1.0 - 4.0 * self.eta_range[0]))
        self._delta_norm = integrate.quad(lambda x: (1.0 - x * x) ** -1.2, self.delta_min, self.delta_max)[0]
        self._mc_norm = 0.5 * (self.mc_range[1] ** 2 - self.mc_range[0] ** 2)
        grid = np.linspace(self.delta_min, self.delta_max, 200001)
        dens = (1.0 - grid ** 2) ** -1.2
        cdf = np.concatenate([[0.0], np.cumsum(0.5 * np.diff(grid) * (dens[1:] + dens[:-1]))])
        self._delta_grid, self._delta_cdf = grid, cdf / cdf[-1]

    def to_json(self):
        """The prior.  tidal_block, eccentric_block and inplane_block are not part of it: a run records them
        beside block_a_coords."""
        out = dict(mc_range=list(self.mc_range), eta_range=list(self.eta_range), chi_max=self.chi_max)
        if self.has_eccentricity:
            out["ecc_range"] = list(self.ecc_range)
            out["ecc_prior"] = self.ecc_prior
            out["use_mean_per_ano"] = self.has_mean_per_ano
        if self.has_tides:
            out["lambda1_range"] = list(self.lambda1_range)
            out["lambda2_range"] = list(self.lambda2_range)
        if self.spin_prior != "precessing":
            out["spin_prior"] = self.spin_prior
        return out

    @classmethod
    def from_json(cls, d, tidal_block="prior", eccentric_block="prior", inplane_block="prior"):
        return cls(d["mc_range"], d["eta_range"], d["chi_max"], lambda1_range=d.get("lambda1_range"),
                   lambda2_range=d.get("lambda2_range"), tidal_block=tidal_block,
                   spin_prior=d.get("spin_prior", "precessing"),
                   ecc_range=d.get("ecc_range"), ecc_prior=d.get("ecc_prior", "uniform"),
                   use_mean_per_ano=bool(d.get("use_mean_per_ano", False)),
                   eccentric_block=eccentric_block, inplane_block=inplane_block)

    def ln_prior_inplane(self, a, spins=(0, 1)):
        """ln p(s1x, s1y, s2x, s2y | s1z, s2z), a density in the Cartesian components, for rows with the
        eight columns of an adaptive in-plane block; -inf outside the spin bounds.  `spins`: the factors taken.
        With "adaptive-azimuth", rows of its seven columns and the density of (s1p, s2x, s2y)."""
        a = np.atleast_2d(np.asarray(a, dtype=float))
        out, R = np.zeros(len(a)), self.chi_max
        if self.no_azimuth:
            if 0 in spins:                                 # the circle of radius s1p that the azimuth runs over
                with np.errstate(divide="ignore", invalid="ignore"):
                    out += np.where(a[:, 4] > 0, np.log(2.0 * np.pi * a[:, 4]), -np.inf)
            a = with_reference_azimuth(a)
        with np.errstate(divide="ignore", invalid="ignore"):
            for z, x, y in [((2, 4, 5), (3, 6, 7))[k] for k in spins]:
                sz, r2 = np.abs(a[:, z]), np.sum(a[:, (z, x, y)] ** 2, axis=1)
                if self.spin_prior == "precessing":        # p(s) = 1 / (4 pi R s^2) in the ball
                    val = -np.log(2.0 * np.pi * r2) - np.log(np.log(R / sz))
                else:                                      # uniform in the ball: uniform on the disk at sz
                    val = -np.log(np.pi * (R * R - sz * sz))
                out += np.where(r2 < R * R, val, -np.inf)
        return np.where(np.isnan(out), -np.inf, out)

    def _tidal_widths(self, d):
        """At mass difference d: the weights w1, w2, the smallest lambda_tilde, and the widths a1, a2."""
        w1, w2 = tidal_weights(d)
        (lo1, hi1), (lo2, hi2) = self.lambda1_range, self.lambda2_range
        return w1, w2, w1 * lo1 + w2 * lo2, w1 * (hi1 - lo1), w2 * (hi2 - lo2)

    def ln_prior_lambda_tilde(self, d, lt):
        """ln p(lambda_tilde | delta) for independent uniform lambda1, lambda2; -inf outside the support."""
        _, _, low, a1, a2 = self._tidal_widths(np.asarray(d, dtype=float))
        t = np.asarray(lt, dtype=float) - low
        narrow, wide, end = np.minimum(a1, a2), np.maximum(a1, a2), np.minimum(t, a1 + a2 - t)
        with np.errstate(divide="ignore", invalid="ignore"):
            ramp = np.where(end < narrow, end / narrow, 1.0)
            return np.where(end > 0, np.log(ramp / wide), -np.inf)

    def ln_prior_ecc(self, e):
        """ln p(eccentricity) for the configured eccentric prior; -inf outside [e_min, e_max]."""
        if not self.has_eccentricity:
            raise ValueError("box has no eccentricity prior")
        lo, hi = self.ecc_range
        if not hi > lo:
            raise ValueError("ln_prior_ecc requires ecc_min < ecc_max, got %r" % (self.ecc_range,))
        arr = np.asarray(e, dtype=float)
        scalar = arr.ndim == 0
        e1 = np.atleast_1d(arr)
        ok = np.isfinite(e1) & (e1 >= lo) & (e1 <= hi)
        out = np.full(len(e1), -np.inf)
        with np.errstate(divide="ignore", invalid="ignore"):
            if self.ecc_prior == "log_uniform":
                val = -np.log(e1) - np.log(np.log(hi / lo))
            else:
                val = np.full(len(e1), -np.log(hi - lo))
        out[ok] = val[ok]
        return float(out[0]) if scalar else out

    def ln_prior_A(self, a):
        """ln p of block-A rows, columns `a_columns`; -inf outside the support."""
        a = np.atleast_2d(np.asarray(a, dtype=float))
        if a.shape[1] != self.a_dim:
            raise ValueError("block A has the columns %s; got %d" % (self.a_columns, a.shape[1]))
        if self.four is not None:
            return self.four.ln_prior_A(a[:, :A_DIM]) + self.ln_prior_inplane(a)
        mc, d, s1z, s2z = a.T[:4]
        ok = ((mc > self.mc_range[0]) & (mc < self.mc_range[1]) & (d >= self.delta_min) & (d < self.delta_max)
              & (np.abs(s1z) < self.chi_max) & (np.abs(s2z) < self.chi_max))
        if self.spin_prior in ("precessing", "aligned-zprior"):
            ok = ok & (s1z != 0) & (s2z != 0)
        out = np.full(len(a), -np.inf)
        with np.errstate(divide="ignore", invalid="ignore"):
            mass_val = np.log(mc / self._mc_norm) - 1.2 * np.log1p(-d * d) - np.log(self._delta_norm)
            if self.spin_prior in ("precessing", "aligned-zprior"):
                spin_val = (np.log(np.log(self.chi_max / np.abs(s1z)) / (2 * self.chi_max))
                            + np.log(np.log(self.chi_max / np.abs(s2z)) / (2 * self.chi_max)))
            elif self.spin_prior == "aligned-uniform":
                spin_val = -2.0 * np.log(2.0 * self.chi_max)
            else:
                # precessing-volumetric and aligned-volumetric share marginal p(sz) = 3/(4 R) (1 - (sz/R)^2)
                spin_val = (2.0 * np.log(0.75 / self.chi_max)
                            + np.log1p(-(s1z / self.chi_max) ** 2)
                            + np.log1p(-(s2z / self.chi_max) ** 2))
            val = mass_val + spin_val
        out[ok] = val[ok]
        if self.a_dim > A_DIM and ok.any():
            out[ok] += self.ln_prior_lambda_tilde(d[ok], a[ok, 4])
        return out

    def prior_A(self, u):
        """Block A from the prior.  u: `a_uniforms` uniforms."""
        if self.four is not None:
            n = self.four.a_uniforms
            return self.add_inplane(self.four.prior_A(u[:n]), u[n:])
        lo, hi = self.mc_range
        mc = np.sqrt(lo * lo + u[0] * (hi * hi - lo * lo))
        delta = np.interp(u[1], self._delta_cdf, self._delta_grid)
        if self.spin_prior == "aligned-uniform":
            s1z, s2z = self.chi_max * (2 * u[2] - 1), self.chi_max * (2 * u[3] - 1)
            next_u = 4
        elif self.spin_prior in ("precessing-volumetric", "aligned-volumetric"):
            s1z = self.chi_max * (u[2] ** (1.0 / 3.0)) * (2 * u[3] - 1)
            s2z = self.chi_max * (u[4] ** (1.0 / 3.0)) * (2 * u[5] - 1)
            next_u = 6
        else:
            s1z, s2z = self.chi_max * u[2] * (2 * u[3] - 1), self.chi_max * u[4] * (2 * u[5] - 1)
            next_u = 6
        out = [mc, delta, s1z, s2z]
        if self.a_dim > A_DIM:
            _, _, low, a1, a2 = self._tidal_widths(out[1])
            out.append(low + a1 * u[next_u] + a2 * u[next_u + 1])
        return np.array(out)

    def add_inplane(self, a4, u):
        """One row (mc, delta, s1z, s2z) with in-plane spins drawn from their conditional prior by 4 uniforms."""
        s1p, f1, s2p, f2 = self.four.draw_B(a4, u)[0]
        if self.no_azimuth:
            return np.append(a4, [s1p, s2p * np.cos(f2 - f1), s2p * np.sin(f2 - f1)])
        return np.append(a4, [s1p * np.cos(f1), s1p * np.sin(f1), s2p * np.cos(f2), s2p * np.sin(f2)])

    def draw_B(self, a, u, ecc=None):
        """Block B, followed by optional eccentricity[, meanPerAno] and lambda1, lambda2 in
        `grid_columns` order, from the prior conditional on block A.  u: (n, `b_uniforms`) uniforms.
        When `ecc` is supplied (eccentric_block 'adaptive'), it populates the eccentricity column
        while `meanPerAno`, spins and tides still draw from the conditional prior."""
        a, u = np.atleast_2d(a), np.atleast_2d(u)
        if self.four is not None:                  # nothing left to draw: block A holds the in-plane spins
            if self.no_azimuth:
                a = with_reference_azimuth(a)
            return np.column_stack([np.hypot(a[:, 4], a[:, 5]), np.arctan2(a[:, 5], a[:, 4]),
                                    np.hypot(a[:, 6], a[:, 7]), np.arctan2(a[:, 7], a[:, 6])])
        n_extra = len(self.grid_columns) - len(GRID_COLUMNS)
        out = np.zeros((len(a), 4 + n_extra))
        if self.spin_prior == "precessing":
            for j, scol in ((0, 2), (2, 3)):
                sz = np.abs(a[:, scol])
                with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
                    out[:, j] = sz * np.sqrt(np.expm1(2.0 * u[:, j] * np.log(self.chi_max / sz)))
                out[:, j + 1] = 2 * np.pi * u[:, j + 1]
            ui = 4
        elif self.spin_prior == "precessing-volumetric":
            for j, scol in ((0, 2), (2, 3)):
                out[:, j] = np.sqrt(u[:, j] * np.maximum(0.0, self.chi_max ** 2 - a[:, scol] ** 2))
                out[:, j + 1] = 2 * np.pi * u[:, j + 1]
            ui = 4
        else:
            ui = 0
        col = 4
        if self.has_eccentricity:
            if ecc is not None:
                out[:, col] = np.asarray(ecc, dtype=float)
            else:
                lo, hi = self.ecc_range
                if self.ecc_prior == "log_uniform":
                    out[:, col] = lo * (hi / lo) ** u[:, ui]
                else:
                    out[:, col] = lo + u[:, ui] * (hi - lo)
            col += 1
            ui += 1
            if self.has_mean_per_ano:
                out[:, col] = 2.0 * np.pi * u[:, ui]
                col += 1
                ui += 1
        if self.a_dim > A_DIM:
            w1, w2, low, a1, a2 = self._tidal_widths(a[:, 1])
            t = a[:, 4] - low                       # = t1 + t2, with t1 = w1 (lambda1 - lo1) in [0, a1], t2 likewise
            first, last = np.maximum(0.0, t - a2), np.minimum(a1, t)
            t1 = first + u[:, ui] * (last - first)
            out[:, col] = np.clip(self.lambda1_range[0] + t1 / w1, *self.lambda1_range)
            out[:, col + 1] = np.clip(self.lambda2_range[0] + (t - t1) / w2, *self.lambda2_range)
        elif self.has_tides:
            lo1, hi1 = self.lambda1_range
            lo2, hi2 = self.lambda2_range
            out[:, col] = lo1 + u[:, ui] * (hi1 - lo1)
            out[:, col + 1] = lo2 + u[:, ui + 1] * (hi2 - lo2)
        return out


def with_reference_azimuth(a):
    """Rows of the seven columns of "adaptive-azimuth" as rows of the eight of "adaptive", the primary's in-plane spin
    along +x."""
    return np.insert(np.atleast_2d(a), 5, 0.0, axis=1)


def turn_grid(g, phi):
    """Grid rows with both in-plane spins turned by `phi` (one angle per row) about L, from +x to +y."""
    out, c, s = np.array(np.atleast_2d(g), dtype=float), np.cos(phi), np.sin(phi)
    for x, y in ((2, 3), (5, 6)):
        out[:, x], out[:, y] = c * out[:, x] - s * out[:, y], s * out[:, x] + c * out[:, y]
    return out


def check_joint_azimuth(inplane_block, joint_azimuth):
    """ValueError unless a run's intrinsic block and its engine agree on who covers the common azimuth of the in-plane
    spins.  Both would weigh a sampled angle that the likelihood no longer depends on; neither would leave it at the
    reference value."""
    if (inplane_block == "adaptive-azimuth") != bool(joint_azimuth):
        raise ValueError("inplane_block 'adaptive-azimuth' and the engine setting joint_azimuth (--resident-joint-azimuth "
                         "integrated) go together: a row averaged over the common azimuth of the in-plane spins is a function "
                         "of the seven numbers that block samples.  This run has inplane_block %r and joint_azimuth %r"
                         % (inplane_block, joint_azimuth))


def to_grid(a, b):
    """Grid rows from blocks A and B, B as `draw_B` returns it."""
    a, b = np.atleast_2d(a), np.atleast_2d(b)
    mc, d, s1z, s2z = a.T[:4]
    eta = 0.25 * (1.0 - d * d)
    mtot = mc * eta ** -0.6
    cols = [0.5 * mtot * (1 + d), 0.5 * mtot * (1 - d),
            b[:, 0] * np.cos(b[:, 1]), b[:, 0] * np.sin(b[:, 1]), s1z,
            b[:, 2] * np.cos(b[:, 3]), b[:, 2] * np.sin(b[:, 3]), s2z]
    for k in range(4, b.shape[1]):
        cols.append(b[:, k])
    return np.column_stack(cols)


def from_grid(g):
    """The four coordinates of block A without tides, and block B, from grid rows."""
    g = np.atleast_2d(g)
    m1, m2 = g[:, 0], g[:, 1]
    a = np.column_stack([(m1 * m2) ** 0.6 / (m1 + m2) ** 0.2, (m1 - m2) / (m1 + m2), g[:, 4], g[:, 7]])
    b_cols = [np.hypot(g[:, 2], g[:, 3]), np.arctan2(g[:, 3], g[:, 2]) % (2 * np.pi),
              np.hypot(g[:, 5], g[:, 6]), np.arctan2(g[:, 6], g[:, 5]) % (2 * np.pi)]
    for k in range(8, g.shape[1]):
        b_cols.append(g[:, k])
    return a, np.column_stack(b_cols)


def tidal_weights(delta):
    """w1, w2 > 0 with lambda_tilde = w1 lambda1 + w2 lambda2 at mass difference delta: the same function
    as tidal_lambda_tilde, in the form (16/13) (m1 + 12 m2) m1^4 / M^5, which keeps w2 > 0 to delta 1."""
    x1, x2 = 0.5 * (1.0 + delta), 0.5 * (1.0 - delta)
    return 16.0 / 13.0 * (x1 + 12.0 * x2) * x1 ** 4, 16.0 / 13.0 * (x2 + 12.0 * x1) * x2 ** 4


def tidal_lambda_tilde(m1, m2, l1, l2):
    """Effective tidal deformability (lambda_tilde, delta_lambda_tilde) per Lackey et al. 1402.5156."""
    mt = m1 + m2
    eta = m1 * m2 / (mt * mt)
    q = np.sqrt(np.maximum(0.0, 1.0 - 4.0 * eta)) * np.sign(m1 - m2)
    ls, la = l1 + l2, l1 - l2
    lam_til = (8.0 / 13.0) * ((1.0 + 7.0 * eta - 31.0 * eta * eta) * ls
                              + q * (1.0 + 9.0 * eta - 11.0 * eta * eta) * la)
    dlam_til = 0.5 * (q * (1.0 - 13272.0 * eta / 1319.0 + 8944.0 * eta * eta / 1319.0) * ls
                      + (1.0 - 15910.0 * eta / 1319.0 + 32850.0 * eta * eta / 1319.0
                         + 3380.0 * eta ** 3 / 1319.0) * la)
    return lam_til, dlam_til


def summaries(g, grid_columns=None):
    """Reported parameters from grid rows.  Pass `grid_columns` when optional columns beyond the
    base 8 include eccentricity or meanPerAno so column positions stay unambiguous."""
    g = np.atleast_2d(g)
    m1, m2 = g[:, 0], g[:, 1]
    q = m2 / m1
    c1p, c2p = np.hypot(g[:, 2], g[:, 3]), np.hypot(g[:, 5], g[:, 6])
    out = dict(mc=(m1 * m2) ** 0.6 / (m1 + m2) ** 0.2, q=q,
               chi_eff=(m1 * g[:, 4] + m2 * g[:, 7]) / (m1 + m2),
               chi_p=np.maximum(c1p, (4 * q + 3) / (4 + 3 * q) * q * c2p))
    if grid_columns is None:
        if g.shape[1] >= 10:
            lt, dlt = tidal_lambda_tilde(m1, m2, g[:, 8], g[:, 9])
            out["lambda_tilde"] = lt
            out["delta_lambda_tilde"] = dlt
    else:
        col_idx = {name: i for i, name in enumerate(grid_columns)}
        if "eccentricity" in col_idx:
            out["eccentricity"] = g[:, col_idx["eccentricity"]]
        if "meanPerAno" in col_idx:
            out["meanPerAno"] = g[:, col_idx["meanPerAno"]]
        if "lambda1" in col_idx and "lambda2" in col_idx:
            lt, dlt = tidal_lambda_tilde(m1, m2, g[:, col_idx["lambda1"]], g[:, col_idx["lambda2"]])
            out["lambda_tilde"] = lt
            out["delta_lambda_tilde"] = dlt
    return out
