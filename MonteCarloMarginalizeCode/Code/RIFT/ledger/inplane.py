"""An adaptive proposal for all eight intrinsic numbers of a precessing binary (inplane_block "adaptive").

With inplane_block "prior" the in-plane spins are drawn from the prior, and a loud signal that
constrains them leaves the frozen round with a handful of effective rows.  Its posterior can also have
a narrow ridge at large in-plane spin that a fit to a few thousand rows does not show.  This module
learns in three stages (controller.tick):

    broad   versions 1 to climb_after: block A's four numbers as adapt.py fits them, the in-plane spins from
            the prior
    climb   two versions of rows that search and carry no weight: CMA-ES climbs of ln L from the best rows so
            far.  The first is short, and lets the engine fit its sky proposal near the peak.  In the second
            most climbs hold in-plane numbers on a ladder or grid, and are then released
            (Paper 3's transverse-spin seed climb; RIFT/integrators/unreliable_oracle/ladder_climber.py)
    shaped  versions whose proposal comes from a fit of ln L to every row so far, the climb's included

Every version but the climb is a set of draws from a normalized density, so the estimate needs nothing
from the fit or the climb: a poor fit costs efficiency.  A fit that misses a region hides the loss,
though, since no draw lands there.  `coverage` is the check on that: it weighs every row of the run,
the climb's included, under the proposal, and the run does not freeze while one of them would hold a
large share of a round.

Proposals are fitted and drawn in x = (mu1, delta, mu2, s2z, s1x, s1y, s2x, s2y) (mu_coords.py).
"""
import numpy as np
from scipy import linalg, special

from . import adapt, mu_coords
from .proposal import BlockProposal, MuBlockProposal, ln_normal, ln_student
from .space import A_DIM

DIM = 8
FOLD = np.array([1.0, -1.0] + [1.0] * 6)
PINS = (0.15, 0.35, 0.55, 0.70, 0.85)        # of chi_max: the ladder in the primary in-plane spin
STARTS_PER_PIN = 2                           # apart by START_APART in the pinned spin's in-plane azimuth
PINS_2, AZIMUTHS_2 = (0.45, 0.80), 6         # a polar grid in the secondary's in-plane spin, one climb a node
PINS_BOTH, STARTS_PER_PIN_BOTH = ((0.70, 0.70),), 5       # climbs that hold both sizes; azimuths apart in either
START_APART = 1.0
GEN_SHORT = 12                               # generations of the first climb version
NOISE, MAX_SIGMA = 2.0, 0.5                  # climbs rank rows by ln L - NOISE sigma; a fit leaves out rows above MAX_SIGMA
SCOUTS, SCOUT_APART = 6, 1.0                 # climbs that hold nothing, from rows this far apart (in sd of all rows)
POP, GEN_PINNED, GEN_FREE, GEN_MAX = 12, 24, 8, 120
GEN_SWAP = 10                                # at this generation a grid climb tries the other climbs' best points
STALL_GENS, STALL_GAIN = 12, 0.5             # a free climb that gains less than this over so many generations stops
STALL_BEHIND = 25.0                          # and so does one this far below the best climb
FILL_BATCHES, FILL_ROWS = 8, 500              # the fill version: batches, each with a new fit to all rows so far
FILL_RANGE, FILL_CANDIDATES = 12.0, 32000   # a fill row lies where the fit is within this of the largest ln L
MAX_ADDED = 12                               # components a fit may add on rows the cloud has missed
W_BROAD, W_LOCAL, W_FREE2 = 0.20, 0.15, 0.20      # mixture weights of a shaped proposal; the rest is the cloud's
COVER_MAX = 0.25                             # largest share of one round that a known row may hold
FIT_RANGE = 150.0                            # rows this far below the largest ln L leave the ln L fit
NETS, CLOUD, CLOUD_COMPONENTS = 3, 8000, 40
LOCAL_DF = 5.0
CLOUD_DF = 5.0
W_WARM, WARM_BETA, WARM_COMPONENTS = 0.15, 0.2, 12
FREE2_COMPONENTS = 20
MIN_SHAPED = 3                               # shaped learning versions evaluated before a freeze


def to_x(a):
    a = np.atleast_2d(np.asarray(a, dtype=float))
    return np.column_stack([mu_coords.to_u(a[:, :A_DIM]), a[:, A_DIM:]])


def from_x(x, box):
    """Rows of block A; nan where x has no preimage near the box."""
    x = np.atleast_2d(np.asarray(x, dtype=float))
    lo, hi = box.mc_range
    return np.column_stack([mu_coords.from_u_rows(x[:, :A_DIM], 0.5 * lo, 2.0 * hi), x[:, A_DIM:]])


def ln_prior(box, a):
    """ln p of block-A rows, -inf (never nan) for a row with no preimage or outside the support."""
    with np.errstate(invalid="ignore", divide="ignore"):
        out = box.ln_prior_A(a)
    return np.where(np.isfinite(out), out, -np.inf)


# ---- the proposal --------------------------------------------------------------


class InplaneProposal:
    """w_broad q4(mc, delta, s1z, s2z) p(in-plane | s1z, s2z) + (1 - w_broad) J(a) [h(x) + h(fold x)].

    q4 is a block-A proposal of proposal.py.  h is a mixture of Gaussian (df 0) and Student-t components
    in x.  A component marked in `free2` acts on the first six numbers, and the secondary's in-plane spin
    then follows its conditional prior: an unequal binary hardly constrains it.  The first term holds the prior's own shape in the in-plane spins, so a weight is at most
    1 / w_broad times what the broad scheme gives."""
    family = "inplane mixture"
    ecc_prop = None

    def __init__(self, broad, box, w_broad=1.0, weights=(), means=(), chols=(), dfs=(), seed=0,
                 free2=None):
        self.broad, self.box, self.w_broad, self.seed = broad, box, float(w_broad), int(seed)
        self.weights = np.asarray(weights, dtype=float)
        n = len(self.weights)
        self.means = np.asarray(means, dtype=float).reshape(n, DIM)
        self.chols = np.asarray(chols, dtype=float).reshape(n, DIM, DIM)
        self.dfs = np.asarray(dfs, dtype=float).reshape(n)
        self.free2 = np.zeros(n, dtype=bool) if free2 is None else np.asarray(free2, dtype=bool).reshape(n)
        if not 0.0 < self.w_broad <= 1.0 or (n == 0) != (self.w_broad == 1.0):
            raise ValueError("w_broad must be in (0, 1], and 1 exactly when there are no other components")
        self._cum = np.cumsum(self.weights / self.weights.sum()) if n else None

    @property
    def a(self):                                       # adapt.next_version starts the next fit from it
        return self.broad.a

    def ln_h(self, x):
        lw = np.log(self.weights / self.weights.sum())
        rest = self.box.ln_prior_inplane(x, spins=(1,)) if self.free2.any() else 0.0      # x[3] is s2z, as in a
        parts = []
        for w, m, c, df, free in zip(lw, self.means, self.chols, self.dfs, self.free2):
            d = 6 if free else DIM
            y = ln_student(x[:, :d], m[:d], c[:d, :d], df) if df > 0 else ln_normal(x[:, :d], m[:d], c[:d, :d])
            parts.append(w + y + (rest if free else 0.0))
        return special.logsumexp(parts, axis=0)

    def ln_broad(self, a):
        return self.broad.ln_q(a[:, :A_DIM]) + self.box.ln_prior_inplane(a)

    def ln_q(self, a):
        a = np.atleast_2d(np.asarray(a, dtype=float))
        out = np.log(self.w_broad) + self.ln_broad(a)
        if len(self.weights):
            x = to_x(a)
            joint = np.logaddexp(self.ln_h(x), self.ln_h(x * FOLD)) + mu_coords.ln_jacobian(a[:, :A_DIM])
            out = np.logaddexp(out, np.log1p(-self.w_broad) + joint)
        return out

    def draw(self, stream, index, b_uniforms=0):
        rng = np.random.default_rng([self.seed, int(stream), int(index), DIM])
        u, z = rng.random(2), rng.standard_normal(DIM)
        none = np.empty(0)
        if u[0] < self.w_broad:
            a4, ub = self.broad.draw(stream, index, b_uniforms=self.box.four.b_uniforms)
            if not np.isfinite(ln_prior(self.box.four, a4)[0]):
                return np.full(DIM, np.nan), none
            return self.box.add_inplane(a4, ub), none
        k = min(int(np.searchsorted(self._cum, u[1], side="right")), len(self.weights) - 1)
        df = self.dfs[k]
        scale = np.sqrt(df / rng.chisquare(df)) if df > 0 else 1.0
        x = self.means[k] + np.array([sum(float(self.chols[k][i][j]) * float(z[j]) for j in range(i + 1))
                                      for i in range(DIM)]) * scale
        x[1] = abs(x[1])
        if self.free2[k]:
            if not 0.0 < abs(x[3]) < self.box.chi_max:
                return np.full(DIM, np.nan), none
            x[6:] = self.box.add_inplane(np.array([0.0, 0.0, x[3], x[3]]), rng.random(self.box.four.b_uniforms))[6:]
        return np.append(mu_coords.from_u(x[:A_DIM]), x[A_DIM:]), none

    def to_json(self):
        return dict(family=self.family, broad=self.broad.to_json(), w_broad=self.w_broad, weights=self.weights.tolist(),
                    means=self.means.tolist(), chols=self.chols.tolist(), dfs=self.dfs.tolist(), seed=self.seed,
                    free2=self.free2.tolist())

    @classmethod
    def from_json(cls, d, box):
        for sub in (BlockProposal, MuBlockProposal):
            if d["broad"]["family"] == sub.family:
                return cls(sub.from_json(d["broad"]), box, d["w_broad"], d["weights"], d["means"], d["chols"],
                           d["dfs"], d["seed"], d.get("free2"))
        raise ValueError("unknown block-A proposal family %r" % (d["broad"]["family"],))


class _Given:
    """Stands for the pooled density of rows whose value is known, in adapt.next_version."""
    def __init__(self, ln_q, a):
        self._ln_q, self.a = ln_q, a

    def ln_q(self, a):
        return self._ln_q


def broad_fit(a, ln_pl, ln_psi, last_a, seed, coords):
    """adapt.next_version on the four numbers of block A.  The rows' weights come from all eight."""
    return adapt.next_version(a[:, :A_DIM], ln_pl, [_Given(ln_psi, last_a)], seed, coords=coords)


# ---- the climb -----------------------------------------------------------------

CHART_ANGLES = (5, 7)                                    # periodic coordinates of the climb's chart


def to_chart(a):
    """(mu1, delta, mu2, s2z, chi1p, phi1, chi2p, phi2)."""
    x = to_x(a)
    return np.column_stack([x[:, :4], np.hypot(x[:, 4], x[:, 5]), np.arctan2(x[:, 5], x[:, 4]) % (2 * np.pi),
                            np.hypot(x[:, 6], x[:, 7]), np.arctan2(x[:, 7], x[:, 6]) % (2 * np.pi)])


def from_chart(c, box):
    c = np.array(np.atleast_2d(c), dtype=float)
    c[:, (1, 4, 6)] = np.abs(c[:, (1, 4, 6)])
    return from_x(np.column_stack([c[:, :4], c[:, 4] * np.cos(c[:, 5]), c[:, 4] * np.sin(c[:, 5]),
                                   c[:, 6] * np.cos(c[:, 7]), c[:, 6] * np.sin(c[:, 7])]), box)


class _Cma:
    """One CMA-ES climb in units of `scale` about `x0`, by ask and tell.  A generation is drawn with the
    Cholesky factor and the step path uses the symmetric square root, both unique, so a climb goes on
    from recorded generations on another machine.  Update rules as in LadderClimbingOracle.climb."""

    def __init__(self, x0, scale, free, sigma=0.3):
        self.x0, self.scale, self.free = np.array(x0, dtype=float), np.array(scale, dtype=float), np.array(free)
        n = self.n = len(self.free)
        w = np.log(POP // 2 + 0.5) - np.log(np.arange(1, POP // 2 + 1))
        self.w = w / w.sum()
        mueff = self.mueff = 1.0 / np.sum(self.w ** 2)
        self.cc = (4 + mueff / n) / (n + 4 + 2 * mueff / n)
        self.cs = (mueff + 2) / (n + mueff + 5)
        self.c1 = 2 / ((n + 1.3) ** 2 + mueff)
        self.cmu = min(1 - self.c1, 2 * (mueff - 2 + 1 / mueff) / ((n + 2) ** 2 + mueff))
        self.damps = 1 + 2 * max(0, np.sqrt((mueff - 1) / (n + 1)) - 1) + self.cs
        self.chi_n = np.sqrt(n) * (1 - 1 / (4 * n) + 1 / (21 * n ** 2))
        self.m, self.C, self.sigma, self.g = np.zeros(n), np.eye(n), float(sigma), 0
        self.pc, self.ps = np.zeros(n), np.zeros(n)

    def ask(self, rng, valid):
        """POP rows of the chart that `valid` accepts, nearer the mean when few draws are."""
        L, out, shrink = np.linalg.cholesky(self.C + 1e-12 * np.eye(self.n)), [], 1.0
        for _ in range(40):
            c = np.tile(self.x0, (4 * POP, 1))
            c[:, self.free] += (self.m + shrink * self.sigma * rng.standard_normal((4 * POP, self.n)) @ L.T) * self.scale[self.free]
            out.extend(c[valid(c)])
            if len(out) >= POP:
                return np.array(out[:POP])
            shrink *= 0.7
        return np.vstack([out, np.tile(self.x0, (POP - len(out), 1))]) if out else np.tile(self.x0, (POP, 1))

    def tell(self, c, y):
        z = np.array(c, dtype=float) - self.x0
        mean = np.zeros(DIM)
        mean[self.free] = self.m * self.scale[self.free]
        for k in CHART_ANGLES:                               # the branch of the angle nearest the mean
            z[:, k] = mean[k] + (z[:, k] - mean[k] + np.pi) % (2 * np.pi) - np.pi
        z = z[:, self.free] / self.scale[self.free]
        order = np.argsort(-np.where(np.isfinite(y), y, -np.inf), kind="stable")[:POP // 2]
        old, self.m = self.m, self.w @ z[order]
        step = (self.m - old) / self.sigma
        ev, V = np.linalg.eigh(self.C)
        self.ps = (1 - self.cs) * self.ps + np.sqrt(self.cs * (2 - self.cs) * self.mueff) * (
            (V / np.sqrt(np.maximum(ev, 1e-20))) @ (V.T @ step))
        h = (np.linalg.norm(self.ps) / np.sqrt(1 - (1 - self.cs) ** (2 * (self.g + 1))) / self.chi_n
             < 1.4 + 2 / (self.n + 1))
        self.pc = (1 - self.cc) * self.pc + h * np.sqrt(self.cc * (2 - self.cc) * self.mueff) * step
        dz = (z[order] - old) / self.sigma
        self.C = ((1 - self.c1 - self.cmu) * self.C + self.c1 * (
            np.outer(self.pc, self.pc) + (1 - h) * self.cc * (2 - self.cc) * self.C) + self.cmu * (dz.T * self.w) @ dz)
        self.C = 0.5 * (self.C + self.C.T)
        self.sigma *= float(np.exp((self.cs / self.damps) * (np.linalg.norm(self.ps) / self.chi_n - 1)))
        self.g += 1


class ClimbPlan:
    """The climb version's artifact: where each climb starts.  Generation g is a function of the recorded
    points and ln L of the generations before it, so the plan files and the ledger hold the whole search."""
    family = "transverse-spin climb"
    layout = 2                                               # how `rows` orders a generation, and when climbs exchange
    ecc_prop = None

    def __init__(self, box, starts, pins, scale, seed, axes=None, gens=None):
        """axes: the chart coordinate that each climb's pin holds, 4 (primary in-plane spin), 6 (secondary) or
        [4, 6], [6, 7] for the secondary's size and azimuth, [] for none; pins: the values held.  gens: the number of generations when it is fixed."""
        self.box, self.starts, self.pins = box, np.asarray(starts, dtype=float), list(pins)
        self.axes = [4] * len(self.pins) if axes is None else [k if isinstance(k, int) else [int(j) for j in k] for k in axes]
        self.scale, self.seed, self.gens = np.asarray(scale, dtype=float), int(seed), gens

    def climbing(self, past):
        """Which climbs take part in the next generation.  All do until GEN_FREE generations after the pin is
        released; then a climb goes on while it gains.  A climb that has stopped has nan rows and stays stopped."""
        n = len(self.starts)
        if self.gens is not None:
            return np.full(n, len(past) < self.gens)
        if len(past) < GEN_PINNED + GEN_FREE:
            return np.ones(n, dtype=bool)
        if len(past) >= GEN_MAX:
            return np.zeros(n, dtype=bool)
        y = np.array([p[1].reshape(n, POP).max(axis=1) for p in past])           # generation, climb
        top = np.maximum.accumulate(y, axis=0)
        ran = np.isfinite(past[-1][0].reshape(n, POP, DIM)[:, 0, 0])
        with np.errstate(invalid="ignore"):
            return ran & (top[-1] - top[max(0, len(past) - 1 - STALL_GENS)] > STALL_GAIN) & (top[-1] > top[-1].max() - STALL_BEHIND)

    def per_stream(self, n_streams):
        """Draws per stream of one generation."""
        return -(-len(self.starts) * POP // n_streams)

    @staticmethod
    def n_max(n_max_samples):
        """Draws a climb row may take.  A search needs ln L to a few tenths, and rows that the version's sky
        proposal fits badly would otherwise run to the full limit."""
        return max(min(16384, n_max_samples), n_max_samples // 16)

    def ln_q(self, a):
        raise ValueError("climb rows are not draws from a density")

    def valid(self, c):
        return np.isfinite(ln_prior(self.box, from_chart(c, self.box)))

    def swaps(self, k):
        """Whether climb k holds the secondary's in-plane spin at a node of the grid.  Such a climb can settle at a
        primary azimuth or a mass ratio that its node does not favour while another climb has found the better one."""
        return self.gens is None and GEN_SWAP < GEN_PINNED and self.axes[k] == [6, 7]

    def swapped(self, k, past):
        """The best points of the other climbs, best first, with the secondary's in-plane spin of climb k."""
        n = len(self.starts)
        a = np.array([p[0] for p in past]).reshape(len(past), n, POP, DIM).swapaxes(0, 1).reshape(n, -1, DIM)
        y = np.array([p[1] for p in past]).reshape(len(past), n, POP).swapaxes(0, 1).reshape(n, -1)
        y = np.where(np.isfinite(y), y, -np.inf)
        top, at = y.max(axis=1), y.argmax(axis=1)
        others = [q for q in np.argsort(-top, kind="stable") if q != k and np.isfinite(top[q])]
        if not others:
            return np.empty((0, DIM))
        c = to_chart(a[others, at[others]])
        c[:, self.axes[k]] = self.pins[k]
        return c[self.valid(c)][:POP]

    def points(self, past):
        """The next generation, rows of block A.  `past`: (a, ln L) of each earlier one, ln L -inf where failed."""
        out, climbing = [], self.climbing(past)
        for k, (x0, axis) in enumerate(zip(self.starts, self.axes)):
            if not climbing[k]:
                out.append(np.full((POP, DIM), np.nan))
                continue
            cma = _Cma(x0, self.scale, [i for i in range(DIM) if i not in np.atleast_1d(axis)])
            best = (-np.inf, x0)
            for g, (a, y) in enumerate(past):
                sel = slice(k * POP, (k + 1) * POP)
                c, yy = to_chart(a[sel]), np.where(np.isfinite(y[sel]), y[sel], -np.inf)
                better = yy.max() > best[0]
                if better:
                    best = (yy.max(), c[int(np.argmax(yy))])
                if g == GEN_SWAP and self.swaps(k):          # not draws of this climb: move to a better one or go on
                    if better and int(np.argmax(yy)) < len(self.swapped(k, past[:g])):
                        cma = _Cma(best[1], self.scale, cma.free)
                else:
                    cma.tell(c, yy)
                if g + 1 == GEN_PINNED:                      # release the pin, with steps the climb has learned
                    sd = np.zeros(DIM)
                    sd[cma.free] = cma.sigma * np.sqrt(np.diag(cma.C)) * self.scale[cma.free]
                    cma = _Cma(best[1], np.maximum(sd / 0.3, 0.05 * self.scale), list(range(DIM)))
            out.append(from_chart(cma.ask(np.random.default_rng([self.seed, k, len(past)]), self.valid), self.box))
            if not past:
                out[-1][0] = from_chart(x0, self.box)[0]              # the start itself, a point near a good row
            if len(past) == GEN_SWAP and self.swaps(k):
                c = self.swapped(k, past)
                out[-1][:len(c)] = from_chart(c, self.box)
        return np.vstack(out)

    def order(self):
        """A generation's rows in plan order: one of each climb, then the next of each.  The engine fits the
        version's sky proposal at the plan's first rows (8 by default), which are then the starts of the climbs
        with the largest ln L, and not eight points of one climb."""
        return np.arange(len(self.starts) * POP).reshape(len(self.starts), POP).T.ravel()

    def rows(self, n_streams, past):
        """The next generation in the layout of proposal.draw_plan.  The rows carry no weight: ln_pq is -inf."""
        return self._layout(self.points(past)[self.order()], n_streams, len(past))

    def _layout(self, a, n_streams, g):
        from .space import to_grid
        per = self.per_stream(n_streams)
        lo, n = per * g, per * n_streams
        full = np.full((n, DIM), np.nan)
        full[:len(a)] = a                                    # rows past the last climb fill the streams; not ok
        j = np.arange(n)
        ok = np.isfinite(ln_prior(self.box, full))
        grid = np.full((n, len(self.box.grid_columns)), np.nan)
        grid[ok] = to_grid(full[ok], self.box.draw_B(full[ok], np.empty((int(ok.sum()), 0))))
        return dict(stream=j % n_streams, index=lo + j // n_streams, a=full, grid=grid, ok=ok, ln_pq=np.full(n, -np.inf))

    def past(self, plan, lnl, sigma, n_streams):
        """The complete generations of a recorded plan, for `points`.  A climb compares lower bounds of ln L:
        among rows whose integral has not converged the largest ln L is mostly noise."""
        # nan: the row states no error, and counts as it stands
        lnl = np.where(np.isnan(lnl), -np.inf, lnl) - NOISE * np.where(np.isnan(sigma), 0.0, sigma)
        per = self.per_stream(n_streams)
        order = np.lexsort((plan["stream"], plan["index"]))
        a, y = plan["a"][order], np.where(np.isfinite(lnl), lnl, -np.inf)[order]
        n, m = per * n_streams, len(self.starts) * POP
        back = np.argsort(self.order())
        return [(a[g * n:g * n + m][back], y[g * n:g * n + m][back]) for g in range(len(a) // n)]

    def to_json(self):
        return dict(family=self.family, starts=self.starts.tolist(), pins=self.pins, scale=self.scale.tolist(), seed=self.seed,
                    axes=self.axes, gens=self.gens, layout=self.layout)

    @classmethod
    def from_json(cls, d, box):
        if d.get("layout") != cls.layout:
            raise ValueError("this climb was written by other code (row layout %r, not %r): start a new run"
                             % (d.get("layout"), cls.layout))
        return cls(box, d["starts"], d["pins"], d["scale"], d["seed"], d.get("axes"), d.get("gens"))


def plan_climb(a, ln_l, box, seed, short=False):
    """Starts for the climbs from evaluated rows: near each pin the best rows whose azimuths differ.  `short`:
    the first climb version, scouts alone for GEN_SHORT generations."""
    c = to_chart(a)
    near = np.argsort(-ln_l)[:max(40, int(np.sum(ln_l > ln_l.max() - 8.0)))]
    sd = c[near].std(axis=0)
    scale = np.concatenate([np.maximum(sd[:4], 1e-6), [0.15, 1.6, 0.4, 1.6]])
    starts, pins, axes, score = [], [], [], []
    ladder = ([(4, f * box.chi_max, STARTS_PER_PIN) for f in PINS]
              + [([6, 7], (f * box.chi_max, 2 * np.pi * (k + 0.5 * (n % 2)) / AZIMUTHS_2), 1)
                 for n, f in enumerate(PINS_2) for k in range(AZIMUTHS_2)]
              + [([4, 6], tuple(np.multiply(f, box.chi_max)), STARTS_PER_PIN_BOTH) for f in PINS_BOTH])
    if short:
        ladder = []
    turn = lambda d: np.abs((d + np.pi) % (2 * np.pi) - np.pi)
    for axis, pin, count in ladder:
        held, pin, got, src = np.atleast_1d(axis), np.atleast_1d(pin), [], []
        # the best rows near the pin first; few rows are near two sizes at once, so that takes twice the distance
        off = np.column_stack([turn(c[:, k] - p) / (np.pi / AZIMUTHS_2) if k in CHART_ANGLES
                               else np.abs(c[:, k] - p) / (0.1 * box.chi_max * len(held)) for k, p in zip(held, pin)])
        spins = [k + 1 for k in held if k not in CHART_ANGLES and k + 1 not in held]          # azimuths left free
        for i in np.lexsort((-ln_l, np.any(off > 1.0, axis=1)))[:2000]:
            x = c[i].copy()
            x[held] = pin
            if not np.isfinite(ln_prior(box, from_chart(x, box))[0]):     # the pinned spin breaks the bound
                continue
            # a start differs from each other one of its rung in at least one azimuth that is free
            if all(np.any(turn(x[spins] - s[spins]) > START_APART) for s in got):
                got.append(x)
                src.append(ln_l[i])
            if len(got) == count:
                break
        starts += got
        pins += [pin.tolist() if len(pin) > 1 else float(pin[0])] * len(got)
        axes += [axis] * len(got)
        score += src
    # Scouts: the best row, then the best at a distance from every scout so far.  A second peak that the broad
    # versions have only touched is started from here; the rungs above mostly start near the first peak.
    z, got = c[:, :4] / np.maximum(c[:, :4].std(axis=0), 1e-12), []
    left = np.isfinite(ln_l)
    while len(got) < SCOUTS and left.any():
        i = int(np.argmax(np.where(left, ln_l, -np.inf)))
        got.append(i)
        left &= np.linalg.norm(z - z[i], axis=1) > SCOUT_APART
    starts += [c[i].copy() for i in got]
    pins += [[]] * len(got)
    axes += [[]] * len(got)
    score += [ln_l[i] for i in got]
    by = np.lexsort(([k != [] for k in axes], -np.array(score)))          # best first, for ClimbPlan.order; of equals the scout
    starts, pins, axes = [[v[k] for k in by] for v in (starts, pins, axes)]
    if not starts:
        raise ValueError("no row of the learning versions can start a climb")
    return (ClimbPlan(box, starts, pins, scale, seed, axes, GEN_SHORT if short else None),
            dict(stage="climb", climbs=len(starts), lnL_start=float(ln_l.max())))


class FillPlan(ClimbPlan):
    """The fill version's artifact: the rows of the versions before it.  A batch is a function of those and of the
    recorded batches before it (`spread`), so like a climb's generations it can be drawn again from the files."""
    family = "transverse-spin fill"
    layout = 1

    def __init__(self, box, a, ln_l, seed):
        self.box, self.a, self.ln_l, self.seed = box, np.asarray(a, dtype=float), np.asarray(ln_l, dtype=float), int(seed)

    def climbing(self, past):
        return np.array([len(past) < FILL_BATCHES])

    def per_stream(self, n_streams):
        return -(-FILL_ROWS // n_streams)

    def order(self):
        return np.arange(FILL_ROWS)

    def points(self, past):
        """The next batch.  A row whose lower bound of ln L lies far under its value has not converged: left out."""
        from threadpoolctl import threadpool_limits
        a = np.vstack([self.a] + [p[0] for p in past])
        y = np.concatenate([self.ln_l] + [p[1] for p in past])
        ok = np.isfinite(y)
        out = np.full((FILL_ROWS, DIM), np.nan)
        with threadpool_limits(1):
            b = spread(a[ok], y[ok], self.box, self.seed + len(past), FILL_ROWS)
        out[:len(b)] = b
        if not past:                       # the engine fits its sky proposal at the first 8 rows of a version
            x, got = to_x(a[ok]), []
            sd = np.maximum(x[y[ok] > y[ok].max() - 6.0].std(axis=0), 1e-9)
            for i in np.argsort(-y[ok], kind="stable")[:400]:
                if all(np.linalg.norm((x[i] - x[j]) / sd) > 1.0 for j in got):
                    got.append(i)
                if len(got) == 8:
                    break
            out[:len(got)] = a[ok][got]
        return out

    def rows(self, n_streams, past):
        return self._layout(self.points(past), n_streams, len(past))

    def past(self, plan, lnl, sigma, n_streams):
        """The complete batches of a recorded plan; rows that have not converged count as failed."""
        lnl = np.where(np.isnan(lnl) | (np.nan_to_num(sigma) > MAX_SIGMA), -np.inf, lnl)
        per = self.per_stream(n_streams)
        order = np.lexsort((plan["stream"], plan["index"]))
        a, y, n = plan["a"][order], lnl[order], per * n_streams
        return [(a[g * n:g * n + FILL_ROWS], y[g * n:g * n + FILL_ROWS]) for g in range(len(a) // n)]

    def to_json(self):
        return dict(family=self.family, layout=self.layout, seed=self.seed, a=self.a.tolist(), ln_l=self.ln_l.tolist())

    @classmethod
    def from_json(cls, d, box):
        if d.get("layout") != cls.layout:
            raise ValueError("this fill was written by other code (layout %r, not %r): start a new run"
                             % (d.get("layout"), cls.layout))
        return cls(box, d["a"], d["ln_l"], d["seed"])


def plan_fill(a, ln_l, box, seed):
    """The fill version from every evaluated row that the fit of ln L would use."""
    keep = ln_l > ln_l.max() - FIT_RANGE
    return (FillPlan(box, a[keep], ln_l[keep], seed),
            dict(stage="climb", fill_rows=FILL_BATCHES * FILL_ROWS, lnL_start=float(ln_l.max())))


# ---- the shaped proposal ---------------------------------------------------------


def features(a):
    """Inputs of the ln L fit: x, spin products, and Paper 3's chart of the total in-plane spin."""
    x = to_x(a)
    d, x1, y1, x2, y2 = x[:, 1], x[:, 4], x[:, 5], x[:, 6], x[:, 7]
    p, s = (0.5 * (1 + d)) ** 2, (0.5 * (1 - d)) ** 2
    h = np.hypot(p, s)
    tx, ty = p * x1 + s * x2, p * y1 + s * y2
    r = np.hypot(tx, ty)
    ex, ey = tx / np.maximum(r, 1e-12), ty / np.maximum(r, 1e-12)
    rx, ry = (p * x2 - s * x1) / h, (p * y2 - s * y1) / h
    return np.column_stack([x, a[:, 0], a[:, 2], d * d, np.hypot(x1, y1), np.hypot(x2, y2), x1 * x2 + y1 * y2,
                            x1 * y2 - y1 * x2, x1 * x1 - y1 * y1, 2 * x1 * y1, r, rx * ex + ry * ey, ry * ex - rx * ey])


class LnLFit:
    """A few small networks averaged, on a scale that compresses ln L far below the largest."""
    WIDTH = 8.0

    def __init__(self, a, ln_l, seed):
        from sklearn.neural_network import MLPRegressor
        keep = ln_l > ln_l.max() - FIT_RANGE
        f, y = features(a[keep]), ln_l[keep]
        self.cap = float(y.max()) + 1.0
        self.mean, self.sd = f.mean(axis=0), np.maximum(f.std(axis=0), 1e-12)
        t = -3.0 * np.log1p((self.cap - y) / self.WIDTH)
        f = ((f - self.mean) / self.sd).astype(np.float32)
        self.nets = [MLPRegressor(hidden_layer_sizes=(128, 128, 64), alpha=3e-4, max_iter=150, early_stopping=True,
                                  n_iter_no_change=10, learning_rate_init=2e-3, random_state=(seed + k) % 2 ** 31).fit(
                                      f, t.astype(np.float32)) for k in range(NETS)]

    def __call__(self, a):
        f = ((features(a) - self.mean) / self.sd).astype(np.float32)
        t = np.mean([n.predict(f) for n in self.nets], axis=0).astype(float) / 3.0
        return self.cap - self.WIDTH * np.expm1(-np.minimum(t, 0.0))


def cloud(fit, start, box, seed, n=CLOUD, moves=14, keep=0.6):
    """n points, in x, of the posterior that `fit` describes: a tempered particle cloud that starts as draws
    of the proposal `start` and moves by differential evolution.  Also the cloud as it was at the first
    temperature past WARM_BETA, when it still covers the regions of low ln L."""
    rng = np.random.default_rng([int(seed), 5])
    target_n, a = n, []
    j = 0
    while sum(map(len, a)) < n:
        got = np.array([start.draw(0, i)[0] for i in range(j, j + n)])
        a.append(got[np.isfinite(ln_prior(box, got))])
        j += n
        if j > 20 * n:
            raise ValueError("the start of the particle cloud lies outside the prior")
    a = np.vstack(a)[:target_n]

    def both(a):
        lp = ln_prior(box, a)
        q0, q1 = np.full(len(a), -np.inf), np.full(len(a), -np.inf)
        ok = np.isfinite(lp)
        if ok.any():
            jac = mu_coords.ln_jacobian(a[ok][:, :A_DIM])
            q0[ok], q1[ok] = start.ln_q(a[ok]) - jac, lp[ok] + fit(a[ok]) - jac
        return q0, q1

    x, (q0, q1), beta, warm = to_x(a), both(a), 0.0, None
    while beta < 1.0:
        lo, hi = beta, 1.0
        for _ in range(40):
            mid = 0.5 * (lo + hi)
            lo, hi = (mid, hi) if adapt.kish((mid - beta) * (q1 - q0)) > keep * n else (lo, mid)
        new = 1.0 if adapt.kish((1.0 - beta) * (q1 - q0)) > keep * n else max(lo, beta + 1e-6)
        w = (new - beta) * (q1 - q0)
        pick = rng.choice(n, n, p=np.exp(w - special.logsumexp(w)))
        x, q0, q1, beta = x[pick], q0[pick], q1[pick], new
        for _ in range(moves):
            i, k = rng.integers(0, n, (2, n))
            gamma = np.where(rng.random(n) < 0.15, 1.0, rng.choice([0.15, 0.3, 0.6], n))
            y = x + gamma[:, None] * (x[i] - x[k])
            y[:, 1] = np.abs(y[:, 1])
            r0, r1 = both(from_x(y, box))
            with np.errstate(invalid="ignore"):
                up = np.log(rng.random(n)) < (1 - beta) * (r0 - q0) + beta * (r1 - q1)
            up &= np.isfinite(r1)
            x[up], q0[up], q1[up] = y[up], r0[up], r1[up]
        if warm is None and beta >= WARM_BETA:
            warm = x.copy()
    return x, warm


def spread(a, ln_l, box, seed, n):
    """`n` rows where ln L may be within FILL_RANGE of its maximum and no row has been evaluated: each in turn the
    candidate farthest from every row and from those already taken.  Candidates are differences of good rows added to
    a good row, so they follow a ridge past its evaluated part.  A climb ends at a peak; these cover what is around it."""
    from scipy.spatial import cKDTree
    rng, x = np.random.default_rng([int(seed), 7]), to_x(a)
    near = ln_l > ln_l.max() - FILL_RANGE
    if near.sum() < 50:
        near = np.argsort(-ln_l)[:50]
    good = x[near]
    w = np.exp(0.25 * (ln_l - ln_l.max()))                   # widths of a tempered posterior, as distance units
    w /= w.sum()
    sd = np.maximum(np.sqrt(w @ (x - w @ x) ** 2), 1e-9)
    i, j, k = rng.integers(0, len(good), (3, FILL_CANDIDATES))
    c = good[i] + rng.choice([0.4, 0.8, 1.2], FILL_CANDIDATES)[:, None] * (good[j] - good[k])
    c[:, 1] = np.abs(c[:, 1])
    b = from_x(c, box)
    ok = np.isfinite(ln_prior(box, b))
    b, c = b[ok], c[ok] / sd
    ln_fit = LnLFit(a, ln_l, seed)(b)
    keep = ln_fit > ln_l.max() - FILL_RANGE
    b, c = b[keep], c[keep]
    far = cKDTree(x[ln_l > ln_l.max() - FILL_RANGE - 10.0] / sd).query(c)[0]
    got = []
    for _ in range(min(n, len(b))):
        q = int(np.argmax(far))
        got.append(q)
        far = np.minimum(far, np.sqrt(((c - c[q]) ** 2).sum(axis=1)))
    return b[got]


def _whitened_gmm(x, k, seed, dim=DIM):
    """k Gaussians on the first `dim` numbers of x, folded copies included; in x's own size, the rest unused."""
    from sklearn.mixture import GaussianMixture
    rng = np.random.default_rng([int(seed), 6])
    x = (x * np.where(rng.random(len(x)) < 0.5, 1.0, -1.0)[:, None] ** (FOLD < 0))[:, :dim]
    c, L = x.mean(axis=0), np.linalg.cholesky(np.cov(x.T))
    y = linalg.solve_triangular(L, (x - c).T, lower=True).T
    g = GaussianMixture(min(k, len(x) // 100), covariance_type="full", reg_covar=1e-4, max_iter=200,
                        random_state=int(seed) % 2 ** 31).fit(y)
    means, chols = np.zeros((len(g.weights_), DIM)), []
    means[:, :dim] = c + g.means_ @ L.T
    for v in g.covariances_:
        full = np.eye(DIM)
        full[:dim, :dim] = np.tril(L @ np.linalg.cholesky(v))
        chols.append(full)
    return g.weights_, means, chols


def _local(x, ln_l, centres, sd, n_near=60):
    """A Student-t at each centre, shaped by the nearest rows of comparable ln L."""
    means, chols = [], []
    good = ln_l > ln_l.max() - 12.0
    x = x[good]
    for c in centres:
        near = x[np.argsort(np.sum(((x - c) / sd) ** 2, axis=1))[:n_near]]
        v = np.cov(near.T) if len(near) > DIM else np.diag(sd ** 2)
        means.append(c)
        chols.append(np.linalg.cholesky(2.0 * v + np.diag((0.02 * sd) ** 2)))
    return means, chols


def coverage(a, ln_pl, prop, ln_z, n_round):
    """The share of a round of n_round draws of `prop` that each row given would hold.  The rows need not
    be draws of anything: a row of large ln L where q is small is a region the proposal has missed."""
    return np.exp(np.minimum(ln_pl - prop.ln_q(a) - ln_z - np.log(n_round), 50.0))


def shaped_version(*args):
    """_shaped_version on one thread: the networks' sums round differently on another thread count, and
    `verify` compares bytes."""
    import sklearn
    from threadpoolctl import threadpool_limits
    with threadpool_limits(1):
        prop, info = _shaped_version(*args)
    return prop, dict(info, sklearn=sklearn.__version__)


def _shaped_version(a, ln_l, learn, ln_psi, n_draws, props, box, seed, coords, n_round):
    """The next proposal from every row: `a`, `ln_l` of all versions, `learn` marking those that are draws,
    `ln_psi` the pooled density of the latter, of which there were `n_draws`, those outside the support
    included.  Returns the proposal and the record of the fit."""
    ln_pl = ln_prior(box, a) + ln_l
    ln_w = ln_pl[learn] - ln_psi
    ln_z = float(special.logsumexp(ln_w) - np.log(n_draws))
    broad, info = broad_fit(a[learn], ln_pl[learn], ln_psi, props[-1].a, seed, coords)
    x = to_x(a)
    top = np.argsort(-ln_l)[:max(200, int(np.sum(ln_l > ln_l.max() - 4.0)))]
    near = np.argsort(-ln_pl + mu_coords.ln_jacobian(a[:, :A_DIM]))[:max(400, len(top))]
    sd = np.maximum(x[near].std(axis=0), 1e-9)
    from sklearn.cluster import KMeans
    centres = list(KMeans(4, n_init=5, random_state=int(seed) % 2 ** 31).fit(x[top] / sd).cluster_centers_ * sd)
    fit = LnLFit(a, ln_l, seed)
    means, chols = _local(x, ln_l, centres, sd)
    start = type(broad).from_json(dict(broad.to_json(), seed=int(seed) + 500))      # not the proposal's own draws
    wide = InplaneProposal(start, box, 0.7, np.ones(len(means)), means, chols, np.full(len(means), LOCAL_DF), seed + 500)
    cold, warm = cloud(fit, wide, box, seed)
    parts = [_whitened_gmm(cold, CLOUD_COMPONENTS, seed), _whitened_gmm(warm, WARM_COMPONENTS, seed + 1),
             _whitened_gmm(cold, FREE2_COMPONENTS, seed + 2, 6)]
    rest = 1.0 - W_BROAD - W_LOCAL - W_WARM - W_FREE2
    w = np.concatenate([share * p[0] for share, p in zip((rest, W_WARM, W_FREE2), parts)])
    m, c = np.vstack([p[1] for p in parts]), sum((p[2] for p in parts), [])
    free2 = np.concatenate([np.full(len(p[0]), k == 2) for k, p in enumerate(parts)])

    def build(centres):
        means, chols = _local(x, ln_l, centres, sd)
        k = len(means)
        return InplaneProposal(broad, box, W_BROAD, np.concatenate([w, np.full(k, W_LOCAL / k)]),
                               np.vstack([m, means]), np.array([v for v in c] + list(chols)),
                               np.concatenate([np.full(len(w), CLOUD_DF), np.full(k, LOCAL_DF)]), seed,
                               np.concatenate([free2, np.zeros(k, dtype=bool)]))

    prop, added = build(centres), 0
    for _ in range(MAX_ADDED):                                # a component on each region the cloud has missed
        share = coverage(a, ln_pl, prop, ln_z, n_round)
        j = int(np.argmax(share))
        if share[j] <= 0.5 * COVER_MAX:
            break
        centres.append(x[j])
        prop, added = build(centres), added + 1
    share = coverage(a, ln_pl, prop, ln_z, n_round)
    info.update(stage="shaped", rows=int(len(a)), learn_rows=int(np.sum(learn)), cover=float(share.max()),
                added=added, lnL_max=float(ln_l.max()), cloud_components=int(len(w)))
    return prop, info


def frozen(history):
    """Freeze when MIN_SHAPED shaped versions have been evaluated, the newest one's own rows passed under
    its own density, the pooled weights have no heavy tail, and no known row would hold a large share of a
    round of the new proposal."""
    last = history[-1]
    if sum(h.get("stage") == "shaped" for h in history[:-1]) < MIN_SHAPED:
        return False
    return bool(last.get("stage") == "shaped" and "k_hat_own" in last
                and last["k_hat_own"] < adapt.K_FREEZE and last["k_hat_all"] < adapt.K_FREEZE
                and last["beta"] == 1.0 and last["cover"] < COVER_MAX)
