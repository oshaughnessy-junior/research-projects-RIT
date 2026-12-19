"""Opt-in frozen-round transport for the distance-marginalized CuPy engine.

The split uses a function fixed by completed learning rows, never by the
quality of the current row. See DESIGN_resident_anchor.md.
"""

from __future__ import annotations

import hashlib
import math
import time

import numpy as np
from scipy.special import logsumexp

from RIFT.likelihood.extrinsic_anchor import draw_angular_anchor, transfer
from ._sky_proposal import deterministic_seed
from .cupy_noloop import CupyNoLoop2DSkyBackend, target_sigma_met


def source_row(rows, version):
    """Largest earlier likelihood, with deterministic tie breaking."""
    eligible = [
        (float(r["lnL"]), key)
        for key, r in rows.items()
        if key[0] < version and r["status"] == "OK" and np.isfinite(r["lnL"])
    ]
    if not eligible:
        raise ValueError("no finite learning reference")
    level, key = max(eligible)
    return key, rows[key]["point"], level


def angles(x, xp):
    """NoLoop order is RA, dec, orbital phase, inclination, polarization."""
    ra, dec, inc, psi, phase = xp.asarray(x).T
    return (
        2 * np.pi * ra,
        xp.arcsin(2 * dec - 1),
        2 * np.pi * phase,
        xp.arccos(2 * inc - 1),
        np.pi * psi,
    )


def partition(bank, on_bank, on_sky, source_sky, log_prior_over_q, cutoff):
    """Return per-draw log contributions and the protected transfer diagnostic.

    h = L_source / (L_source + exp(cutoff)). Integrate h*L_target on the
    source particles and (1-h)*L_target with independent sky draws.
    Each stratum is divided by its own count before combining.
    """
    if not np.isfinite(cutoff):
        raise ValueError("nonfinite cutoff")
    for v, n in (
        (on_bank, len(bank.samples)),
        (on_sky, len(on_sky)),
        (source_sky, len(on_sky)),
        (log_prior_over_q, len(on_sky)),
    ):
        if n < 2 or v.shape != (n,) or not np.isfinite(v).all():
            raise ValueError("invalid angular likelihood or proposal")
    protected = on_bank - np.logaddexp(0.0, cutoff - bank.log_likelihood)
    diagnostic = transfer(bank, lambda x: protected)
    left = (
        protected - bank.log_likelihood + bank.log_normalizer - math.log(len(on_bank))
    )
    right = (
        on_sky
        + log_prior_over_q
        - np.logaddexp(0.0, source_sky - cutoff)
        - math.log(len(on_sky))
    )
    return left, right, diagnostic


class CupyAnchorBackend(CupyNoLoop2DSkyBackend):
    name = "cupy-anchor"

    def initialize(self, ile_args, meta, gpu=None):
        if (
            meta.get("sky_proposal") != "network-2d"
            or meta.get("target_sigma") is not None
            or not meta.get("extrinsic_draws")
            or not meta.get("run_dir")
        ):
            raise ValueError(
                "angular anchors require network-2d, fixed counts and extrinsic draws"
            )
        cfg = meta["config"]
        if cfg["n_streams"] < 2 or not 4 <= cfg["n_max_samples"] <= meta["cupy_tile"]:
            raise ValueError(
                "need independent streams and one tile covering the full draw count"
            )
        self._sources = {}
        self._banks = {}
        return super().initialize(ile_args, meta, gpu)

    def _bank(self, version, stream, n):
        from ..controller import Run

        if version not in self._sources:
            rows, _ = Run(self._run_dir).ledger()
            key, point, level = source_row(rows, version)
            packed, _ = self._pool.precompute_one(
                point, lease_overrides=self._lease_overrides
            )
            if "_error" in packed:
                raise RuntimeError(packed["_error"])
            level += float(self._event_cfg["manual_logarithm_offset"])
            self._sources[version] = (
                key,
                self._upload_packed_once(packed),
                level + math.log(1024.0),
            )
        key, uploaded, cutoff = self._sources[version]
        ident = (version, stream, n)
        if ident not in self._banks:

            def evaluate(x):
                return self._eval_uploaded_tile(uploaded, *angles(x, self._cp)).get()

            seed = deterministic_seed(self.name, self._run_seed, version, stream)
            bank = draw_angular_anchor(evaluate, n=n, seed=seed)
            digest = hashlib.sha256(
                bank.samples.tobytes()
                + bank.log_likelihood.tobytes()
                + np.float64(bank.log_normalizer).tobytes()
            ).hexdigest()
            self._banks[ident] = (bank, angles(bank.samples, self._cp), digest)
        return key, uploaded, cutoff, self._banks[ident]

    def integrate_point(self, point_row, key, key_seed, n_max_samples):
        self._active_key = key
        self._diagnostic = None
        row = super().integrate_point(point_row, key, key_seed, n_max_samples)
        if self._diagnostic is not None:
            row["anchor"] = self._diagnostic
        return row

    def _integrate_2d_sky_tiled(self, pk, key_seed, n_tot):
        # Keep learning exactly as in the parent. Frozen rows have a sidecar.
        if self._extr_rng is None:
            return super()._integrate_2d_sky_tiled(pk, key_seed, n_tot)
        cp = self._cp
        version, stream, _ = self._active_key
        n = n_tot // 2
        start = time.monotonic()
        key, source, cutoff, (bank, fixed, digest) = self._bank(version, stream, n)
        uploaded = self._row_uploaded = self._upload_packed_once(pk)
        build = time.monotonic() - start
        draws = self._draw_2d_sky_tile_cp(
            n_tot - n, cp.random.default_rng(int(key_seed))
        )
        fresh = draws[:5]
        cp.cuda.Stream.null.synchronize()
        start = time.monotonic()
        y = self._eval_uploaded_tile(uploaded, *fixed)
        z = self._eval_uploaded_tile(uploaded, *fresh)
        ref = self._eval_uploaded_tile(source, *fresh)
        cp.cuda.Stream.null.synchronize()
        t_like = time.monotonic() - start
        left, right, diag = partition(
            bank, y.get(), z.get(), ref.get(), draws[5].get(), cutoff
        )
        weights = np.concatenate([left, right])
        norm = float(np.logaddexp(bank.log_normalizer + diag.log_ratio, logsumexp(right)))
        w = np.exp(weights - norm)
        _, sigma, neff = target_sigma_met(float(w.sum()), float(w @ w), n_tot, None)
        fraction = float(w[:n].sum())
        self._extr_keep(0.0, cp.asarray(w[:n]), (*fixed, y))
        self._extr_keep(fraction, cp.asarray(w[n:]), (*fresh, z))
        self._diagnostic = dict(
            source=list(key),
            bank=digest,
            logz=bank.log_normalizer,
            fraction=fraction,
            ess_fraction=diag.ess_fraction,
            max_weight=diag.max_weight,
            setup_s=build,
        )
        return norm, sigma, neff, t_like, n_tot
