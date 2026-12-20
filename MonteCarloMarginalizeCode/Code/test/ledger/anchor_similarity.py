"""Offline resident screen only. Never registered as a certifying backend."""
import time

import numpy as np

from RIFT.ledger.backends.cupy_anchor import CupyLocalAnchorBackend


def unit(x):
    x = np.asarray(x)
    norm = np.linalg.norm(x)
    if x.ndim != 1 or not np.isfinite(norm) or norm <= 0:
        raise ValueError("invalid signature")
    return x / norm


def response(log_likelihood, log_prior_over_q):
    """Square root of the posterior mass on common independent probes."""
    x = np.asarray(log_likelihood) + np.asarray(log_prior_over_q)
    return unit(np.exp(0.5 * (x - np.max(x))))


def waveform(modes):
    """Fixed phase and epoch, equal spectral weights across all modes."""
    keys = tuple(sorted(modes))
    return keys, unit(np.concatenate([modes[k].data.data for k in keys]))


def similarities(target, sources):
    # Preserve the real phase-sensitive overlap, including relative mode phases.
    if any(k != target[0] or x.shape != target[1].shape for k, x in sources):
        raise ValueError("different mode or probe grids")
    return [float(np.vdot(x, target[1]).real) for _, x in sources]


def allocation(affinity, total):
    """Select the bank size before consuming any estimator draws."""
    if not 0 <= affinity <= 1 + 1e-12 or total < 8 or total % 4:
        raise ValueError("invalid affinity or draw count")
    if affinity < .25:
        return 0
    return total // (4 if affinity < .40 else 2)


class ScreenBackend(CupyLocalAnchorBackend):
    """Reuse the local-bank estimator, changing only the choice of source."""

    def __init__(self, selector, refs):
        super().__init__()
        if selector not in ("waveform", "detector", "quarter", "adaptive"):
            raise ValueError("unknown selector")
        self.probe_seed = 20261224
        self.selector = selector
        self.refs = refs
        self.signatures = []
        self.probes = None

    def signature(self, point, packed=None):
        if self.selector == "waveform":
            from RIFT import lalsimutils
            from RIFT.ledger.backends._cpu_precompute import _make_waveform_params

            cfg = dict(self._event_cfg, **self._lease_overrides)
            # This validation fixture has a 4 s segment at 2048 Hz.
            if self._deltaT != 1 / 2048:
                raise ValueError("unexpected sample rate")
            params = _make_waveform_params(point, cfg, self._deltaT, 0.25)
            modes, _ = lalsimutils.std_and_conj_hlmoff(
                params, cfg["l_max"], **cfg["extra_waveform_kwargs"])
            return waveform(modes)
        if self.probes is None:
            self.probes = self._draw_2d_sky_tile_cp(
                8192, self._cp.random.default_rng(self.probe_seed))
        if packed is None:
            packed, _ = self._pool.precompute_one(
                point, lease_overrides=self._lease_overrides)
            if "_error" in packed:
                raise RuntimeError(packed["_error"])
        ln_l = self._eval_uploaded_tile(
            self._upload_packed_once(packed), *self.probes[:5])
        return (), response(ln_l.get(), self.probes[5].get())

    def nearest(self, point):
        return self.refs.sources[int(np.argmax(self.scores))]

    def _anchor_count(self, n_tot):
        if self.selector == "adaptive":
            return allocation(max(self.scores), n_tot)
        if self.selector == "quarter":
            return n_tot // 4
        return super()._anchor_count(n_tot)

    def _integrate_2d_sky_tiled(self, pk, key_seed, n_tot):
        if self._extr_rng is None or self._active_key[0] != 5:
            raise ValueError("screen requires frozen version 5")
        start = time.monotonic()
        if not self.signatures:
            self.signatures = [self.signature(p) for _, p, _ in self.refs.sources]
        self.scores = similarities(self.signature(self._point, pk), self.signatures)
        self._references[5] = self
        selection = time.monotonic() - start
        count = self._anchor_count(n_tot)
        if count == 0:
            from RIFT.ledger.backends.cupy_noloop import CupyNoLoop2DSkyBackend

            result = CupyNoLoop2DSkyBackend._integrate_2d_sky_tiled(self, pk, key_seed, n_tot)
            self._diagnostic = dict(fraction=0., setup_s=0.)
        else:
            result = super()._integrate_2d_sky_tiled(pk, key_seed, n_tot)
        self._diagnostic["count"] = count
        self._diagnostic.update(selection_s=selection, scores=self.scores)
        return result
