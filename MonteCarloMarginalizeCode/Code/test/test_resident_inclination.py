"""Exercise the tiled row reducer with known sky weights and physical angles."""
import json
import math
from types import SimpleNamespace

import numpy as np
import pytest
from scipy.special import logsumexp

from RIFT.ledger.backends.cupy_noloop import (
    CupyNoLoop2DSkyBackend, _InclinationBranches, cupy_settings,
)


def _run(incl, scores, sky, *, enabled=True, tile=3, stop=False, thin=False):
    """Use the actual integrate_point and tile loop, with deterministic inputs."""
    backend = CupyNoLoop2DSkyBackend()
    backend._cp = SimpleNamespace(**{k: getattr(np, k) for k in dir(np) if not k.startswith("_")})
    backend._cp.cuda = SimpleNamespace(Stream=SimpleNamespace(null=SimpleNamespace(synchronize=lambda: None)))
    backend._pool = object()
    backend._event_cfg = {"manual_logarithm_offset": 17.}
    backend._sky_prop = SimpleNamespace(is_fitted=True)
    backend._R_net_cp = np.eye(3)
    backend._b_tile = tile
    backend._inclination_branches = enabled
    backend._fetch_packed = lambda row: ({}, 0.)
    backend._upload_packed_once = lambda pk: None
    if stop:
        backend._target_sigma = .1
        backend._target_min_draws = 12
    if thin:
        backend._keeps_extrinsic = lambda version: True
        # Keep a single point from the last tile. This cannot reconstruct both sides.
        backend._extr_keep = lambda old, weights, xs: setattr(backend, "_row_extr", {"incl": [float(xs[3][-1])]})
    start = 0

    def draw(n, rng):
        nonlocal start
        ix = np.arange(start, start+n)
        start += n
        return ix, ix, ix, np.asarray(incl)[ix], ix, np.asarray(sky)[ix]

    backend._draw_2d_sky_tile_cp = draw
    backend._eval_uploaded_tile = lambda pk, ix, *rest: np.asarray(scores)[ix]
    return backend.integrate_point([1.] * 8, (1, 0, 0), 42, len(incl))


@pytest.mark.parametrize("tile", [1, 3, 7])
def test_corrected_moments_before_thinning(tile):
    incl = np.array([0., 2., np.pi, .1, np.pi/2, 1., .2])
    scores = np.array([-80., -np.inf, 5., 21., 2., 17., 18.])
    sky = np.array([1., .2, 12., -5., 13., 1., .5])
    ref = _run(incl, scores, sky, tile=tile, enabled=False)
    assert "inclination_branches" not in ref
    row = _run(incl, scores, sky, tile=tile, thin=True)
    assert row["status"] == "OK" and len(row["extrinsic"]["incl"]) == 1
    for name in ("lnL", "sigma", "effsamp", "ntotal"):
        assert row[name] == ref[name]
    branches = row["inclination_branches"]
    for name, mask in [("positive", incl < np.pi/2), ("negative", incl >= np.pi/2)]:
        logs = (scores + sky)[mask] - 17.
        assert branches[name]["count"] == mask.sum()
        assert branches[name]["lnL"] == pytest.approx(logsumexp(logs)-np.log(len(incl)))
        assert branches[name]["ess"] == pytest.approx(np.exp(2*logsumexp(logs)-logsumexp(2*logs)))
    assert logsumexp([v["lnL"] for v in branches.values()]) == pytest.approx(ref["lnL"])


def test_extreme_dynamic_range_and_empty_support():
    row = _run([0., math.pi], [1000., -1000.], [0., 0.])
    weak = row["inclination_branches"]["negative"]
    assert weak["lnL"] == pytest.approx(-1017.-math.log(2.)) and weak["ess"] == 1.
    for incl, count in [(0., 0), (math.pi, 1)]:
        row = _run([0., incl], [0., -np.inf], [0., 0.], tile=1)
        assert row["inclination_branches"]["negative"] == {"lnL": None, "ess": 0., "count": count}
        json.dumps(row, allow_nan=False)


def test_early_stop_uses_executed_draw_count():
    row = _run([0., 2.]*14, [17.]*28, [0.]*28, tile=6, stop=True)
    assert row["ntotal"] == 12
    for side in row["inclination_branches"].values():
        assert side["count"] == 6 and side["ess"] == 6
        assert side["lnL"] == pytest.approx(-math.log(2.))


@pytest.mark.parametrize("bad", [(0., np.nan, 0.), (0., np.inf, 0.), (np.nan, 0., 0.),
                                 (3.2, 0., 0.), (0., 0., -np.inf)])
def test_invalid_draw_fails_row(bad):
    incl, score, sky = bad
    row = _run([0., incl], [0., score], [0., sky])
    assert row["status"] == "FAILED" and "inclination_branches" not in row


def test_setting_is_opt_in_and_rejects_unsupported_integrators():
    assert "inclination_branches" not in cupy_settings({})
    assert cupy_settings({"inclination_branches": True})["inclination_branches"]
    for bad in ({"sky_proposal": "none"}, {"integrator": "fused"}, {"inclination_branches": "false"}):
        with pytest.raises(ValueError, match="inclination_branches"):
            cupy_settings({"inclination_branches": True, **bad})


def test_cupy_reducer_when_device_present():
    cp = pytest.importorskip("cupy")
    if cp.cuda.runtime.getDeviceCount() < 1:
        pytest.skip("GPU required")
    acc = _InclinationBranches(cp)
    acc.add(cp.asarray([.1, np.pi, .2]), cp.asarray([1., -900., 1.]), cp.zeros(3))
    result = acc.result(3, 1.)
    assert result["negative"]["lnL"] == pytest.approx(-901.-math.log(3.))
    assert result["positive"]["ess"] == 2.
