"""Tests of the adaptive in-plane spin proposal (RIFT/ledger/inplane.py)."""
import json
import os

import numpy as np
import pytest
from scipy import special

from RIFT.ledger import controller, inplane, mu_coords, proposal
from RIFT.ledger.space import Box, to_grid

BOX = dict(mc_range=(26.0, 30.0), eta_range=(0.15, 0.25), chi_max=0.99)


def _box(prior="precessing"):
    return Box(spin_prior=prior, inplane_block="adaptive", **BOX)


def _prior_rows(box, n, seed=0):
    return np.array([box.prior_A(u) for u in np.random.default_rng(seed).random((n, box.a_uniforms))])


def _proposal(box, w_broad=0.3):
    rng = np.random.default_rng(3)
    a = _prior_rows(box, 3000, 1)
    ln_l = -0.5 * ((a[:, 0] - 28.0) / 0.5) ** 2 - 0.5 * (a[:, 4] / 0.3) ** 2
    broad, _ = inplane.broad_fit(a, box.ln_prior_A(a) + ln_l, box.ln_prior_A(a), 0.1, 5, "mu")
    x = inplane.to_x(a[np.argsort(-ln_l)[:2]])
    chol = np.diag([0.02, 0.05, 0.05, 0.2, 0.2, 0.2, 0.3, 0.3]) @ (np.eye(8) + 0.2 * np.tril(rng.normal(size=(8, 8)), -1))
    return inplane.InplaneProposal(broad, box, w_broad, [2.0, 1.0], x, [np.tril(chol)] * 2, [0.0, 5.0], seed=9)


@pytest.mark.parametrize("prior", ["precessing", "precessing-volumetric"])
def test_prior_is_the_two_block_prior(prior):
    box, n = _box(prior), 200000
    a = np.column_stack([np.full(n, 28.0), np.full(n, 0.2), np.full(n, 0.3), np.full(n, -0.4),
                         np.random.default_rng(1).uniform(-0.99, 0.99, (n, 4))])
    w = np.exp(box.ln_prior_inplane(a)) * 1.98 ** 4
    assert abs(w.mean() - 1.0) < 4 * w.std() / np.sqrt(n)
    u = np.random.default_rng(2).random(box.a_uniforms)
    row, four = box.prior_A(u), box.four
    old = to_grid(four.prior_A(u[:6]), four.draw_B(four.prior_A(u[:6]), u[6:]))
    np.testing.assert_allclose(to_grid(row, box.draw_B(row, np.empty((1, 0)))), old, rtol=1e-13, atol=1e-13)
    outside = np.array([[28.0, 0.2, 0.9, 0.1, 0.6, 0.0, 0.0, 0.0]])
    assert box.ln_prior_A(outside)[0] == -np.inf


def test_vector_inverse_matches_the_scalar_one():
    a = _prior_rows(_box(), 300)
    u = mu_coords.to_u(a[:, :4])
    np.testing.assert_allclose(mu_coords.from_u_rows(u, 13.0, 60.0), a[:, :4], atol=1e-10)
    np.testing.assert_allclose(mu_coords.from_u_rows(u, 13.0, 60.0), [mu_coords.from_u(v) for v in u], atol=1e-10)
    assert np.isnan(mu_coords.from_u_rows(u, 100.0, 200.0)).all()


@pytest.mark.parametrize("coords", ["mc", "mu"])
def test_proposal_density_matches_its_draws(coords):
    """Draws of q reweighted to a narrower copy of each of its components have that copy's mass and moments.
    One centre lies near delta = 0, where the fold matters, and one component is a Student-t."""
    box, n = _box(), 24000
    rng = np.random.default_rng(3)
    a = _prior_rows(box, 3000, 1)
    ln_l = -0.5 * ((a[:, 0] - 28.0) / 0.5) ** 2 - 0.5 * (a[:, 4] / 0.3) ** 2
    broad, _ = inplane.broad_fit(a, box.ln_prior_A(a) + ln_l, box.ln_prior_A(a), 0.1, 5, coords)
    x = inplane.to_x(np.array([[28.0, 0.02, 0.1, 0.1, 0.3, 0.1, 0.0, 0.2], [28.5, 0.2, 0.0, 0.2, -0.4, 0.2, 0.1, -0.3]]))
    chol = np.diag([0.02, 0.05, 0.05, 0.12, 0.1, 0.1, 0.12, 0.12]) @ (np.eye(8) + 0.2 * np.tril(rng.normal(size=(8, 8)), -1))
    prop = inplane.InplaneProposal(broad, box, 0.2, [1.0, 1.0, 1.0], np.vstack([x, x[:1]]), [chol] * 3, [0.0, 5.0, 5.0],
                                   seed=9, free2=[False, False, True])
    a = np.array([prop.draw(s, i)[0] for s in range(4) for i in range(n // 4)])
    ok = np.isfinite(inplane.ln_prior(box, a))
    xa, base = inplane.to_x(a[ok]), mu_coords.ln_jacobian(a[ok][:, :4]) - prop.ln_q(a[ok])
    for c in x:
        for scale in (0.7, 1.0):                             # 1.0 reaches the tail that tells a t from a Gaussian
            f = np.zeros(n)
            f[ok] = np.exp(np.logaddexp(inplane.ln_normal(xa, c, scale * chol), inplane.ln_normal(xa * inplane.FOLD, c, scale * chol)) + base)
            y = c + scale * rng.standard_normal((200000, 8)) @ chol.T
            y[:, 1] = np.abs(y[:, 1])
            inside = np.isfinite(inplane.ln_prior(box, inplane.from_x(y, box)))
            assert f.sum() ** 2 / np.sum(f ** 2) > 500
            mid = np.median(y[inside], axis=0)
            for k in range(-1, 8):
                g = np.zeros(n)
                g[ok] = f[ok] * (1.0 if k < 0 else xa[:, k] < mid[k])
                m = inside * (1.0 if k < 0 else y[:, k] < mid[k])
                assert abs(g.mean() - m.mean()) < 4.5 * np.hypot(g.std() / n ** 0.5, m.std() / len(m) ** 0.5), (scale, k)
    back = proposal.proposal_from_json(json.loads(json.dumps(prop.to_json())), box)
    np.testing.assert_array_equal(back.ln_q(a[ok]), prop.ln_q(a[ok]))
    np.testing.assert_array_equal(back.draw(2, 17)[0], prop.draw(2, 17)[0])


def test_free_secondary_component_follows_the_prior_there():
    """Draws of a free2 component alone: s2x^2 + s2y^2 given s2z has the prior's distribution, and q is its density."""
    box = _box()
    prop = _proposal(box, 1e-9)
    prop.free2 = np.array([True, True])
    a = np.array([prop.draw(1, i)[0] for i in range(6000)])
    a = a[np.isfinite(a).all(axis=1)]
    sz, r2 = np.abs(a[:, 3]), a[:, 6] ** 2 + a[:, 7] ** 2
    u = np.log1p(r2 / sz ** 2) / (2 * np.log(box.chi_max / sz))                       # uniform under the prior
    assert abs(np.mean(u) - 0.5) < 4 / np.sqrt(12 * len(u)) and abs(np.mean(u < 0.25) - 0.25) < 4 * np.sqrt(0.1875 / len(u))
    x, lq = inplane.to_x(a), prop.ln_q(a) - mu_coords.ln_jacobian(a[:, :4])
    b = a.copy()
    b[:, 6:] *= 0.5                                       # only the prior factor may change
    np.testing.assert_allclose(lq - (prop.ln_q(b) - mu_coords.ln_jacobian(b[:, :4])),
                               box.ln_prior_inplane(a, (1,)) - box.ln_prior_inplane(b, (1,)), atol=1e-3)
    assert x.shape[1] == 8


def test_student_draws_have_student_tails():
    """The radius of the t component's draws: a Gaussian would almost never pass 6."""
    box = _box()
    prop = _proposal(box, 1e-9)
    prop.weights, prop._cum = np.array([1e-12, 1.0]), np.array([1e-12, 1.0])
    x = np.array([prop.draw(0, i)[0] for i in range(3000)])
    x = inplane.to_x(x[np.isfinite(x).all(axis=1) & (x[:, 1] > 0)])
    far = [np.linalg.norm(np.linalg.solve(prop.chols[1], v - prop.means[1])) > 6.0 for v in x]
    assert 0.02 < np.mean(far) < 0.2


def test_weight_is_bounded_by_the_broad_scheme():
    box = _box()
    prop, a = _proposal(box, 0.25), _prior_rows(box, 2000, 11)
    assert np.all(prop.ln_q(a) >= np.log(0.25) + prop.ln_broad(a) - 1e-12)


def _peak(a):
    x, c = inplane.to_x(a), inplane.to_x(np.array([[28.4, 0.1, 0.1, 0.1, 0.5, 0.2, -0.2, -0.3]]))
    return 5.0 - 0.5 * np.sum(((x - c) / [0.02, 0.06, 0.06, 0.2, 0.15, 0.15, 0.3, 0.3]) ** 2, axis=1)


def _search(plan, f, n_streams=4, stop=None):
    """Run a search version as the controller does: the plan grows by generations and is read back shuffled."""
    past, whole = [], []
    while plan.more(past) and len(past) != stop:
        g = len(past)
        pl = plan.rows(n_streams, past)
        assert pl["index"].min() == g * plan.per_stream(n_streams) and np.all(pl["ln_pq"] == -np.inf)
        lnl = np.full(len(pl["ok"]), np.nan)
        lnl[pl["ok"]] = f(pl["a"][pl["ok"]])
        whole.append((pl, lnl))
        joined = {k: np.concatenate([w[0][k] for w in whole]) for k in pl}
        shuffled = np.lexsort((joined["index"], joined["stream"]))           # as Run.plan returns it
        past = plan.past({k: v[shuffled] for k, v in joined.items()}, np.concatenate([w[1] for w in whole])[shuffled],
                         np.zeros(len(shuffled)), n_streams)
        assert len(past) == g + 1
    return past


def _reread(plan, box):
    return proposal.proposal_from_json(json.loads(json.dumps(plan.to_json())), box)


def test_climb_finds_a_peak_and_resumes_from_its_records():
    box = _box()
    a = _prior_rows(box, 1500, 4)
    plan, info = inplane.plan_climb(a, _peak(a), box, 77)
    assert info["climbs"] == len(plan.starts) == inplane.SCOUTS
    past = _search(plan, _peak)
    assert len(past) == inplane.GENERATIONS and max(y.max() for _, y in past) > _peak(a).max() + 1.0
    again = _reread(plan, box)
    for g in range(len(past)):
        np.testing.assert_array_equal(again.points(past[:g]), past[g][0])


def test_noisy_rows_do_not_steer_a_climb():
    box = _box()
    a = _prior_rows(box, 1500, 4)
    plan, _ = inplane.plan_climb(a, _peak(a), box, 77)
    pl = plan.rows(4, [])
    lnl, sigma = _peak(pl["a"]), np.full(len(pl["ok"]), 0.1)
    lnl[7], sigma[7] = lnl.max() + 1.0, 1.0                              # one draw carries this row's integral
    ((x, y),) = plan.past(pl, lnl, sigma, 4)
    assert np.argmax(lnl) == 7 and np.isclose(y.max(), np.delete(lnl, 7).max() - 0.2)
    np.testing.assert_array_equal(x, plan.points([]))                    # back in the order `points` uses
    sigma[7] = np.inf
    assert plan.past(pl, lnl, sigma, 4)[0][1].min() == -np.inf


def test_scouts_start_apart_and_in_plan_order():
    """The engine fits the sky proposal at the first 8 rows of the plan: they must not come from one climb."""
    box = _box()
    a = _prior_rows(box, 6000, 4)
    y = _peak(a)
    plan, _ = inplane.plan_climb(a, y, box, 77)
    pl, n = plan.rows(4, []), inplane.SCOUTS
    lead = np.lexsort((pl["stream"], pl["index"]))[:n]
    np.testing.assert_allclose(inplane.to_x(pl["a"][lead]), inplane.to_x(inplane.from_chart(plan.starts, box)), atol=1e-9)
    np.testing.assert_allclose(inplane.to_x(pl["a"][lead[:1]]), inplane.to_x(a[[np.argmax(y)]]), atol=1e-6)
    c = plan.starts[:, :4] / inplane.to_chart(a)[:, :4].std(axis=0)
    assert min(np.linalg.norm(c[i] - c[j]) for i in range(n) for j in range(i)) > inplane.SCOUT_APART


def test_climb_survives_failed_rows():
    box = _box()
    a = _prior_rows(box, 1500, 4)
    plan, _ = inplane.plan_climb(a, _peak(a), box, 77)
    first = plan.points([])
    second = plan.points([(first, np.full(len(first), -np.inf))])
    assert np.isfinite(inplane.ln_prior(box, second)).all()


def _ridge(a):
    """ln L of a ridge in the secondary's in-plane azimuth, flat over the whole circle at a size of 0.5."""
    x = inplane.to_x(a)
    c = inplane.to_x(np.array([[28.4, 0.1, 0.1, 0.1, 0.5, 0.2, 0.0, 0.0]]))
    main = -0.5 * np.sum(((x - c)[:, :6] / [0.02, 0.06, 0.06, 0.2, 0.15, 0.15]) ** 2, axis=1)
    return main - 0.5 * ((np.hypot(x[:, 6], x[:, 7]) - 0.5) / 0.08) ** 2


def _fill_start(box):
    """Rows of the prior, and a cluster on one side of the ridge such as a climb leaves."""
    rng = np.random.default_rng(9)
    x = inplane.to_x(np.array([[28.4, 0.1, 0.1, 0.1, 0.5, 0.2, 0.0, 0.0]])) + rng.standard_normal((1500, 8)) * (
        np.array([0.02, 0.06, 0.06, 0.2, 0.15, 0.15, 0.0, 0.0]))
    t = rng.normal(0.0, 0.5, 1500)
    x[:, 1], x[:, 6], x[:, 7] = np.abs(x[:, 1]), 0.5 * np.cos(t), 0.5 * np.sin(t)
    a = np.vstack([_prior_rows(box, 1500, 4), inplane.from_x(x, box)])
    return a[np.isfinite(inplane.ln_prior(box, a))]


def test_fill_follows_a_ridge_past_its_evaluated_part(monkeypatch):
    monkeypatch.setattr(inplane, "NETS", 1)
    box = _box()
    a = _fill_start(box)
    far = lambda a: (np.abs(np.arctan2(a[:, 7], a[:, 6])) > 2.3) & (_ridge(a) > -6.0)
    assert far(a).sum() == 0
    plan, info = inplane.plan_fill(a, _ridge(a), np.zeros(len(a)), box, 3)
    assert info["stage"] == "climb"
    past = _search(plan, _ridge, stop=6)
    assert sum(far(p).sum() for p, _ in past) >= 10
    again = _reread(plan, box)
    np.testing.assert_array_equal(again.points(past[:2]), past[2][0])                  # from the files alone
    x = inplane.to_x(past[2][0])                                                       # rows of a batch stay apart
    assert min(np.linalg.norm(x[i] - x[:i], axis=1).min() for i in range(1, 100)) > 1e-3


def test_fill_begins_with_rows_near_the_peak_and_leaves_out_noise(monkeypatch):
    monkeypatch.setattr(inplane, "NETS", 1)
    box = _box()
    a = _fill_start(box)
    y = _ridge(a)
    plan, _ = inplane.plan_fill(a, y, np.zeros(len(a)), box, 3)
    pl = plan.rows(4, [])
    lead = np.lexsort((pl["stream"], pl["index"]))[:8]                       # where the engine fits the sky proposal
    assert _ridge(pl["a"][lead]).min() > y.max() - 6.0 and np.array_equal(pl["a"][lead[0]], a[np.argmax(y)])
    lnl, sigma = _ridge(pl["a"]), np.full(len(pl["ok"]), 0.1)
    lnl[lead[3]], sigma[lead[3]] = 50.0, 0.6
    ((_, got),) = plan.past(pl, lnl, sigma, 4)
    assert got[3] == -np.inf and np.isfinite(np.delete(got, 3)).all()
    assert len(plan.rows(3, [])["ok"]) == 3 * plan.per_stream(3) >= inplane.FILL_ROWS        # streams that do not divide
    none = plan.points([(pl["a"], np.full(len(pl["a"]), -np.inf))])                   # a batch that failed throughout
    assert np.isfinite(inplane.ln_prior(box, none[np.isfinite(none[:, 0])])).all()


def test_one_wrong_row_does_not_switch_the_fill_off(monkeypatch):
    """A row that reads 40 too high and has not converged, from any version, is no level for the others."""
    monkeypatch.setattr(inplane, "NETS", 1)
    box = _box()
    a = _fill_start(box)
    y, sigma = _ridge(a), np.full(len(a), 0.1)
    y[5], sigma[5] = 40.0, 3.0
    plan, info = inplane.plan_fill(a, y, sigma, box, 3)
    assert info["lnL_start"] < 1.0 and np.array_equal(plan.lost, a[[5]])
    b = plan.points([])
    assert np.isfinite(b).all() and np.median(_ridge(b)) > -40.0
    with pytest.raises(ValueError, match="converged"):
        inplane.plan_fill(a, y, np.full(len(a), 3.0), box, 3)
    none = (np.full((inplane.FILL_ROWS, 8), np.nan), np.full(inplane.FILL_ROWS, -np.inf))
    assert plan.more([(b, _ridge(b))]) and plan.more([(b, _ridge(b)), none])
    assert not plan.more([(b, _ridge(b)), none, none])                                  # no candidate left: the end


def plan_without(plan, first, y):
    """The second batch of a plan that has not heard of the first's failures."""
    return inplane.spread(plan.a, plan.ln_l, plan.box, plan.seed + 1, inplane.FILL_ROWS)


def test_fit_keeps_enough_rows_when_one_stands_far_above():
    box = _box()
    a = _fill_start(box)
    y = _ridge(a)
    y[0] = y.max() + 400.0
    assert np.isfinite(inplane.LnLFit(a, y, 1)(a[:5])).all()


def test_fill_keeps_away_from_points_that_failed(monkeypatch):
    monkeypatch.setattr(inplane, "NETS", 1)
    box = _box()
    a = _fill_start(box)
    y = _ridge(a)
    plan, _ = inplane.plan_fill(a, y, np.zeros(len(a)), box, 3)
    first = plan.points([])
    second = plan.points([(first, np.where(np.arange(len(first)) < 8, _ridge(first), -np.inf))])
    w = np.exp(0.25 * (y - y.max()))
    x = inplane.to_x(a)
    sd = np.maximum(np.sqrt(w / w.sum() @ (x - w / w.sum() @ x) ** 2), 1e-9)
    z, far = inplane.to_x(second) / sd, inplane.to_x(first[8:]) / sd
    gap = np.array([np.linalg.norm(far - q, axis=1).min() for q in z])
    # the closest pair of a batch that keeps clear of them is far wider than chance would leave it
    chance = np.array([np.linalg.norm(far - q, axis=1).min() for q in inplane.to_x(plan_without(plan, first, y)) / sd])
    assert gap.min() > 2.0 * chance.min()


def test_coverage_names_a_missed_region():
    """A row in a region of high ln L where q is small holds a large share, though it is not a draw."""
    box = _box()
    prop, a = _proposal(box), _prior_rows(box, 500, 12)
    far = np.array([[29.9, 0.3, -0.5, 0.2, -0.7, 0.3, 0.5, 0.5]])
    rows = np.vstack([a, far])
    ln_pl = box.ln_prior_A(rows) + np.append(np.full(500, -30.0), 8.0)
    share = inplane.coverage(rows, ln_pl, prop, ln_z=-6.0, n_round=1500)
    assert np.argmax(share) == 500 and share[500] > inplane.COVER_MAX


def _small(monkeypatch):
    monkeypatch.setattr(inplane, "CLOUD", 2000)
    monkeypatch.setattr(inplane, "NETS", 1)


def _shaped_inputs(box):
    a = _prior_rows(box, 6000, 21)
    a = a[_peak(a) > -400.0]
    learn = np.arange(len(a)) % 4 != 0
    return a, _peak(a), learn


def test_climb_rows_do_not_touch_the_weights(monkeypatch):
    """Changing ln L of the rows that are not draws leaves every weighted quantity as it was."""
    _small(monkeypatch)
    box = _box()
    a, y, learn = _shaped_inputs(box)
    prior = proposal.PriorProposal(box, 1)
    fits = []
    for shift in (0.0, -3.0):
        z = np.where(learn, y, y + shift)
        prop, info = inplane.shaped_version(a, z, learn, box.ln_prior_A(a[learn]), len(a), [prior], box, 5, "mu", 1500)
        fits.append((info, prop.broad.to_json()))
    assert fits[0][1] == fits[1][1]
    for k in ("beta", "n_eff_all", "k_hat_all", "learn_rows"):
        assert fits[0][0][k] == fits[1][0][k]
    assert fits[0][0]["learn_rows"] == learn.sum()


def test_a_climb_row_in_a_missed_region_gets_a_component(monkeypatch):
    """One row that is not a draw, far from the rest and with a large ln L: the fit must cover it."""
    _small(monkeypatch)
    box = _box()
    a, y, learn = _shaped_inputs(box)
    far = np.array([[29.6, 0.35, -0.5, 0.3, -0.7, 0.4, 0.5, 0.5]])
    a, y, learn = np.vstack([a, far]), np.append(y, y.max() + 1.0), np.append(learn, False)
    args = (a, y, learn, box.ln_prior_A(a[learn]), len(a), [proposal.PriorProposal(box, 1)], box, 5, "mu", 1500)
    _, info = inplane.shaped_version(*args)
    assert info["added"] >= 1 and info["cover"] < inplane.COVER_MAX
    monkeypatch.setattr(inplane, "MAX_ADDED", 0)
    monkeypatch.setattr(inplane, "W_LOCAL", 1e-6)
    _, info = inplane.shaped_version(*args)
    assert info["cover"] > inplane.COVER_MAX


def test_shaped_fit_does_not_depend_on_threads(monkeypatch):
    from threadpoolctl import threadpool_limits
    _small(monkeypatch)
    box = _box()
    a, y, learn = _shaped_inputs(box)
    out = []
    for n in (1, 2):
        with threadpool_limits(n):
            out.append(inplane.shaped_version(a, y, learn, box.ln_prior_A(a[learn]), len(a),
                                              [proposal.PriorProposal(box, 1)], box, 5, "mu", 1500)[0].to_json())
    assert out[0] == out[1]


def test_frozen_needs_a_tested_shape_and_coverage():
    ok = dict(stage="shaped", k_hat_own=0.2, k_hat_all=0.3, beta=1.0, cover=0.02)
    done = [dict(stage="shaped")] * inplane.MIN_SHAPED
    assert inplane.frozen(done + [ok]) and not inplane.frozen(done[1:] + [ok])
    for bad in (dict(cover=0.5), dict(k_hat_own=0.8), dict(k_hat_all=0.9), dict(beta=0.5), dict(stage="broad")):
        assert not inplane.frozen(done + [dict(ok, **bad)])
    shut = dict(stage="shaped", frozen=True)                                 # a closed round: its rows set the pooled tail
    heavy = dict(ok, k_hat_all=0.9)
    assert inplane.frozen(done + [shut, ok]) and not inplane.frozen(done + [shut, heavy])      # nothing new tested yet
    assert not inplane.frozen(done + [shut, dict(stage="shaped"), shut, heavy])
    after = done + [shut, dict(stage="shaped")]
    assert inplane.frozen(after + [dict(ok, k_hat_all=0.9)])
    for bad in (dict(cover=0.5), dict(k_hat_own=0.8), dict(beta=0.5)):
        assert not inplane.frozen(after + [dict(ok, **bad)])
    assert inplane.frozen(done + [ok, heavy], "own-twice") and not inplane.frozen(done + [ok, heavy])
    for before in (dict(ok, k_hat_own=0.8), dict(ok, stage="broad"), dict(ok, frozen=True)):   # a closed round is no pass
        assert not inplane.frozen(done + [before, heavy], "own-twice")
    assert not inplane.frozen(done + [ok, dict(heavy, k_hat_own=0.8)], "own-twice")
    untested = dict(ok)
    del untested["k_hat_own"]
    assert not inplane.frozen(done + [untested])


def test_configuration():
    box = Box(**BOX)
    assert controller.configure(box)["inplane_block"] == "prior"
    controller.configure(box, inplane_block="adaptive")
    with pytest.raises(ValueError, match="climb_after"):
        controller.configure(box, inplane_block="adaptive", climb_after=7)                      # of 12: climb, fill, three shaped, a freeze
    with pytest.raises(ValueError, match="max_refits needs max_learn_versions of at least 13"):
        controller.configure(box, inplane_block="adaptive", max_refits=1)
    controller.configure(box, inplane_block="adaptive", max_refits=1, max_learn_versions=13)
    for plan in (inplane.ClimbPlan(box, [np.zeros(8)], np.ones(8), 1), inplane.FillPlan(box, np.zeros((1, 8)), [0.0], 1)):
        old = plan.to_json()
        del old["layout"]
        with pytest.raises(ValueError, match="written by other code"):
            type(plan).from_json(old, box)
    assert controller.configure(box, inplane_block="adaptive", climb_after=6)["climb_after"] == 6
    assert controller.configure(box, inplane_block="adaptive", inplane_freeze="own-twice")["inplane_freeze"] == "own-twice"
    for bad in (dict(inplane_block="adaptive", inplane_freeze="x"), dict(inplane_freeze="own-twice")):
        with pytest.raises(ValueError, match="inplane_freeze"):
            controller.configure(box, **bad)
    for kw in (dict(spin_prior="aligned-uniform"), dict(lambda1_range=(0, 100)), dict(ecc_range=(0.0, 0.2))):
        with pytest.raises(ValueError, match="inplane_block"):
            controller.configure(Box(**BOX, **kw), inplane_block="adaptive")


def _drive(path, fate):
    """Tick a run to its end with `_peak` as ln L.  fate(version, whether it searches, index): (fails, has not converged)."""
    for _ in range(80):
        act = controller.tick(controller.Run(path))
        if act["action"] in ("done", "failed"):
            break
        for lease in act.get("leases", ()):
            keys = json.load(open(lease["keys"]))
            climb = controller.Run(path).artifacts()[-1]["kind"] == "climb"
            assert keys["n_max_samples"] == (25000 if climb else 400000)
            g = np.loadtxt(lease["lease"], comments="#", ndmin=2)[:, 2:]
            a = np.column_stack([(g[:, 0] * g[:, 1]) ** 0.6 / (g[:, 0] + g[:, 1]) ** 0.2, (g[:, 0] - g[:, 1]) / (g[:, 0] + g[:, 1]),
                                 g[:, 4], g[:, 7], g[:, 2], g[:, 3], g[:, 5], g[:, 6]])
            with open(lease["shard"], "a") as f:
                for (s, i), y, p in zip(keys["keys"], _peak(a), g):
                    bad, loose = fate(keys["version"], climb, i)
                    f.write(json.dumps(dict(v=keys["version"], s=s, i=i, status="FAILED" if bad else "OK",
                                            lnL=None if bad else float(y) + 6.0 * loose, sigma=1.0 if loose else 0.01, effsamp=1e4,
                                            ntotal=1, point=p.tolist())) + "\n")
    return act


@pytest.mark.parametrize("fate, reason, batches", [
    (lambda v, climb, i: (v == 3, False), "version 3: ", 2),                  # a fill whose rows all fail stops early
    (lambda v, climb, i: (False, True), "converged evaluations are needed", 0)])
def test_a_search_that_cannot_go_on_fails_with_a_reason(tmp_path, monkeypatch, fate, reason, batches):
    monkeypatch.setattr(inplane, "FILL_ROWS", 400)
    monkeypatch.setattr(inplane, "NETS", 1)
    path = str(tmp_path / "run")
    controller.init(path, Box(**BOX), inplane_block="adaptive", climb_after=1, block_a_coords="mu")
    assert _drive(path, fate)["action"] == "failed"
    head = controller.Run(path).head()
    assert head["state"] == "FAILED" and reason in head["reason"]
    if batches:
        assert head["per_stream"] == batches * 100                            # of 16


def test_run_certifies_a_known_answer(tmp_path, monkeypatch):
    """The whole controller loop on a Gaussian in x, with ln Z known; then `verify` rebuilds every fit."""
    monkeypatch.setattr(inplane, "FILL_BATCHES", 4)
    monkeypatch.setattr(inplane, "FILL_ROWS", 400)
    monkeypatch.setattr(inplane, "CLOUD", 2500)
    monkeypatch.setattr(inplane, "NETS", 1)
    monkeypatch.setattr(inplane, "MIN_SHAPED", 1)
    box, sd = _box(), np.array([0.02, 0.06, 0.06, 0.2, 0.15, 0.15, 0.3, 0.3])
    path = str(tmp_path / "run")
    controller.init(path, Box(**BOX), inplane_block="adaptive", climb_after=3, block_a_coords="mu", target_n_eff=400,
                    lnz_tol=0.1, min_bin_n_eff=3)
    # of the climb's and the fill's rows half fail, which is no reason to stop, and a fifth have not converged and read high
    act = _drive(path, lambda v, climb, i: (climb and i % 2 == 0, climb and i % 5 == 1))
    run = controller.Run(path)
    kinds = [x["kind"] for x in run.artifacts()]
    first, second = (x["proposal"] for x in run.artifacts()[3:5])
    assert first["family"] == inplane.ClimbPlan.family and second["family"] == inplane.FillPlan.family
    assert act["action"] == "done" and kinds.count("climb") == 2 and kinds[3:5] == ["climb"] * 2 and kinds[-1] == "frozen"
    done = controller.load_history(run, run.artifacts(), run.ledger()[0])
    for n, h in enumerate(done):                               # each shaped fit weighed the draws only
        if (h["fit"] or {}).get("stage") == "shaped":
            got = [int((x["plan"]["ok"] & np.isfinite(x["lnl"]) & ~(x.get("sigma", 0.0) > 0.5)).sum()) for x in done[:n]]
            assert h["fit"]["rows"] == sum(got) and h["fit"]["lnL_max"] < 5.1            # none of the loose rows
            assert h["fit"]["search_rows"] == sum(k for k, x in zip(got, done) if x["kind"] == "climb")
            assert h["fit"]["climb_rows_noisy"] > 0 and np.isfinite(h["fit"]["lnL_noisy"])  # but their number is on record
            assert h["fit"]["learn_rows"] == sum(k for k, x in zip(got, done) if x["kind"] != "climb") < sum(got)
    used = lambda x: np.isfinite(x["lnl"]) & ~(x["sigma"] > 0.5)
    assert len(second["lost"]) == sum(int((x["plan"]["ok"] & ~used(x)).sum()) for x in done[:4]) > 0      # marked as taken
    late = done[4]                                             # the recorded search is the one the lower bounds give
    n = late["prop"].per_stream(4) * 4
    for noise, same in ((late["sigma"], True), (0 * late["sigma"], False)):
        past = late["prop"].past(late["plan"], late["lnl"], noise, 4)
        again = [late["prop"].points(past[:g]) for g in range(1, len(past))]
        assert all(np.array_equal(x, p[0], equal_nan=True) for x, p in zip(again, past[1:])) == same
    # ln Z: the Gaussian's volume in x times the prior averaged over it
    rng = np.random.default_rng(8)
    x = inplane.to_x(np.array([[28.4, 0.1, 0.1, 0.1, 0.5, 0.2, -0.2, -0.3]])) + sd * rng.standard_normal((200000, 8))
    x[:, 1] = np.abs(x[:, 1])
    a = inplane.from_x(x, box)
    lp = inplane.ln_prior(box, a)
    keep = np.isfinite(lp)
    h = lambda y: np.sum(-0.5 * ((y - inplane.to_x(np.array([[28.4, 0.1, 0.1, 0.1, 0.5, 0.2, -0.2, -0.3]]))) / sd) ** 2, axis=1)
    norm = np.sum(np.log(sd)) + 4 * np.log(2 * np.pi)
    q = np.logaddexp(h(x[keep]), h(x[keep] * inplane.FOLD)) - norm + mu_coords.ln_jacobian(a[keep][:, :4])
    truth = special.logsumexp(lp[keep] + _peak(a[keep]) - q) - np.log(len(x))
    cert = json.load(open(run.p("certificate.json")))["estimate"]
    assert abs(cert["lnZ"] - truth) < 4 * cert["lnZ_err"]
    lease = json.load(open(controller.replay_lease(run, 12)["keys"]))
    assert len(lease["versions"]) == 12 and not {4, 5} & set(lease["versions"])       # the climb's rows are not replayed
    os.makedirs(run.p("ctl"), exist_ok=True)
    with open(run.p("ctl", "chaos.jsonl"), "w") as f:                         # nor when an engine was killed on them
        f.write("".join(json.dumps(dict(kill="engine", lease="lease-v04-n%04d" % k, in_flight=[0, k])) + "\n" for k in range(12)))
    assert len(json.load(open(controller.replay_lease(run, 12)["keys"]))["versions"]) == 12
    before = {f: (tmp_path / "run" / "plans" / f).read_bytes() for f in os.listdir(run.p("plans"))}
    out = controller.verify(run)
    assert before == {f: (tmp_path / "run" / "plans" / f).read_bytes() for f in os.listdir(run.p("plans"))}
    assert controller.verify_status(out) == 0
    _refit_uses_the_same_freeze_rule(run, tmp_path, monkeypatch)


def _refit_uses_the_same_freeze_rule(run, tmp_path, monkeypatch):
    """The run as if it had met its draw limit, refitted where the in-plane rule says no and adapt.frozen yes."""
    import shutil
    failed, child = str(tmp_path / "failed"), str(tmp_path / "child")
    shutil.copytree(run.path, failed)
    cfg = dict(run.cfg, target_n_eff=1e5, max_frozen_per_stream=run.head()["per_stream"])
    controller.write_atomic(os.path.join(failed, "config.json"), json.dumps(cfg))
    controller.write_atomic(os.path.join(failed, "config.sha256"), controller.sha256_file(os.path.join(failed, "config.json")))
    os.remove(os.path.join(failed, "certificate.json"))
    with open(os.path.join(failed, "engine.json"), "w") as f:
        json.dump(dict(command="unused", mode="oneshot"), f)
    again = controller.Run(failed)
    again.set_head(**dict(run.head(), state="FROZEN"))
    assert controller.tick(again)["action"] == "failed"
    monkeypatch.setattr(inplane, "COVER_MAX", 0.0)
    controller.make_final(failed, child, 1e5, refit_from=failed)
    new = controller.Run(child)
    assert new.artifacts()[-1]["kind"] == "frozen" and new.artifacts()[-1]["fit"]["frozen"] is False
    arts, (rows, stat) = new.artifacts(), new.ledger()
    hist = controller.load_history(new, arts, rows, new.head())
    prop, _ = controller.fit_next(new, hist[:-1])
    assert controller.canonical(prop.to_json()) == controller.canonical(arts[-1]["proposal"])
