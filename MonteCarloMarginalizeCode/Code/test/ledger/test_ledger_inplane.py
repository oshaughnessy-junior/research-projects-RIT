"""Tests of the adaptive in-plane spin proposal (RIFT/ledger/inplane.py)."""
import json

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


def test_proposal_density_matches_its_draws():
    """E_q[p/q] = 1, and the expectation of a test function under the prior, from draws of the proposal."""
    box = _box()
    prop = _proposal(box)
    a = np.array([prop.draw(s, i)[0] for s in range(4) for i in range(5000)])
    ok = np.isfinite(inplane.ln_prior(box, a))
    lnw = np.full(len(a), -np.inf)
    lnw[ok] = box.ln_prior_A(a[ok]) - prop.ln_q(a[ok])
    lnl = np.full(len(a), -np.inf)
    lnl[ok] = -0.5 * ((a[ok, 0] - 28.0) / 0.3) ** 2 - 0.5 * ((a[ok, 4] - 0.1) / 0.2) ** 2
    p = _prior_rows(box, 60000, 7)
    want = np.exp(-0.5 * ((p[:, 0] - 28.0) / 0.3) ** 2 - 0.5 * ((p[:, 4] - 0.1) / 0.2) ** 2)
    got = np.exp(lnw + lnl)
    assert abs(got.mean() - want.mean()) < 4 * np.hypot(got.std() / len(got) ** 0.5, want.std() / len(want) ** 0.5)
    back = proposal.proposal_from_json(json.loads(json.dumps(prop.to_json())), box)
    np.testing.assert_array_equal(back.ln_q(a[ok]), prop.ln_q(a[ok]))
    np.testing.assert_array_equal(back.draw(2, 17)[0], prop.draw(2, 17)[0])


def test_weight_is_bounded_by_the_broad_scheme():
    box = _box()
    prop, a = _proposal(box, 0.25), _prior_rows(box, 2000, 11)
    assert np.all(prop.ln_q(a) >= np.log(0.25) + prop.ln_broad(a) - 1e-12)


def _peak(a):
    x, c = inplane.to_x(a), inplane.to_x(np.array([[28.4, 0.1, 0.1, 0.1, 0.5, 0.2, -0.2, -0.3]]))
    return 5.0 - 0.5 * np.sum(((x - c) / [0.02, 0.06, 0.06, 0.2, 0.15, 0.15, 0.3, 0.3]) ** 2, axis=1)


def test_climb_finds_a_peak_and_resumes_from_its_records():
    box = _box()
    a = _prior_rows(box, 1500, 4)
    plan, info = inplane.plan_climb(a, _peak(a), box, 77)
    assert info["climbs"] == len(plan.starts) >= 5
    past, whole = [], []
    while plan.climbing(past).any():
        g = len(past)
        pl = plan.rows(4, past)
        assert pl["index"].min() == g * plan.per_stream(4) and np.all(pl["ln_pq"] == -np.inf)
        lnl = np.full(len(pl["ok"]), np.nan)
        lnl[pl["ok"]] = _peak(pl["a"][pl["ok"]])
        whole.append((pl, lnl))
        joined = {k: np.concatenate([w[0][k] for w in whole]) for k in pl}
        shuffled = np.lexsort((joined["index"], joined["stream"]))           # as Run.plan returns it
        past = plan.past({k: v[shuffled] for k, v in joined.items()}, np.concatenate([w[1] for w in whole])[shuffled], 4)
        assert len(past) == g + 1
    assert max(y.max() for _, y in past) > 4.9
    assert inplane.GEN_PINNED + inplane.GEN_FREE <= len(past) < inplane.GEN_MAX
    stopped = [~np.isfinite(p[0].reshape(-1, inplane.POP, 8)[:, 0, 0]) for p in past]
    assert not stopped[0].any() and all((b >= a).all() for a, b in zip(stopped, stopped[1:]))      # none comes back
    pinned = inplane.to_chart(past[3][0])[:, 4]
    np.testing.assert_allclose(pinned, np.repeat(plan.pins, inplane.POP), atol=1e-9)
    again = proposal.proposal_from_json(json.loads(json.dumps(plan.to_json())), box)
    np.testing.assert_array_equal(again.points(past[:25]), plan.points(past[:25]))


def test_climb_survives_failed_rows():
    box = _box()
    a = _prior_rows(box, 1500, 4)
    plan, _ = inplane.plan_climb(a, _peak(a), box, 77)
    first = plan.points([])
    second = plan.points([(first, np.full(len(first), -np.inf))])
    assert np.isfinite(inplane.ln_prior(box, second)).all()


def test_coverage_names_a_missed_region():
    """A row in a region of high ln L where q is small holds a large share, though it is not a draw."""
    box = _box()
    prop, a = _proposal(box), _prior_rows(box, 500, 12)
    far = np.array([[29.9, 0.3, -0.5, 0.2, -0.7, 0.3, 0.5, 0.5]])
    rows = np.vstack([a, far])
    ln_pl = box.ln_prior_A(rows) + np.append(np.full(500, -30.0), 8.0)
    share = inplane.coverage(rows, ln_pl, prop, ln_z=-6.0, n_round=1500)
    assert np.argmax(share) == 500 and share[500] > inplane.COVER_MAX


def test_frozen_needs_a_tested_shape_and_coverage():
    ok = dict(stage="shaped", k_hat_own=0.2, k_hat_all=0.3, beta=1.0, cover=0.02)
    done = [dict(stage="shaped")] * inplane.MIN_SHAPED
    assert inplane.frozen(done + [ok]) and not inplane.frozen(done[1:] + [ok])
    for bad in (dict(cover=0.5), dict(k_hat_own=0.8), dict(k_hat_all=0.9), dict(beta=0.5), dict(stage="broad")):
        assert not inplane.frozen(done + [dict(ok, **bad)])
    untested = dict(ok)
    del untested["k_hat_own"]
    assert not inplane.frozen(done + [untested])


def test_configuration():
    box = Box(**BOX)
    assert controller.configure(box)["inplane_block"] == "prior"
    controller.configure(box, inplane_block="adaptive")
    with pytest.raises(ValueError, match="climb_after"):
        controller.configure(box, inplane_block="adaptive", climb_after=11)
    for kw in (dict(spin_prior="aligned-uniform"), dict(lambda1_range=(0, 100)), dict(ecc_range=(0.0, 0.2))):
        with pytest.raises(ValueError, match="inplane_block"):
            controller.configure(Box(**BOX, **kw), inplane_block="adaptive")


def test_run_certifies_a_known_answer(tmp_path, monkeypatch):
    """The whole controller loop on a Gaussian in x, with ln Z known; then `verify` rebuilds every fit."""
    monkeypatch.setattr(inplane, "GEN_PINNED", 6)
    monkeypatch.setattr(inplane, "GEN_FREE", 4)
    monkeypatch.setattr(inplane, "GEN_MAX", 14)
    monkeypatch.setattr(inplane, "CLOUD", 2500)
    monkeypatch.setattr(inplane, "NETS", 1)
    monkeypatch.setattr(inplane, "MIN_SHAPED", 1)
    box, sd = _box(), np.array([0.02, 0.06, 0.06, 0.2, 0.15, 0.15, 0.3, 0.3])
    path = str(tmp_path / "run")
    controller.init(path, Box(**BOX), inplane_block="adaptive", climb_after=3, block_a_coords="mu", target_n_eff=400,
                    lnz_tol=0.1, min_bin_n_eff=3)
    kinds = []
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
                    f.write(json.dumps(dict(v=keys["version"], s=s, i=i, status="OK", lnL=float(y), sigma=0.01, effsamp=1e4,
                                            ntotal=1, point=p.tolist())) + "\n")
    run = controller.Run(path)
    kinds = [x["kind"] for x in run.artifacts()]
    assert act["action"] == "done" and kinds.count("climb") == 1 and kinds[3] == "climb" and kinds[-1] == "frozen"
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
    assert len(lease["versions"]) == 12 and 4 not in lease["versions"]       # the climb's rows are not replayed
    out = controller.verify(run)
    assert controller.verify_status(out) == 0
