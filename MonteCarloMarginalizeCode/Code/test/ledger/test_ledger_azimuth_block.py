"""Tests of inplane_block "adaptive-azimuth": a run over seven intrinsic numbers whose engine averages over the common
azimuth of the in-plane spins.  The likelihood is a Gaussian in the eight numbers, whose average over that azimuth is a
Bessel function, so both blocks have one known ln Z.  CPU, no waveforms."""
import json
import math
import os

import numpy as np
import pytest
from scipy import special

import test_resident_engine as TR
from RIFT.ledger import controller, inplane, mu_coords, proposal, resident
from RIFT.ledger.backends import engine_settings, fused_row
from RIFT.ledger.space import Box, from_grid, to_grid, turn_grid, with_reference_azimuth
from RIFT.misc import hyperpipeline_io

BOX = dict(mc_range=(26.0, 30.0), eta_range=(0.15, 0.25), chi_max=0.99)
PEAK, SD = np.array([[28.4, 0.1, 0.1, 0.1, 0.5, 0.2, -0.2, -0.3]]), np.array([0.02, 0.06, 0.06, 0.2, 0.15, 0.15, 0.3, 0.3])
ON = {"integrator": "fused", "precompute": "lean", "joint_azimuth": "integrated"}
SPINS = (2, 3, 5, 6)                                        # the in-plane components of a grid row


def _box(block="adaptive-azimuth", prior="precessing"):
    return Box(spin_prior=prior, inplane_block=block, **BOX)


def _seven(a8):
    """Rows of eight numbers turned about L until the primary's in-plane spin lies along +x."""
    f = np.arctan2(a8[:, 5], a8[:, 4])
    c, s = np.cos(f), np.sin(f)
    return np.column_stack([a8[:, :4], np.hypot(a8[:, 4], a8[:, 5]), c * a8[:, 6] + s * a8[:, 7], c * a8[:, 7] - s * a8[:, 6]])


def _ln_l8(a8):
    return 5.0 - 0.5 * np.sum(((inplane.to_x(a8) - inplane.to_x(PEAK)) / SD) ** 2, axis=1)


def _ln_l7(a7):
    """(ln of the average of exp(_ln_l8) over the common azimuth, kappa, centre): at azimuth phi the exponent is a constant
    plus kappa cos(phi - centre), a von Mises law."""
    a8, x, y = with_reference_azimuth(a7), 0.0, 0.0
    for k in (4, 6):
        (u, v), (cu, cv) = a8[:, k:k + 2].T, PEAK[0, k:k + 2]
        x, y = x + (u * cu + v * cv) / SD[k] ** 2, y + (u * cv - v * cu) / SD[k] ** 2
    kappa = np.hypot(x, y)
    return _ln_l8(a8) - x + np.log(special.ive(0, kappa)) + kappa, kappa, np.arctan2(y, x)


@pytest.fixture(scope="module")
def truth():
    """(ln Z and its error, posterior means of the four in-plane components, draws' eight numbers, weights), by 300000 draws of
    the Gaussian itself."""
    box, rng = _box("adaptive"), np.random.default_rng(8)
    x = inplane.to_x(PEAK) + SD * rng.standard_normal((300000, 8))
    x[:, 1] = np.abs(x[:, 1])
    a = inplane.from_x(x, box)
    lp = inplane.ln_prior(box, a)
    x, a, lp = (v[np.isfinite(lp)] for v in (x, a, lp))
    h = [np.sum(-0.5 * ((y - inplane.to_x(PEAK)) / SD) ** 2, axis=1) for y in (x, x * inplane.FOLD)]
    q = np.logaddexp(*h) - np.sum(np.log(SD)) - 4 * np.log(2 * np.pi) + mu_coords.ln_jacobian(a[:, :4])
    w = np.exp(lp + _ln_l8(a) - q)
    ln_z = math.log(w.sum() / 300000), math.sqrt(np.sum(w ** 2)) / w.sum()
    return ln_z, w @ a[:, 4:] / w.sum(), a, w


# ---- the block -----------------------------------------------------------------------------------

@pytest.mark.parametrize("prior", ["precessing", "precessing-volumetric"])
def test_prior_is_the_eight_number_prior_without_the_azimuth(prior):
    """Protects: draws and density of the seven-number prior.  Oracle: the same uniforms give the eight-number draw turned to
    the reference; the density is 2 pi s1p times the other's and has integral 1."""
    seven, eight, rng = _box(prior=prior), _box("adaptive", prior), np.random.default_rng(1)
    u = rng.random((300, seven.a_uniforms))
    a7, a8 = np.array([seven.prior_A(v) for v in u]), np.array([eight.prior_A(v) for v in u])
    np.testing.assert_allclose(a7, _seven(a8), atol=1e-12)
    np.testing.assert_allclose(seven.ln_prior_A(a7), eight.ln_prior_A(a8) + np.log(2 * np.pi * a7[:, 4]), atol=1e-7)
    n = 200000
    a = np.column_stack([np.tile([28.0, 0.2, 0.3, -0.4], (n, 1)), rng.uniform(0, 0.99, n), rng.uniform(-0.99, 0.99, (n, 2))])
    w = np.exp(seven.ln_prior_inplane(a)) * 0.99 * 1.98 ** 2
    assert abs(w.mean() - 1) < 4 * w.std() / n ** 0.5
    assert seven.ln_prior_A([[28.0, 0.2, 0.3, -0.4, -0.1, 0.1, 0.1]])[0] == -np.inf          # s1p is a size
    g = to_grid(a7, seven.draw_B(a7, np.empty((300, 0))))
    assert np.all(g[:, 3] == 0.0) and np.all(g[:, 2] > 0) and np.array_equal(g[:, 2], a7[:, 4])      # the reference value
    np.testing.assert_allclose(g[:, 5:7], a7[:, 5:], atol=1e-15)
    np.testing.assert_allclose(from_grid(g)[0], a7[:, :4], atol=1e-12)


def _proposal(box, at, flat=False):
    """20% broad and a Gaussian, a Student-t and a free-secondary component about the rows `at`."""
    rng, k = np.random.default_rng(3), box.a_dim
    a = np.array([box.prior_A(u) for u in rng.random((3000, box.a_uniforms))])
    ln_l = np.zeros(3000) if flat else -0.5 * ((a[:, 0] - 28.4) / 0.5) ** 2
    broad, _ = inplane.broad_fit(a, box.ln_prior_A(a) + ln_l, box.ln_prior_A(a), 0.1, 5, "mc")
    sd = np.append(SD[:4] * 1.3, [0.2] * (k - 6) + [0.35] * 2)
    chol = np.diag(sd) @ (np.eye(k) + 0.2 * np.tril(rng.normal(size=(k, k)), -1))
    return inplane.InplaneProposal(broad, box, 0.8 if flat else 0.2, [2.0, 1.0, 1.0], np.repeat(inplane.to_x(at), 3, axis=0),
                                   [chol] * 3, [0.0, 5.0, 5.0], seed=9, free2=[False, False, True])


@pytest.mark.parametrize("block", ["adaptive", "adaptive-azimuth"])
def test_both_blocks_recover_a_known_evidence(truth, block):
    """Protects: prior and proposal densities in the block's own space.  Oracle: with no likelihood ln Z is 0; with the
    Gaussian, or its average over the azimuth, it is the one number of `truth`.  A missing 2 pi s1p moves ln Z by about 1."""
    box, seven = _box(block), block == "adaptive-azimuth"
    at = _seven(PEAK) if seven else PEAK
    for flat, want, n, most in ((True, (0.0, 0.0), 2000, 0.05), (False, truth[0], 2500, 0.05)):
        prop = _proposal(box, at, flat)
        pl = proposal.draw_plan(prop, box, 4, 0, n)
        ln_w = pl["ln_pq"].copy()
        if not flat:
            ln_w[pl["ok"]] += _ln_l7(pl["a"][pl["ok"]])[0] if seven else _ln_l8(pl["a"][pl["ok"]])
        w = np.exp(ln_w)
        ln_z, err = math.log(w.mean()), w.std() / w.mean() / len(w) ** 0.5
        print("%s, %s: ln Z %.4f +- %.4f, known %.4f" % (block, "prior only" if flat else "Gaussian", ln_z, err, want[0]))
        assert abs(ln_z - want[0]) < 4 * math.hypot(err, want[1]) and err < most
    back = proposal.proposal_from_json(json.loads(json.dumps(prop.to_json())), box)
    ok = pl["ok"]
    np.testing.assert_array_equal(back.ln_q(pl["a"][ok]), prop.ln_q(pl["a"][ok]))
    with pytest.raises(ValueError):
        proposal.proposal_from_json(prop.to_json(), _box("adaptive" if seven else "adaptive-azimuth"))


def test_fit_inputs_and_climb_chart_of_seven_numbers():
    """Protects: the ln L fit sees the same products of the spins as for eight numbers, and a climb's chart inverts.
    Oracle: the eight-number features that do not depend on the azimuth; the row itself."""
    rng, box = np.random.default_rng(2), _box()
    a8 = np.array([_box("adaptive").prior_A(u) for u in rng.random((200, 10))])
    a7 = _seven(a8)
    f7, f8 = inplane.features(a7), inplane.features(a8)
    np.testing.assert_allclose(f7[:, 7:], f8[:, [8, 9, 10, 12, 13, 14, 17, 18, 19]], atol=1e-10)
    c = inplane.to_chart(a7)
    np.testing.assert_allclose(c[:, 6], (inplane.to_chart(a8)[:, 7] - inplane.to_chart(a8)[:, 5]) % (2 * np.pi), atol=1e-8)
    np.testing.assert_allclose(inplane.from_chart(c, box), a7, atol=1e-9)


# ---- a run ----------------------------------------------------------------------------------------

def _engine(path, lease):
    """Evaluate a lease as an engine with joint_azimuth: the averaged ln L at the reference point, and one azimuth drawn from
    its conditional law."""
    keys, g = json.load(open(lease["keys"])), np.loadtxt(lease["lease"], comments="#", ndmin=2)[:, 2:]
    assert np.all(g[:, 3] == 0.0)
    y, kappa, centre = _ln_l7(np.column_stack([from_grid(g)[0], g[:, 2], g[:, 5], g[:, 6]]))
    with open(lease["shard"], "a") as f:
        for (s, i), ln_l, k, c, p in zip(keys["keys"], y, kappa, centre, g):
            phi = float(np.random.default_rng([keys["version"], s, i]).vonmises(c, k) % (2 * np.pi))
            f.write(json.dumps(dict(v=keys["version"], s=s, i=i, status="OK", lnL=float(ln_l), sigma=0.01, effsamp=1e4, ntotal=1,
                                    point=p.tolist(), azimuth=phi, turned=turn_grid(p, phi)[0, SPINS].tolist(),
                                    azimuths_occupied=1.5 if i % 10 == 0 else 8.0)) + "\n")


@pytest.fixture(scope="module")
def done(tmp_path_factory):
    """A finished run of seven numbers."""
    path, patch = str(tmp_path_factory.mktemp("azimuth") / "run"), pytest.MonkeyPatch()
    for name, val in (("FILL_BATCHES", 3), ("FILL_ROWS", 300), ("CLOUD", 2000), ("NETS", 1), ("MIN_SHAPED", 1)):
        patch.setattr(inplane, name, val)
    try:
        controller.init(path, Box(**BOX), inplane_block="adaptive-azimuth", climb_after=2, block_a_coords="mu",
                        target_n_eff=400, lnz_tol=0.1, min_bin_n_eff=3)
        for _ in range(60):
            act = controller.tick(controller.Run(path))
            if act["action"] in ("done", "failed"):
                break
            for lease in act.get("leases", ()):
                _engine(path, lease)
        assert act["action"] == "done"
        yield path
    finally:
        patch.undo()


def test_run_of_seven_numbers_certifies_the_known_evidence(done, truth):
    """Protects: climb, fill, shaped fits, coverage, freeze and certificate on seven numbers, and that the certificate says
    so.  Oracle: ln Z of `truth`; the certificate rebuilt from the files."""
    run = controller.Run(done)
    arts, cert = run.artifacts(), json.load(open(run.p("certificate.json")))
    assert [x["kind"] for x in arts[2:4]] == ["climb"] * 2 and arts[-1]["kind"] == "frozen"
    assert len(arts[2]["proposal"]["starts"][0]) == len(arts[3]["proposal"]["a"][0]) == len(arts[-1]["proposal"]["means"][0]) == 7
    hist = controller.load_history(run, arts, run.ledger()[0])
    assert all(h["plan"]["a"].shape[1] == 7 for h in hist) and "k_hat_own" in arts[-1]["fit"] and arts[-1]["fit"]["cover"] < 0.25
    est = cert["estimate"]
    print("run: ln Z %.4f +- %.4f, known %.4f, n_eff %.0f of %d" % (est["lnZ"], est["lnZ_err"], truth[0][0], est["n_eff"], est["n_total"]))
    assert abs(est["lnZ"] - truth[0][0]) < 4 * math.hypot(est["lnZ_err"], truth[0][1])
    said = cert["joint_azimuth"]
    assert said["averaged"] is True and said["proposal_dimension"] == 7 and "averaged over the common azimuth" in said["note"]
    assert 0.03 < said["few_azimuths"]["weight_share"] < 0.25
    out = controller.verify_certificate(run)
    assert out["same_result"] and all(out["tables_match"].values()) and all(out["plans_match"].values())


def test_posterior_tables_hold_drawn_azimuths(done, truth):
    """Protects: no table gives the reference azimuth as a sample.  Oracle: the posterior means of all four in-plane
    components and the resultant of the primary's azimuth, from the eight-number posterior."""
    _, mean, a, w = truth
    for name in ("posterior_weighted.dat", "posterior_samples.dat"):
        path = os.path.join(done, name)
        t = np.loadtxt(path)
        assert controller.AZIMUTH_TABLE_LINE in open(path).read().split("\n")[:4]
        assert hyperpipeline_io.read_column_names(path)[2:10] == hyperpipeline_io.read_header(path)[2:10] == controller.GRID_COLUMNS
        assert len(hyperpipeline_io.read_table(path)[0]) == len(t) and np.mean(t[:, 5] == 0.0) < 0.01
        v = np.exp(t[:, -1]) if name.startswith("posterior_weighted") else np.ones(len(t))
        v /= v.sum()
        for got, want in [(t[:, 2 + k], m) for k, m in zip(SPINS, mean)] + [
                (np.cos(np.arctan2(t[:, 5], t[:, 4])), w @ np.cos(np.arctan2(a[:, 5], a[:, 4])) / w.sum())]:
            m = v @ got
            assert abs(m - want) < 4.5 * np.sqrt(np.sum(v ** 2 * (got - m) ** 2)), (name, m, want)


def test_rows_of_the_wrong_engine_are_refused(done, tmp_path):
    """Protects: a run never mixes averaged rows with rows at one azimuth, whichever engine wrote them."""
    run = controller.Run(done)
    pl, rows = run.plan(1), run.ledger()[0]
    key = next(k for k in rows if k[0] == 1)
    for change, why in ((lambda r: r.pop("azimuth"), "was not averaged"), (lambda r: r.update(azimuth=r["azimuth"] + 0.1), "turned spins")):
        bad = dict(rows)
        bad[key] = dict(rows[key])
        change(bad[key])
        with pytest.raises(SystemExit, match=why):
            run.lnl(bad, 1, pl)
    run.box.no_azimuth = False                               # the same averaged row in a run over eight numbers
    with pytest.raises(SystemExit, match="was averaged"):
        run.lnl(rows, 1, pl)


def test_extrinsic_export_is_refused(done, tmp_path):
    """Protects: no extrinsic table pairs a reference azimuth with an orbital phase."""
    with pytest.raises(ValueError, match="extrinsic"):
        controller.configure(Box(**BOX), inplane_block="adaptive-azimuth", extrinsic_required=True)
    with pytest.raises(SystemExit, match="extrinsic posterior"):
        controller.make_final(done, str(tmp_path / "final"), 1e4)
    assert not (tmp_path / "final").exists()
    with pytest.raises(ValueError, match="joint_azimuth does not support extrinsic_draws"):
        engine_settings("cupy-noloop-2dsky", dict(ON, extrinsic_draws=4))


# ---- who may use it -----------------------------------------------------------------------------

def _start(tmp_path, name, *extra):
    ile, grid = tmp_path / "args_ile.txt", tmp_path / "grid.dat"
    ile.write_text("X --time-marginalization --vectorized --gpu --force-xpy --sampler-method AV --event-time 1126259462.4 "
                   "--interpolate-time sinc\n")
    grid.write_text("\n".join(controller.GRID_HEADER) + "\n")
    return ["--run-dir", tmp_path / name, "--resident-backend", "cupy-noloop-2dsky", "--ile-args-file", ile, "--grid-template", grid,
            "--mc-range", "[26,30]", "--eta-range", "[0.15,0.25]", "--chi-max", "0.99"] + list(extra)


ENGINE = ["--resident-joint-azimuth", "integrated", "--resident-integrator", "fused", "--resident-precompute", "lean"]
BLOCK = ["--set", "inplane_block=adaptive-azimuth"]


def test_rift_run_takes_the_block_and_the_engine_setting_together(tmp_path):
    """Protects: neither starts, resumes, replays or reaches a worker without the other.  Oracle: SystemExit before the
    directory is made; for a record edited afterwards, SystemExit and ValueError."""
    cli = TR._rift_run_module()

    def start(name, *extra):
        cli.first_start(TR._parse_rift_run(cli, _start(tmp_path, name, *extra)))

    for bad in (ENGINE, BLOCK, ENGINE + ["--set", "inplane_block=adaptive"], BLOCK + ENGINE[2:],
                ENGINE + BLOCK + ["--set", "n_max_samples=4096"], ENGINE + BLOCK + ["--set", "extrinsic_required=true"],
                ENGINE + BLOCK + ["--resident-extrinsic-draws", "4"], ENGINE[:4] + BLOCK):
        with pytest.raises(SystemExit):
            start("bad", *bad)
        assert not (tmp_path / "bad").exists()
    plain = ["--set", "inplane_block=adaptive"]
    for name, extra, flip in (("both", ENGINE + BLOCK, None), ("plain", plain, "integrated")):
        start(name, *extra)
        path = tmp_path / name
        engine = cli.load_engine(str(path))
        assert engine["joint_azimuth"] == (None if flip else "integrated")
        cli.check_resident_settings(TR._parse_rift_run(cli, ["--run-dir", path]), engine)
        resident._load_meta_and_args(str(path), [], "cupy-noloop-2dsky", "network-2d")
        (path / "engine.json").write_text(json.dumps(dict(engine, joint_azimuth=flip)))
        with pytest.raises(SystemExit, match="go together"):
            cli.load_engine(str(path))                         # a resume, replay, final or ospool-submit
        with pytest.raises(ValueError, match="go together"):
            resident._load_meta_and_args(str(path), [], "cupy-noloop-2dsky", "network-2d")
    with pytest.raises(SystemExit, match="differ"):
        (tmp_path / "plain" / "engine.json").write_text(json.dumps(dict(engine, joint_azimuth=None)))
        opts = TR._parse_rift_run(cli, ["--run-dir", tmp_path / "plain"] + ENGINE[:2])
        cli.check_resident_settings(opts, cli.load_engine(str(tmp_path / "plain")))


def test_worker_records_the_azimuth(tmp_path):
    """Protects: a row's drawn azimuth and turned spins reach the ledger, and rows of other engines gain no field."""
    lease, keys, shard = (str(tmp_path / n) for n in ("lease.dat", "lease.json", "shard.jsonl"))
    point = [30.0, 20.0, 0.3, 0.0, 0.1, 0.2, -0.1, 0.2]
    open(lease, "w").write("\n".join(controller.GRID_HEADER) + "\n" + "0 0 " + " ".join(map(str, point)) + "\n" * 1)
    json.dump(dict(version=1, seed=1, n_max_samples=8192, keys=[[0, 0]]), open(keys, "w"))
    extra = dict(azimuth=1.0, turned=turn_grid(point, 1.0)[0, SPINS].tolist(), azimuths_occupied=3.0)

    class Backend:
        out = {}
        prepare_lease = staticmethod(lambda meta: None)

        def integrate_point(self, row, key, seed, n):
            return dict(status="OK", lnL=1.0, sigma=0.1, effsamp=10.0, ntotal=n, point=row, **self.out)
    be = Backend()
    for be.out in ({}, extra):
        resident.execute_lease(be, lease, keys, shard)
    plain, turned = (json.loads(x) for x in open(shard))
    assert not set(extra) & set(plain) and {k: turned[k] for k in extra} == extra


def test_engine_draws_the_azimuth_from_the_rows_likelihood():
    """Protects: exp(ln Z) with the drawn azimuth is a weighted draw of both, also where the likelihood covers fewer
    than two of the 32 azimuths.  Oracle: for L = exp(kappa cos(phi - 2)), I0(kappa) and the mean of cos and sin."""
    fr = object.__new__(fused_row.FusedRows)
    fr.at_azimuths = lambda pk, phis: dict(phi=np.asarray(phis), Q=np.zeros(len(phis)))
    fr._take = lambda up, rows: dict(up, phi=up["phi"][rows])
    fr.evaluate = lambda up, seeds, i0, n, **kw: (np.repeat(kappa * (np.cos(up["phi"] - 2.0) - 1)[:, None], n, axis=1),
                                                  np.zeros((len(up["phi"]), n)), None)
    for kappa in (3.0, 200.0):
        got = [fr.integrate_azimuths(None, seed, fused_row.AZIMUTH_MIN_DRAWS) for seed in range(1500)]
        z, phi = np.exp([g[0] for g in got]), np.array([g[4]["azimuth"] for g in got])
        i0, i1 = special.ive(0, kappa), special.ive(1, kappa)
        for f, want in ((1.0, i0), (np.cos(phi - 2.0), i1), (np.sin(phi - 2.0), 0.0)):
            assert abs(np.mean(z * f) - want) < 4 * np.std(z * f) / len(z) ** 0.5 + 1e-12, kappa
        assert got[7][4]["azimuth"] == fr.integrate_azimuths(None, 7, fused_row.AZIMUTH_MIN_DRAWS)[4]["azimuth"]
