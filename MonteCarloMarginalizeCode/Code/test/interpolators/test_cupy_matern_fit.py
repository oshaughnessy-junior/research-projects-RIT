"""cupy_matern_fit reproduces the sklearn Matérn recipe of matern_gp.

Run with xp=numpy so the identity is checked on any host; the cupy leg runs only with a GPU.
"""
import numpy as np
import pytest

from RIFT.interpolators.cupy_matern_fit import _nlml_and_grad, fit_matern_gp_cupy
from RIFT.interpolators.matern_gp import fit_matern_gp


def _data(n=400, d=3, seed=3):
    rng = np.random.default_rng(seed)
    x = rng.uniform(-1, 1, (n, d)) * np.array([1.0, 3.0, 0.2])[:d]
    y = 30 - 0.5 * np.sum((x / np.array([0.4, 1.5, 0.1])[:d]) ** 2, 1) + rng.normal(0, 0.1, n)
    return x, y, 0.1 * np.ones(n)


def test_gradient_matches_finite_differences():
    x, y, e = _data(n=120)
    xs = (x - x.mean(0)) / x.std(0)
    yn = (y - y.mean()) / y.std()
    alpha = e ** 2 / y.std() ** 2
    theta = np.log(np.r_[1.3, 0.7, 2.0, 0.4, 3e-3])
    f0, g = _nlml_and_grad(theta, xs, yn, alpha, np)
    h = 1e-6
    for k in range(len(theta)):
        tp, tm = theta.copy(), theta.copy()
        tp[k] += h
        tm[k] -= h
        fd = (_nlml_and_grad(tp, xs, yn, alpha, np)[0] - _nlml_and_grad(tm, xs, yn, alpha, np)[0]) / (2 * h)
        assert abs(fd - g[k]) < 1e-4 * max(1.0, abs(fd)), (k, fd, g[k])


def _interior_data(n=400, seed=5):
    """Smooth target whose reported errors understate the scatter, so the fitted constant and white
    noise land inside their bounds and every term of the final weights matters."""
    rng = np.random.default_rng(seed)
    x = rng.uniform(-1, 1, (n, 3))
    y = 2 * np.sin(2 * x[:, 0]) + np.cos(3 * x[:, 1]) + 0.5 * np.sin(4 * x[:, 2]) + rng.normal(0, 0.15, n)
    return x, y, 0.05 * np.ones(n)


def test_matches_sklearn_recipe_interior():
    x, y, e = _interior_data()
    ref, rec_ref = fit_matern_gp(x, y, e, max_train_points=400)
    mine, rec = fit_matern_gp_cupy(x, y, e, max_train_points=400, xp=np)
    assert rec["optimizer"]["at_bounds"] == [], rec["theta"]
    assert np.allclose(rec["theta"], rec_ref["theta"], atol=1e-4)
    q = np.random.default_rng(9).uniform(-1, 1, (500, 3))
    assert np.max(np.abs(mine.predict(q) - ref.predict(q))) < 1e-6


def test_matches_sklearn_recipe():
    x, y, e = _data()
    ref, rec_ref = fit_matern_gp(x, y, e, max_train_points=300)
    mine, rec = fit_matern_gp_cupy(x, y, e, max_train_points=300, xp=np)
    assert rec["selected_indices_sha256"] == rec_ref["selected_indices_sha256"]
    q = np.random.default_rng(9).uniform(-1, 1, (500, 3)) * np.array([1.0, 3.0, 0.2])
    diff = np.abs(mine.predict(q) - ref.predict(q))
    # same objective, start, bounds and optimizer; residual differences are optimizer round-off
    assert diff.max() < 1e-3, diff.max()
    assert np.isclose(rec["optimizer"]["nlml"], rec_ref["optimization"][0]["negative_log_marginal_likelihood"],
                      rtol=1e-6, atol=1e-6)


def test_cupy_backend_agrees_with_numpy():
    try:
        import cupy as cp
        cp.zeros(1) + 1
    except Exception as exc:  # driverless or unsupported card
        pytest.skip("no usable CUDA device: %s" % exc)
    x, y, e = _data()
    a, _ = fit_matern_gp_cupy(x, y, e, max_train_points=300, xp=np)
    b, _ = fit_matern_gp_cupy(x, y, e, max_train_points=300)
    q = np.random.default_rng(1).uniform(-1, 1, (300, 3))
    assert np.max(np.abs(a.predict(q) - b.predict(q))) < 1e-6


def test_projected_mean_matches_dense_low_rank_conditioning():
    from sklearn.gaussian_process.kernels import Matern
    from RIFT.interpolators.cupy_matern_fit import fit_projected_matern

    x, y, e = _interior_data(83)
    e *= np.linspace(0, 4, len(x))
    model, info = fit_projected_matern(x, y, e, rank=23, batch_size=11, xp=np)
    assert info["training_rows"] == len(x) and len(model.alpha) == 23
    q = _interior_data(29, seed=7)[0]
    kernel = model.constant * Matern(model.length_scale, nu=2.5)
    u = model.x_train
    k = kernel((x - model.feature_mean) / model.feature_scale, u)
    kq = kernel((q - model.feature_mean) / model.feature_scale, u)
    proj = np.linalg.solve(kernel(u) + info["jitter"] * np.eye(len(u)), k.T)
    noise = np.maximum((e / model.target_scale)**2, 1e-10) + info["pilot"]["white"]
    ref = model.target_mean + kq @ proj @ np.linalg.solve(
        k @ proj + np.diag(noise), y - model.target_mean)
    np.testing.assert_allclose(model.predict(q), ref, atol=1e-7, rtol=0)
    shifted, _ = fit_projected_matern(x, y - 100, e, rank=23, batch_size=33, xp=np)
    np.testing.assert_allclose(shifted.predict(q) + 100, ref, atol=1e-6, rtol=0)


def test_projected_cuda_duplicate_rows_and_partial_blocks():
    from RIFT.interpolators.cupy_matern_fit import fit_projected_matern
    try:
        import cupy as cp
        cp.zeros(1) + 1
    except Exception as exc:
        pytest.skip("no usable CUDA device: %s" % exc)
    x, y, e = _interior_data(131)
    x[30:] = x[np.arange(101) % 30]
    y[30:] = y[np.arange(101) % 30]
    e *= np.linspace(.2, 4, len(e))
    models = [fit_projected_matern(x, y, e, rank=64, xp=xp, batch_size=17,
                                   optimizer_maxiter=6)[0] for xp in (np, cp)]
    q = _interior_data(137, seed=9)[0]
    np.testing.assert_allclose(models[1].predict(q), models[0].predict(q),
                               rtol=0, atol=1e-6)


def test_projected_reload_after_prediction(tmp_path):
    """The cache is process-local. Saving a warm model must not serialize CUDA."""
    import joblib
    from RIFT.interpolators.cupy_matern_fit import fit_projected_matern
    x, y, e = _data(65)
    model, _ = fit_projected_matern(x, y, e, rank=17, xp=np)
    expected = model.predict(x)
    path = tmp_path / "warm.pkl"
    joblib.dump(model, path)
    loaded = joblib.load(path)
    assert loaded._device_state is None
    np.testing.assert_allclose(loaded.predict(x), expected)


@pytest.mark.parametrize("options", [
    {"optimizer_maxiter": 0}, {"feature_names": ["only_one"]}, {"batch_size": -1}
])
def test_invalid_pilot_options(options):
    with pytest.raises(ValueError):
        fit_matern_gp_cupy(*_data(25), xp=np, **options)


def test_projected_cip_reload_contract(tmp_path):
    import ast
    import joblib
    from pathlib import Path
    from types import SimpleNamespace
    from RIFT.interpolators.cupy_matern_fit import fit_projected_matern
    cli = Path(__file__).resolve().parents[2] / "bin/util_ConstructIntrinsicPosterior_GenericCoordinates.py"
    hooks = [n for n in ast.parse(cli.read_text()).body
             if isinstance(n, ast.FunctionDef) and n.name in ("fit_gp", "fit_gp_matern")]
    x, y, e = _data(65)
    names = ["mc", "q", "chi_eff"]
    model, _ = fit_projected_matern(x, y, e, rank=17, xp=np, feature_names=names,
                                    provenance={"lnL_shift": 90.}, batch_size=19)
    path = tmp_path / "projected.pkl"
    joblib.dump(model, path)
    opts = SimpleNamespace(gp_predict_backend="sklearn", fit_load_gp=path,
                           fit_uncertainty_added=False, protect_coordinate_conversions=False,
                           internal_placement_committee=False,
                           gp_predict_batch_size=5, fit_method="gp-matern")
    saved = joblib.load(path)
    ns = dict(opts=opts, joblib=SimpleNamespace(load=lambda p: saved), np=np,
              lnL_shift=85., coord_names=names)
    exec(compile(ast.Module(body=hooks, type_ignores=[]), str(cli), "exec"), ns)
    predict = ns["fit_gp_matern"](x, y)
    assert not hasattr(predict, "placement_model")
    assert saved.batch_size == 5
    np.testing.assert_allclose(predict(x), model.predict(x) + 5.)
    opts.gp_predict_backend = "cupy"
    ns["fit_gp_matern"](x, y)
    assert saved.backend == "cupy" and saved._device_state is None
    opts.gp_predict_batch_size = 0
    with pytest.raises(ValueError, match="batch"):
        ns["fit_gp_matern"](x, y)
    opts.gp_predict_batch_size = 5
    saved.rift_matern_provenance["provenance"]["lnL_shift"] = np.nan
    with pytest.raises(ValueError, match="finite lnL shift"):
        ns["fit_gp_matern"](x, y)
    saved.rift_matern_provenance["provenance"]["lnL_shift"] = 90.
    ns["coord_names"] = names[::-1]
    with pytest.raises(ValueError, match="coordinates"):
        ns["fit_gp_matern"](x, y)
    opts.fit_method = "gp"
    opts.gp_predict_backend = "sklearn"
    with pytest.raises(ValueError, match="gp-matern"):
        ns["fit_gp"](x, y)


def test_pilot_propagates_device_failures(monkeypatch):
    def out_of_memory(*args):
        raise MemoryError("device allocation")

    monkeypatch.setattr(np.linalg, "cholesky", out_of_memory)
    with pytest.raises(MemoryError, match="device allocation"):
        _nlml_and_grad(np.zeros(5), *_data(12), np)
