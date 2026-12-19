import importlib.util
from pathlib import Path
from types import ModuleType, SimpleNamespace
import numpy as np
spec=importlib.util.spec_from_file_location('backend',Path(__file__).parents[1]/'RIFT/misc/av_backend.py');mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)

def test_late_discovery_host_prior_cycles_and_captured_defaults():
    fake=SimpleNamespace(__name__='cupy')
    def forbidden(x):raise AssertionError('host sampling used device converter')
    av=ModuleType('native_av')
    namespace={'__name__':av.__name__,'xpy_default':fake,'identity_convert_togpu':forbidden,'cupy_ok':True}
    exec('def draw(values, xpy=xpy_default):\n return identity_convert_togpu(xpy.asarray(values))\nclass MCSampler:\n def prior(self, values, *, xpy=xpy_default):\n  return xpy.asarray(values)*2\n',namespace)
    av.draw=namespace['draw'];av.MCSampler=namespace['MCSampler'];av.xpy_default=fake
    # Simulates plugin functions retained from a distinct globals dictionary.
    mod.configure_host_av(av)
    for _ in range(2):
        x=av.draw([1.,2.]);assert isinstance(x,np.ndarray)
        np.testing.assert_equal(av.MCSampler().prior(x),[2.,4.])
    assert not namespace['cupy_ok']
    assert av.identity_convert_togpu(x) is x
    mod.configure_host_av(av)
    np.testing.assert_equal(av.draw([1.,2.]),[1.,2.])


def test_default_av_keeps_native_backend():
    for method in ('rf', 'gp', 'gp-matern'):
        assert not mod.needs_host_av(method, 'sklearn', 'auto')
    assert not mod.needs_host_av('gp-torch', 'sklearn', 'cpu')
    assert mod.needs_host_av('gp-matern', 'cupy', 'auto')
    assert mod.needs_host_av('gp', 'cupy', 'auto')
    for method in ('rf', 'quadratic', 'gp_lazy'):
        assert not mod.needs_host_av(method, 'cupy', 'auto')
    assert mod.needs_host_av('gp-torch', 'sklearn', 'cuda:0')


def test_cip_calls_configure_host_av_only_under_gate():
    import ast
    src = (Path(__file__).parents[1]/'bin/util_ConstructIntrinsicPosterior_GenericCoordinates.py').read_text()
    tree=ast.parse(src)
    parents={child:parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    calls=[n for n in ast.walk(tree) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='configure_host_av']
    assert calls
    for node in calls:
        guards=[]
        while node in parents:
            node=parents[node]
            if isinstance(node,ast.If):guards.append(ast.unparse(node.test))
        assert any('needs_host_av(' in guard or 'opts.eccentric_phase_sampling' in guard for guard in guards),guards


def test_cip_rejects_cupy_backend_for_other_fit_methods():
    import ast
    from types import SimpleNamespace
    import pytest
    path = Path(__file__).parents[1]/'bin/util_ConstructIntrinsicPosterior_GenericCoordinates.py'
    node = next(n for n in ast.parse(path.read_text()).body if isinstance(n, ast.If) and 'gp_predict_backend' in ast.unparse(n.test))
    program = compile(ast.Module(body=[node], type_ignores=[]), str(path), 'exec')
    class Parser:
        def error(self, message): raise SystemExit(message)
    def run(method, load=None, backend='cupy'):
        exec(program, dict(opts=SimpleNamespace(gp_predict_backend=backend, fit_method=method, fit_load_gp=load), parser=Parser()))
    for method in ('rf', 'quadratic', 'gp-torch', 'gp_lazy'):
        with pytest.raises(SystemExit):
            run(method)
    with pytest.raises(SystemExit):
        run('gp')
    run('gp', load='fit.pkl'); run('gp-matern'); run('rf', backend='sklearn')


def test_cip_projection_dispatch_and_av_backend():
    import ast
    import pytest
    path = Path(__file__).parents[1]/'bin/util_ConstructIntrinsicPosterior_GenericCoordinates.py'
    tree = ast.parse(path.read_text())
    guard = next(n for n in tree.body if isinstance(n, ast.If)
                 and ast.unparse(n.test) == 'opts.gp_matern_projection')
    quadratic = next(n for n in tree.body if isinstance(n, ast.If)
                     and 'would bypass the requested gp-matern model' in ast.unparse(n))
    gate = next(n for n in ast.walk(tree) if isinstance(n, ast.Call)
                and ast.unparse(n.func) == 'needs_host_av')
    def reject(message):
        raise SystemExit(message)
    def check(**changes):
        config = dict(gp_matern_projection='cupy', fit_method='gp-matern',
                      gp_predict_backend='sklearn', gp_torch_device='auto',
                      fit_load_gp=None, fit_load_quadratic=None, integrate_prior=False)
        config.update(changes)
        env = dict(opts=SimpleNamespace(**config), parser=SimpleNamespace(error=reject),
                   needs_host_av=mod.needs_host_av)
        exec(compile(ast.Module(body=[quadratic, guard], type_ignores=[]), str(path), 'exec'), env)
        return eval(compile(ast.Expression(gate), str(path), 'eval'), env)
    assert check()
    assert not check(gp_matern_projection='numpy')
    assert not check(integrate_prior=True)
    for conflict in [dict(fit_method='gp-periodic'), dict(fit_load_gp='fit'),
                     dict(fit_load_quadratic='fit'),
                     dict(gp_matern_projection=None, fit_load_gp='gp', fit_load_quadratic='quad'),
                     dict(gp_matern_projection=None, gp_predict_backend='cupy', fit_load_quadratic='quad'),
                     dict(gp_predict_backend='cupy')]:
        with pytest.raises(SystemExit):
            check(**conflict)


def test_projected_cuda_av_portfolio_dispatch():
    import ast
    path = Path(__file__).parents[1]/'bin/util_ConstructIntrinsicPosterior_GenericCoordinates.py'
    node = next(n for n in ast.parse(path.read_text()).body if isinstance(n, ast.If)
                and 'needs_host_av(' in ast.unparse(n))
    calls = []
    program = compile(ast.Module(body=[node], type_ignores=[]), str(path), 'exec')
    for method, members in [('AV', None), ('portfolio', ['AV', 'GMM']),
                            ('portfolio', ['GMM']), ('GMM', None)]:
        opts = SimpleNamespace(sampler_method=method, sampler_portfolio=members,
                               eccentric_phase_sampling=False, fit_method='gp-matern',
                               gp_matern_projection='cupy', gp_predict_backend='sklearn',
                               gp_torch_device='auto')
        av = ModuleType('av')
        av.MCSampler = type('MCSampler', (), {})
        exec(program, dict(opts=opts, mcsamplerAdaptiveVolume=av))
        if getattr(av, 'xpy_default', None) is np:
            calls.append(method)
    assert calls == ['AV', 'portfolio']
