"""No file under Code/ uses the numpy and scipy names listed in NUMPY and SCIPY_INTEGRATE below,
which current releases have removed.  (np.int and np.float, gone since 1.24, are not listed: two
old modules still have them.)

Static on purpose.  Most CI jobs run python 3.10, which cannot install numpy newer than 2.2, so
np.trapz (removed in 2.4) still works there; and the uses that break sit on driver branches no
job runs.  Needs only the stdlib and pytest, and gives the same answer under any numpy.

A trapz/simps/cumtrapz that also names its replacement in the same statement (six lines at most)
is a version fallback and is accepted, e.g. ``getattr(np, 'trapezoid', None) or np.trapz``.
"""
import ast
import os

import pytest

CODE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

NUMPY = set("""
trapz in1d
product cumproduct alltrue sometrue
NINF PINF infty Inf Infinity NaN NAN float_ complex_ cfloat longfloat string_ unicode_ round_
asfarray mat find_common_type set_string_function recfromcsv recfromtxt safe_eval
""".split())                                           # first line: removed in 2.4; the rest in 2.0
SCIPY_INTEGRATE = {"simps", "trapz", "cumtrapz"}      # removed in 1.14
# Only these have a replacement that older releases lack, so only these need a version fallback.
FALLBACK = dict(trapz="trapezoid", simps="simpson", cumtrapz="cumulative_trapezoid")
ARRAY_MODULES = {"np", "numpy", "xpy", "xpy_default", "xp"}   # xpy is numpy on a CPU host


def removed_uses(source):
    """[(line, name)] for each removed name used without its replacement beside it."""
    tree = ast.parse(source)
    lines = source.splitlines()
    numpy_names, integrate_names = set(ARRAY_MODULES), {"integrate", "scipy.integrate"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.asname and a.name == "numpy":
                    numpy_names.add(a.asname)
                if a.asname and a.name == "scipy.integrate":
                    integrate_names.add(a.asname)
        elif isinstance(node, ast.ImportFrom) and node.module == "scipy":
            integrate_names |= {a.asname or a.name for a in node.names if a.name == "integrate"}

    found = []

    def visit(node, context):
        if isinstance(node, ast.stmt) and node.end_lineno - node.lineno < 6:   # not a driver-sized branch
            context = context + ["\n".join(lines[node.lineno - 1:node.end_lineno])]
        hits = []
        if isinstance(node, ast.Attribute):
            if node.attr in NUMPY | SCIPY_INTEGRATE:
                base = ast.unparse(node.value)
                hits = [(node.attr, NUMPY if base in numpy_names else SCIPY_INTEGRATE if base in integrate_names else ())]
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if (node.func.attr == "sum" and node.args and isinstance(node.args[0], ast.GeneratorExp)
                    and ast.unparse(node.func.value) in numpy_names):
                found.append((node.lineno, "sum(generator)"))      # TypeError since numpy 2.4
        elif isinstance(node, ast.ImportFrom):
            table = {"numpy": NUMPY, "scipy.integrate": SCIPY_INTEGRATE}.get(node.module, ())
            hits = [(a.name, table) for a in node.names]
        for name, table in hits:
            if name in table and not (name in FALLBACK and any(FALLBACK[name] in text for text in context)):
                found.append((node.lineno, name))
        for child in ast.iter_child_nodes(node):
            visit(child, context)

    visit(tree, [])
    return found


def python_files():
    for top, dirs, files in os.walk(CODE):
        dirs[:] = [d for d in dirs if d not in ("old", "__pycache__") and not d.startswith(".")]
        for name in files:
            path = os.path.join(top, name)
            if not os.path.isfile(path):     # dangling symlinks in TestAndValidate
                continue
            if name.endswith(".py"):
                yield path
            elif "." not in name:
                with open(path, "rb") as f:
                    first = f.readline()
                if first.startswith(b"#!") and b"python" in first:
                    yield path


def test_no_removed_numpy_or_scipy_function_is_used():
    bad, parsed = [], set()
    for path in python_files():
        rel = os.path.relpath(path, CODE)
        with open(path, encoding="utf-8", errors="replace") as f:
            source = f.read()
        try:
            uses = removed_uses(source)
        except SyntaxError:      # python 2 leftovers at top level; they run under no numpy here
            continue
        parsed.add(rel.replace(os.sep, "/"))
        bad += ["%s:%d: %s" % (rel, line, name) for line, name in uses]
    assert {"bin/integrate_likelihood_extrinsic_batchmode", "bin/integrate_likelihood_extrinsic_batchmode_lisa",
            "RIFT/likelihood/factored_likelihood.py"} <= parsed
    assert not bad, "removed from numpy/scipy:\n" + "\n".join(bad)


@pytest.mark.parametrize("source, names", [
    ("import numpy\nx = numpy.trapz(y)", ["trapz"]),
    ("import numpy as onp\nx = onp.in1d(a, b)", ["in1d"]),
    ("from numpy import trapz", ["trapz"]),
    ("from scipy.integrate import simps", ["simps"]),
    ("from scipy import integrate as si\nsi.cumtrapz(y)", ["cumtrapz"]),
    ("x = xpy_default.full_like(y, xpy_default.NINF)", ["NINF"]),
    ("n = np.sum(1 for x in y)", ["sum(generator)"]),
    ("t = getattr(np, 'trapezoid', None) or np.trapz", []),
    ("try:\n    s = integrate.simpson\nexcept AttributeError:\n    s = integrate.simps", []),
    ("x = np.alltrue(np.isin(a, np.infty))", ["alltrue", "infty"]),
])
def test_scanner(source, names):
    assert [name for _, name in removed_uses(source)] == names
