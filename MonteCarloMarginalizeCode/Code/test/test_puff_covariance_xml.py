"""The covariance cloud sets displacements but must never seed children."""
import os
from pathlib import Path
import subprocess
import sys

import lal
import numpy as np
import pytest
from RIFT import lalsimutils as lsu
from scipy.stats import multivariate_normal


CODE = Path(__file__).resolve().parents[1]


def write_cloud(path, count):
    rng = np.random.default_rng(449)
    points = []
    for _ in range(count):
        p = lsu.ChooseWaveformParams()
        p.m1 = lal.MSUN_SI * rng.uniform(25., 30.)
        p.m2 = lal.MSUN_SI * rng.uniform(10., 15.)
        p.fmin = p.fref = 20.
        p.s1x, p.s1y, p.s1z, p.s2x, p.s2y, p.s2z = rng.uniform(-.12, .12, 6)
        points.append(p)
    lsu.ChooseWaveformParams_array_to_xml(points, fname=str(path), fref=20.)
    return str(path) + '.xml.gz'


def run_puff(tmp_path, parents):
    seed_file = write_cloud(tmp_path / 'seeds', 12)
    names = ['mc', 'eta', 's1z', 's2z', 's1x', 's1y', 's2x', 's2y']
    cmd = [sys.executable, str(CODE/'bin/util_ParameterPuffball.py'),
           '--inj-file', seed_file, '--inj-file-out', 'children',
           '--random-seed', '801', '--puff-factor', '0.35', '--fail-if-empty']
    for name in names:
        cmd += ['--parameter', name]
    if parents is not None:
        cmd += ['--covariance-inj-file', parents]
    done = subprocess.run(cmd, cwd=tmp_path, env=dict(os.environ, PYTHONPATH=str(CODE), GW_SURROGATE=''),
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
    return done, seed_file, names


@pytest.mark.parametrize('with_reference', [False, True])
def test_puff_displacements(tmp_path, with_reference):
    reference = write_cloud(tmp_path / 'reference', 40) if with_reference else None
    done, seeds, names = run_puff(tmp_path, reference)
    assert done.returncode == 0, done.stdout[-3000:]

    def coordinates(path):
        return np.array([[p.extract_param(name)/(lal.MSUN_SI if name == 'mc' else 1.)
                          for name in names] for p in lsu.xml_to_ChooseWaveformParams_array(path)])

    cov = np.cov(coordinates(reference or seeds).T)
    if with_reference:
        cov += .01 * np.diag(np.diag(cov))
    expected = coordinates(seeds) + multivariate_normal(
        mean=np.zeros(8), cov=cov*.35*.35, allow_singular=True).rvs(size=12, random_state=801)
    actual = coordinates(str(tmp_path/'children.xml.gz'))
    np.testing.assert_allclose(actual, expected, rtol=2e-6, atol=2e-7)


def test_reference_too_small(tmp_path):
    done, _, _ = run_puff(tmp_path, write_cloud(tmp_path / 'reference', 1))
    assert done.returncode != 0
    assert 'at least two reference rows' in done.stdout
    assert not (tmp_path/'children.xml.gz').exists()
