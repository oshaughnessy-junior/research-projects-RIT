"""Build real DAGs without submitting jobs or reading strain."""
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys

import pytest

CODE = Path(__file__).resolve().parents[1]
FIXTURES = CODE.parents[1] / ".travis" / "ref_ini"
PIPE = CODE / "bin" / "util_RIFT_pseudo_pipe.py"


@pytest.mark.parametrize("source", ["off", "cli", "ini"])
def test_polarization_chart_in_all_ile_jobs(tmp_path, source):
    text = (FIXTURES / "GW150914.ini").read_text()
    text = text.replace("internal-truncate-files-for-osg-file-transfer=True",
                        "internal-truncate-files-for-osg-file-transfer=False")
    args = []
    if source == "ini":
        text = text.replace("[rift-pseudo-pipe]", "[rift-pseudo-pipe]\nile-sample-psi-j=True")
        text = text.replace('ile-sampler-method="adaptive_cartesian_gpu"', 'ile-sampler-method="AV"')
    elif source == "cli":
        text = text.replace('ile-sampler-method="adaptive_cartesian_gpu"', '')
        text = text.replace("[rift-pseudo-pipe]", "[rift-pseudo-pipe]\nile-sample-psi-j=False")
        args.append("--ile-sample-psi-j")
    ini = tmp_path / "event.ini"
    ini.write_text(text)
    cache = tmp_path / "empty.cache"
    cache.touch()
    run = tmp_path / "run"
    env = dict(os.environ)
    env.update(PATH=os.pathsep.join([str(CODE / "bin"), os.path.dirname(sys.executable), env["PATH"]]),
               PYTHONPATH=str(CODE) + os.pathsep + env.get("PYTHONPATH", ""),
               RIFT_LOWLATENCY="True", SINGULARITY_RIFT_IMAGE="foo", SINGULARITY_BASE_EXE_DIR="/usr/bin/")
    proc = subprocess.run([sys.executable, str(PIPE), "--use-ini", str(ini),
                           "--use-coinc", str(FIXTURES / "coinc.xml"), "--use-rundir", str(run),
                           "--fake-data-cache", str(cache), *args], cwd=tmp_path, env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=900)
    assert proc.returncode == 0, proc.stdout[-3500:]
    jobs = list(run.glob("ILE*.sub"))
    assert {"ILE.sub", "ILE_extr.sub"} <= {p.name for p in jobs}
    for path in [run / "args_ile.txt", *jobs]:
        line = path.read_text()
        assert line.count("--sample-psi-j") == int(source != "off"), path
        if source != "off":
            assert "--sampler-method AV" in line
            for flag in ["--gpu", "--vectorized", "--time-marginalization", "--force-xpy",
                         "--internal-waveform-fd-L-frame"]:
                assert re.search(r"(?<!\S)" + flag + r"(?![\w-])", line), (path, flag)


@pytest.mark.parametrize("flags", [
    ["--ile-sampler-method", "adaptive_cartesian_gpu"], ["--ile-sampler-method", "GMM"], ["--internal-ile-rotate-phase"],
    ["--internal-mitigate-fd-J-frame", "rotate"], ["--use-jax-ile"], ["--lisa-known-sky"], ["--extrinsic-handoff"],
])
def test_refuse_before_build(tmp_path, flags):
    proc = subprocess.run([sys.executable, str(PIPE), "--ile-sample-psi-j", *flags],
                          cwd=tmp_path, capture_output=True, text=True, timeout=60)
    assert proc.returncode != 0
    assert "error: --ile-sample-psi-j" in proc.stderr, proc.stderr[-1200:]


@pytest.mark.parametrize("flag", ["--sample-psi-j", "--sample-psi", "--sample-"])
def test_calibration_pilot_has_no_sampler_chart(flag):
    pilot = runpy.run_path(str(CODE / "bin" / "util_CalPilotStage.py"))
    cmd = pilot["pilot_ile_command"](
        "X --sampler-method AV " + flag, "ile", "grid", 1, "out", "resp")
    assert "--calibration-dump-responsibilities" in cmd
    assert flag not in cmd
    assert cmd[1:3] == ["--sampler-method", "AV"]
