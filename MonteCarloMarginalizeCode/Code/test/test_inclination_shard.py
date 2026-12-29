"""Exercise first-start configuration and the actual shard writer."""
import json
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace

import numpy as np
import pytest

from RIFT.ledger import resident
from RIFT.ledger.backends import engine_settings


def test_config(monkeypatch):
    run = runpy.run_path(str(Path(__file__).resolve().parents[1]/"bin"/"rift-run"))
    monkeypatch.setattr(sys, "argv", ["rift-run","--run-dir","test"])
    given = run["resident_setting_opts"](run["parse"]())
    backend = "cupy-noloop-2dsky"
    default = engine_settings(backend, given)
    assert "inclination_branches" not in default
    sys.argv.append("--resident-inclination-branches")
    opts = run["parse"]()
    given = run["resident_setting_opts"](opts)
    assert engine_settings(backend, given) == dict(default, inclination_branches=True)
    with pytest.raises(SystemExit, match="differ"):
        run["check_resident_settings"](opts, dict(default, mode="resident"))
    with pytest.raises(ValueError):
        engine_settings(backend, dict(given,integrator="fused"))
    with pytest.raises(ValueError):
        engine_settings("jax-distmarg-2dsky", given)


def test_receipt(tmp_path,monkeypatch):
    meta = dict(version=2,keys=[[3,4],[3,5],[3,6]],seed=1,n_max_samples=100)
    keys = tmp_path/"keys.json"
    keys.write_text(json.dumps(meta))
    path = str(tmp_path/"shard")
    monkeypatch.setattr(resident,"read_lease",lambda _: (None,np.ones((3,8))))
    diag = {"positive":dict(lnL=0.,ess=3.,count=3),"negative":dict(lnL=None,ess=0.,count=97)}
    results = iter([dict(lnL=0.,ntotal=100,inclination_branches=diag),
                    dict(lnL=0.,ntotal=100),dict(status="FAILED",inclination_branches=diag)])
    backend = SimpleNamespace(prepare_lease=lambda _:None,integrate_point=lambda *args:next(results))
    resident.execute_lease(backend,"lease.xml",str(keys),path)
    a,b,c = map(json.loads,Path(path).read_text().splitlines())
    assert (a["v"],a["s"],a["i"]) == (2,3,4)
    assert a["inclination_branches"] == diag
    assert "inclination_branches" not in b and "inclination_branches" not in c
