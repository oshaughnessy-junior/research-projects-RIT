"""Offline held-out screen using the native resident backends. Run once per arm."""
import hashlib
import json
import sys
import time
from pathlib import Path

import numpy as np

from RIFT.ledger import controller, resident
from RIFT.ledger.backends import get_backend
from RIFT.ledger.backends.cupy_anchor import Neighborhoods
from RIFT.ledger.engine import derive_key_seed

from anchor_similarity import ScreenBackend

NAMES = dict(adaptive="cupy-local-anchor", quarter="cupy-local-anchor", waveform="cupy-local-anchor", detector="cupy-local-anchor", fresh="cupy-noloop-2dsky", single="cupy-anchor",
             local="cupy-local-anchor", reference="cupy-noloop-2dsky")


def main(arm):
    name = NAMES[arm]
    adaptive = len(sys.argv) == 3 and sys.argv[2] == "--allocation"
    if not adaptive and arm in ("adaptive", "quarter"):
        raise ValueError("use --allocation")
    lo, size = (20000, 16) if adaptive else (16000, 8)
    out = Path("out")
    if (Path("ledger/HEAD.json").exists() or Path("ledger/certificate.json").exists()
            or list(Path("ledger/ledger").glob("shard-v05-*.jsonl"))):
        raise RuntimeError("use an isolated learning-only scratch copy")
    if (out/(arm+".json")).exists():
        raise RuntimeError("refusing to overwrite an arm")
    run = controller.Run("ledger")
    arts = run.artifacts()
    assert len(arts) == 5 and arts[-1]["kind"] == "frozen"
    prop = controller.proposal_from_json(arts[-1]["proposal"], run.box)
    plan = controller.draw_plan(prop, run.box, 4, lo, lo+48)
    selected = np.concatenate([np.flatnonzero(plan["ok"] & (plan["stream"] == s))[:size]
                               for s in range(4)])
    assert len(selected) == 4*size
    points = plan["grid"][selected]
    assert np.isfinite(points).all()
    refs = Neighborhoods(run.ledger()[0], 5)
    args, meta = resident._load_meta_and_args("ledger", [], name, "network-2d")
    flags = "--time-marginalization --vectorized --gpu --force-xpy --force-gpu-only"
    assert set(flags.split()).issubset(args)
    meta["backend"] = name
    # Lock every arm to the same already-fitted proposal. Only the backend
    # label in this scratch copy changes. Do not fit a new sky.
    path = Path("ledger/artifacts/sky_proposal.v05.json")
    sky = json.loads(Path("sky.json").read_text())
    sky["fit_settings"]["backend"] = name
    path.write_text(json.dumps(sky))
    repeats = 8 if arm == "reference" else 3
    seed = 20261223 if arm == "reference" else 20261222
    lease = Path("screen.dat")
    header = "\n".join(run.cfg["grid_header"])
    np.savetxt(lease, np.c_[np.zeros((len(points), 2)), points], header=header, comments="")
    b = ScreenBackend(arm, refs) if arm in ("waveform", "detector", "quarter", "adaptive") else get_backend(name)
    if adaptive:
        seed += 3
        if isinstance(b, ScreenBackend):
            b.probe_seed = 20261227
    started = time.monotonic()
    info = b.initialize(args, meta)
    pilot_seed = b._run_seed
    print("START", arm, info, flush=True)
    result = dict(arm=arm, points_sha=hashlib.sha256(points.tobytes()).hexdigest(),
                  sky_sha=hashlib.sha256(Path("sky.json").read_bytes()).hexdigest(),
                  log_pq=plan["ln_pq"][selected].tolist(),
                  keys=[[int(plan["stream"][i]), int(plan["index"][i])] for i in selected],
                  centers=[k for k, _, _ in refs.sources], repeats=[])
    try:
        for rep in range(repeats):
            start = time.monotonic()
            b._run_seed = pilot_seed
            b.prepare_lease(dict(lease=str(lease), version=5))
            # Use independent validation banks, preserving recorded pilot
            # settings on load. The same fresh seed is used in paired arms.
            b._run_seed = seed
            rows = []
            for j, point in enumerate(points):
                key = (5, rep, lo+j)
                r = b.integrate_point(point.tolist(), key, derive_key_seed(seed, *key), 65536)
                assert r["status"] == "OK" and r["ntotal"] == 65536 and r["sky"]
                assert "error" not in r["extrinsic"]
                assert ("anchor" in r) == (arm in ("single", "local", "waveform", "detector", "quarter", "adaptive"))
                if arm in ("waveform", "detector", "quarter", "adaptive"):
                    src = refs.sources[int(np.argmax(r["anchor"]["scores"]))][0]
                    if r["anchor"]["count"]:
                        assert tuple(r["anchor"]["source"]) == src
                    else:
                        assert arm == "adaptive" and "bank" not in r["anchor"]
                if arm == "local":
                    assert tuple(r["anchor"]["source"]) == refs.nearest(point)[0]
                rows.append({k: r[k] for k in ("lnL", "sigma", "t_pre", "t_int", "t_like", "anchor")
                             if k in r})
            b._cp.cuda.Stream.null.synchronize()
            result["repeats"].append(dict(seconds=time.monotonic()-start, rows=rows))
            print("REPEAT", arm, rep, result["repeats"][-1]["seconds"], flush=True)
    finally:
        b.close()
    result["wall_s"] = time.monotonic()-started
    (out/(arm+".json")).write_text(json.dumps(result, allow_nan=False))


if __name__ == "__main__":
    main(sys.argv[1])
