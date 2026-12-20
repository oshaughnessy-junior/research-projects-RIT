"""Run from the directory holding the six held.py outputs."""
import json
from pathlib import Path
import numpy as np

arms = ["fresh", "single", "local", "waveform", "detector", "reference"]
data = {k: json.loads(Path(k+".json").read_text()) for k in arms}
for key in ("points_sha", "sky_sha", "centers", "keys", "log_pq"):
    assert all(d[key] == data["fresh"][key] for d in data.values())
meta = data["fresh"]
assert len(set(map(tuple,meta["keys"]))) == 32
assert all(k[1]>=16000 for k in meta["keys"])
out = {k:meta[k] for k in ("points_sha","sky_sha","centers","keys")}
banks = {}
def matrix(arm, field):
    return np.array([[r[field] for r in rep["rows"]] for rep in data[arm]["repeats"]])
def logmean(x):
    return np.logaddexp.reduce(x,axis=0)-np.log(len(x))
reference = matrix("reference","lnL")
assert reference.shape == (8,32)
truth = logmean(reference)
pq = np.array(meta["log_pq"])
logz = np.logaddexp.reduce(truth+pq)
mass = np.exp(truth+pq-logz)
out.update(point_ess=float(1/(mass@mass)), reference_s=data["reference"]["wall_s"],
           reference_half_rms=float(np.sqrt(mass @ (logmean(reference[:4])-logmean(reference[4:]))**2)))
for name in arms[:-1]:
    d = data[name]
    ll = matrix(name, "lnL")
    assert ll.shape == (3,32) and np.isfinite(ll).all()
    err = (ll-truth)**2 @ mass
    seconds = np.array([rep["seconds"] for rep in d["repeats"]])
    delta = np.logaddexp.reduce(ll+pq,axis=1)-logz
    result = dict(wall_s=d["wall_s"],seconds=seconds.tolist(),delta_lnZ=delta.tolist(),
                  pooled_delta=float(logmean(delta)),wmse=err.tolist(),
                  rms=float(np.sqrt(err.mean())),cost=float(d["wall_s"]*err.mean()),
                  per_rep=(seconds*err).tolist(),worst=float(np.max(abs(ll-truth))),
                  worker_int_s=float(matrix(name,"t_int").sum()),
                  worker_like_s=float(matrix(name,"t_like").sum()))
    setup = 0.
    if name != "fresh":
        memberships = []
        frac = []
        for s,rep in enumerate(d["repeats"]):
            sources = []
            parts = []
            for r in rep["rows"]:
                a = r["anchor"]
                key = tuple(a["source"])
                assert key[0] < 5
                assert banks.setdefault(("single" if name=="single" else "local",s,key), a["bank"])==a["bank"]
                sources.append(key)
                parts.append(a["fraction"])
                setup += a["setup_s"]
            memberships.append(sources)
            frac.append(float(mass @ parts))
        assert memberships[0]==memberships[1]==memberships[2]
        if name in ("waveform", "detector"):
            result["selection_s"] = sum(r["anchor"]["selection_s"] for rep in d["repeats"] for r in rep["rows"])
            result["median_best"] = float(np.median([max(r["anchor"]["scores"]) for r in d["repeats"][0]["rows"]]))
            result["changed"] = sum(r["anchor"]["source"] != baseline["anchor"]["source"]
                                    for r, baseline in zip(d["repeats"][0]["rows"], data["local"]["repeats"][0]["rows"]))
        result.update(source_counts={str(k):memberships[0].count(k) for k in sorted(set(memberships[0]))},
                      weighted_bank_share=frac, setup_s=setup)
    # Optimistic sensitivity. Remove all measured bank setup (including upload),
    # then add one full setup charge amortized over 36514 rows per 96 evaluations.
    result["warm_cost"] = float(err.mean()*(seconds.sum()-setup))
    result["amortized_cost"] = float(err.mean()*(seconds.sum()-setup+setup*96/36514))
    out[name] = result
assert len(banks) == len(set(banks.values()))
out["banks"] = len(banks)
for name in ("waveform", "detector"):
    candidate = out[name]
    candidate["wins"] = int(np.sum(np.array(candidate["per_rep"]) < out["fresh"]["per_rep"]))
    candidate["go"] = bool(candidate["wins"]>=2 and abs(candidate["pooled_delta"])<.1 and
                           candidate["cost"]<=.9*min(out[k]["cost"] for k in arms[:3]))
# Secondary diagnostics only. These do not change the pre-registered gate.
out["sensitivity"] = {}
for tag, ref in (("first_half", reference[:4]), ("second_half", reference[4:]),
                 ("uniform", reference)):
    y = logmean(ref)
    lw = y+pq if tag != "uniform" else np.zeros_like(y)
    q = np.exp(lw-np.logaddexp.reduce(lw))
    out["sensitivity"][tag] = {
        arm:float(np.sqrt(np.mean((matrix(arm,"lnL")-y)**2 @ q))) for arm in arms[:-1]}
for arm in arms[:-1]:
    ll = matrix(arm,"lnL")
    out[arm]["replicate_rms_scatter"] = float(np.sqrt(np.var(ll, axis=0, ddof=1) @ mass))
    out[arm]["max_point_mass"] = float(mass.max())
print(json.dumps(out,indent=2,allow_nan=False))
