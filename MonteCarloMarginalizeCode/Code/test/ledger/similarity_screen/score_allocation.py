"""Score the allocation screen in a directory containing the five arm JSON files."""
import json
from pathlib import Path

import numpy as np

controls = {0: "fresh", 16384: "quarter", 32768: "detector"}
arms = [*controls.values(), "adaptive"]
data = {k: json.loads(Path(k + ".json").read_text()) for k in arms + ["reference"]}
base = data["fresh"]
out = {k: base[k] for k in ("points_sha", "sky_sha", "centers", "keys")}
for k in (*out, "log_pq"):
    assert all(d[k] == base[k] for d in data.values())
assert len(set(map(tuple, base["keys"]))) == 64
assert all(20000 <= i < 20048 for _, i in base["keys"])


def matrix(name):
    return np.array([[r["lnL"] for r in rep["rows"]] for rep in data[name]["repeats"]])


def logmean(x):
    return np.logaddexp.reduce(x, axis=0) - np.log(len(x))


reference = matrix("reference")
assert reference.shape == (8, 64)
truth = logmean(reference)
pq = np.array(base["log_pq"])
logz = np.logaddexp.reduce(truth + pq)
mass = np.exp(truth + pq - logz)
out.update(point_ess=float(1 / (mass @ mass)), reference_s=data["reference"]["wall_s"],
           reference_half_rms=float(np.sqrt(mass @ (logmean(reference[:4])-logmean(reference[4:]))**2)))
banks = {}
rows = data["adaptive"]["repeats"]
counts = np.array([r["anchor"]["count"] for r in rows[0]["rows"]])
out["allocation"] = {}
for n, control in controls.items():
    mask = counts == n
    out["allocation"][control] = dict(points=int(mask.sum()), mass=float(mass[mask].sum()))
    assert np.array_equal(matrix("adaptive")[:, mask], matrix(control)[:, mask])
out["mean_fraction"] = float(counts.mean()/65536)
out["weighted_fraction"] = float(mass @ counts/65536)
for name in arms:
    d = data[name]
    ll = matrix(name)
    assert ll.shape == (3, 64) and np.isfinite(ll).all()
    err = (ll-truth)**2 @ mass
    seconds = np.array([rep["seconds"] for rep in d["repeats"]])
    delta = np.logaddexp.reduce(ll+pq, axis=1)-logz
    result = dict(wall_s=d["wall_s"], seconds=seconds.tolist(), delta_lnZ=delta.tolist(),
                  pooled_delta=float(logmean(delta)), wmse=err.tolist(),
                  rms=float(np.sqrt(err.mean())), cost=float(d["wall_s"]*err.mean()),
                  per_rep=(seconds*err).tolist(), worst=float(np.max(abs(ll-truth))),
                  worker_int_s=float(sum(r["t_int"] for rep in d["repeats"] for r in rep["rows"])),
                  worker_like_s=float(sum(r["t_like"] for rep in d["repeats"] for r in rep["rows"])),
                  replicate_scatter=float(np.sqrt(np.var(ll, axis=0, ddof=1) @ mass)))
    setup = selection = 0.
    used = set()
    shares = []
    if name != "fresh":
        for s, rep in enumerate(d["repeats"]):
            frac = []
            for j, r in enumerate(rep["rows"]):
                a = r["anchor"]
                n = a["count"]
                scores = a["scores"]
                assert np.allclose(scores, rows[0]["rows"][j]["anchor"]["scores"], rtol=1e-9, atol=1e-12)
                if name == "adaptive":
                    best = max(scores)
                    assert n == counts[j] == (0 if best < .25 else 16384 if best < .4 else 32768)
                else:
                    assert controls[n] == name
                if n:
                    assert a["source"] == base["centers"][int(np.argmax(scores))]
                    key = (s, tuple(a["source"]), n)
                    assert banks.setdefault(key, a["bank"]) == a["bank"]
                    used.add(key)
                else:
                    assert "bank" not in a and a["fraction"] == 0.
                frac.append(a["fraction"])
                setup += a["setup_s"]
                selection += a["selection_s"]
            shares.append(float(mass @ frac))
    result.update(banks=len(used), setup_s=setup, selection_s=selection, shares=shares,
                  amortized=float(err.mean()*(seconds.sum()-setup+setup*192/36514)))
    result["subset_rms"] = {}
    for n, label in controls.items():
        mask = counts == n
        if mask.any():
            result["subset_rms"][label] = float(np.sqrt(np.mean((ll[:,mask]-truth[mask])**2 @
                                                                mass[mask]/mass[mask].sum())))
    out[name] = result
assert len(banks) == len(set(banks.values()))
candidate = out["adaptive"]
out["wins"] = int(np.sum(np.array(candidate["per_rep"]) < out["fresh"]["per_rep"]))
out["go"] = bool(out["wins"] >= 2 and 0 in counts and counts.max() > 0
                 and abs(candidate["pooled_delta"]) < .1
                 and candidate["cost"] <= .9 * min(out[k]["cost"] for k in controls.values()))
out["sensitivity"] = {}
for tag, ref in (("first_half", reference[:4]), ("second_half", reference[4:]),
                 ("uniform", reference)):
    y = logmean(ref)
    lw = y+pq if tag != "uniform" else np.zeros_like(y)
    q = np.exp(lw-np.logaddexp.reduce(lw))
    out["sensitivity"][tag] = {
        arm: float(np.sqrt(np.mean((matrix(arm)-y)**2 @ q))) for arm in arms}
# Secondary comparisons only. Exclude first-repeat compilation and remove
# setup charges to estimate a favorable warm limit with fixed bank reuse.
for name in arms:
    repeats = data[name]["repeats"][1:]
    warm = [r["seconds"]-sum(x.get("anchor", {}).get("setup_s", 0.) for x in r["rows"])
            for r in repeats]
    out[name]["warm_192_score"] = float(3*np.mean(warm)*np.mean(out[name]["wmse"]))
    keep = counts > 0
    if keep.any():
        out[name]["selected_rms"] = float(np.sqrt(np.mean(
            (matrix(name)[:, keep]-truth[keep])**2 @ mass[keep]/mass[keep].sum())))
print(json.dumps(out, indent=2, allow_nan=False))
