"""Summarize complete no-spin matched triplets per seed, without pooling trials."""
import csv
import json
from pathlib import Path
import statistics
import sys

rows = []
for directory in sys.argv[1:]:
    for path in sorted(Path(directory).glob("case-*/*/comparison.json")):
        data = json.loads(path.read_text())
        rows.append({k: data[k] for k in ["seed", "shoulder", "mode", "next_ess",
                                         "next_scatter", "next_shift", "predictive"]})
if not rows:
    raise ValueError("No comparisons")
for r in rows:
    r["shoulder"] = int(r["shoulder"])
writer = csv.DictWriter(sys.stdout, fieldnames=rows[0].keys())
writer.writeheader()
writer.writerows(rows)
for shape in sorted({r["shoulder"] for r in rows}):
    by_mode = {}
    for name in ("ordinary", "corrected", "residual"):
        group = [r for r in rows if r["shoulder"] == shape and r["mode"] == name]
        by_mode[name] = {r["seed"]:r for r in group}
        if not group or len(group) != len(by_mode[name]) or by_mode[name].keys() != by_mode["ordinary"].keys():
            raise ValueError("Missing or duplicate comparison")
        medians = [round(statistics.median(r[k] for r in group), 6)
                   for k in ("next_ess","next_scatter","next_shift","predictive")]
        wins = sum(r["next_ess"] > by_mode["ordinary"][r["seed"]]["next_ess"] for r in group)
        print(shape, name, medians, wins, "of", len(group), file=sys.stderr)
