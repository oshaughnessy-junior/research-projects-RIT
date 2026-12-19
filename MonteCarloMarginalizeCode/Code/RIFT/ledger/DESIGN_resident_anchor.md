# Experimental frozen angular transport

Use rift-run with --resident-backend cupy-anchor, inproc transport,
--resident-sky-proposal network-2d, --resident-extrinsic-draws 8,
--resident-cupy-tile 65536, --set n_max_samples=65536 and four streams.
Keep the normal GPU-only NoLoop time and distance marginalization inputs.
Fixed counts only. Learning and the default backend stay unchanged.

Choose the maximum estimated marginal likelihood from completed learning
versions, breaking ties on the ledger key. For source angular likelihood S
and target T use the same distance lookup and time integral. The prior is
uniform in RA, sin(dec), cos(inclination), orbital phase and polarization.
Set K to 1024 times the learned source evidence in raw units. Hold this
heuristic fixed before drawing the frozen rows. For each stream, build a
separate annealed source bank with normalizer estimate Z. Workers rebuild
the identical bank from the run seed, version and stream. Conditional on
the learning history, estimate the target integral as

    Z mean_bank[T / (S + K)] + mean_sky[T K / (S + K) prior/q_sky].

The source posterior density is proportional to S times the prior. Thus
the two population terms sum to the full integral, even where S is tiny.
Each half contributes its own normalized-by-count weights to the reservoir
for conditional distance and time draws. No rejection based on overlap.
This costs another half row of source evaluations per frozen row, plus
162 half rows per bank construction per worker. Setup includes target
upload. The synchronized likelihood timer excludes setup and weighting.

A format-5 certificate requires one distinct bank digest per stream,
a consistent source, the joint table, the original gates and a stream
standard error within lnz_tol. Replays compare bank digests. Treat row
sigma and effective counts as weight diagnostics. Shared particles and
resampling invalidate independent-row error interpretations. Stream
scatter has few degrees of freedom and cannot diagnose a common missed
mode. Require independent replication and posterior comparisons before
drawing conclusions about precision or speed. See test/ledger/test_resident_anchor.py.
