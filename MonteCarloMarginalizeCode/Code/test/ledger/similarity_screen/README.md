# Offline angular similarity screen

For development on the public GW150914 four-second, 2048 Hz H1/L1 IMRPhenomXPHM
fixture only. Requires the resident engine's CuPy environment and a completed
four-stream run with version 5 frozen, per-version network sky, two-sided
frequency modes through l=4, a 65536-draw tile and eight conditional draws.
Use data-start 1126259460.391 and data-end 1126259464.391. The waveform
signature uses the corresponding 0.25 Hz grid. Do not use other grids.
See [protocol](protocol.md) for the fixed split, seeds and criteria.

Use a fresh scratch directory with the same public inputs, paths and cache
as the original run. Create out/, ledger/artifacts/ and ledger/ledger/.
Copy engine.json, config.json and config.sha256 into ledger/. Copy only
proposal-v*.json into ledger/artifacts/ and only shard-v01 through v04
JSONL rows into ledger/ledger/. Copy sky_proposal.v05.json to sky.json at
the scratch root. Never symlink into the original run. The harness writes
a scratch proposal with the arm's backend label and does not refit the sky.

Set CODE to MonteCarloMarginalizeCode/Code in the tested checkout. From
scratch on an allocated GPU, use one thread for BLAS and OpenMP and run

    export PYTHONPATH="$CODE:$CODE/test/ledger"
    export PATH="$CODE/bin:$PATH"
    set -e
    for arm in fresh waveform detector local single reference
    do
        python "$CODE/test/ledger/similarity_screen/held.py" "$arm"
    done
    (cd out && python "$CODE/test/ledger/similarity_screen/score.py")

Do not use optimized Python since assertions enforce screen checks.
The detector comparison normalizes importance weights on common independent
probes before taking square-root overlap. It includes both the detector
network response and the observed data. The waveform comparison uses real
normalized complex mode overlap without time or phase maximization or PSD
weighting. Both are offline selectors. Neither is registered for certification.

## Adaptive detector allocation

Use a new independent scratch directory as above. The original six-arm
screen stays available without the flag. For the [allocation screen](allocation_protocol.md)
run the following from scratch.

    for arm in fresh adaptive quarter detector reference
    do
        python "$CODE/test/ledger/similarity_screen/held.py" "$arm" --allocation
    done
    (cd out && python "$CODE/test/ledger/similarity_screen/score_allocation.py")

The 8192 probes use a different seed from integration. The adaptive arm
takes the native fresh path below 0.25 maximum affinity. Otherwise it
requests a quarter or half bank before sampling. Sizes are separate cache
entries. Within a stream the two sizes use the same source seed and should
not be treated as independent replicates. The scorer requires identical
likelihoods for each adaptive row and its corresponding fixed control.
Only this offline harness overrides the default 50% allocation.
