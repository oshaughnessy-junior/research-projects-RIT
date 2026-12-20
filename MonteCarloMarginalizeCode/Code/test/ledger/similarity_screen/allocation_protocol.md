# Detector-guided allocation screen

Use the four sources, network affinity and public GW150914 parent from
screen 15. Select from the maximum affinity on independent common probes
(8192, seed 20261227) before estimator draws. Below .25 use fresh only,
from .25 to below .40 allocate 25% to the chosen bank, otherwise 50%.
Thresholds informed only by the previous affinity distribution. Compare
fresh, adaptive, fixed 25% and fixed 50% in that order on a single A100.
First 16 valid indices per stream from 20000 through 20047. Three paired
repetitions with seed 20261225, 65536 target draws per point. Independent
eight-repeat fresh linear-mean reference with seed 20261226. Use weights
proportional to reference likelihood times prior/proposal. Require all rows
and conditional products, independent streams, both fresh and shared paths,
matched allocation controls, absolute pooled subset log evidence delta
under 0.1 nat. Advance only for at least 10% reduction against all controls
in weighted log MSE times elapsed backend seconds including selection and
setup, and wins over fresh in two or more repeats. Report setup amortization
and subset errors separately. No automatic promotion.
