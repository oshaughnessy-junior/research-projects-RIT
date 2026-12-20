"""Prepare temporary derivatives of the pinned GPL LALSimulation sources.

Use only the checked release files. Keep generated code in the build directory.
"""

import hashlib
from pathlib import Path
import re
import sys

src = Path(sys.argv[1])
here = Path(__file__).resolve().parent
for row in (here / "sources.sha256").read_text().splitlines():
    digest, name = row.split()
    if hashlib.sha256((src / name).read_bytes()).hexdigest() != digest:
        raise ValueError("requires unmodified lalsuite-v8.0.2 " + name)


def lines(name, *ranges):
    data = (src / name).read_text().splitlines(True)
    return "\n".join("".join(data[i - 1 : j]) for i, j in ranges)


def spin(*ranges):
    return lines("LALSimInspiralSpinTaylor.c", *ranges)


notice = spin((1, 18))
constants = spin((39, 57))
pn = lines("LALSimInspiralPNCoefficients.c", (2178, 2183), (2211, 2223), (2250, 2255))
rhs = pn + spin(
    (81, 87), (481, 783), (2338, 2414), (2426, 2502), (2514, 2524), (2538, 2669)
)
rhs = re.sub(r"\bUNUSED\b", "", rhs)
rhs = re.sub(
    r"\bXLALSimInspiral(SpinDerivativesAvg|SetEnergyPNTermsAvg|SpinTaylorT4DerivativesAvg)\b",
    r"gpu\1",
    rhs,
)
rhs = re.sub(r"(?m)^(static REAL8|INT4 gpu|static int XLAL)", r"__device__ \1", rhs)
rhs = rhs.replace(
    "__device__ INT4 gpuSpinTaylorT4DerivativesAvg",
    "__device__ __noinline__ INT4 gpuSpinTaylorT4DerivativesAvg",
)
# All four cross products are local fixed-size vectors.
for name in ["LNhcS1", "LNhcS2", "S1cS2", "Om"]:
    rhs = re.sub(r"REAL8 \*" + name + r"\s*=\s*NULL;", "double " + name + "[3];", rhs)
    rhs = rhs.replace("XLALSimInspiralVectorCrossProduct(&" + name, "cross3(" + name)
    rhs = rhs.replace("XLALFree(" + name + ");", ";").replace(name + "=NULL;", "")
rhs = re.sub(
    r"XLALPrintError\(.*?XLAL_ERROR\(XLAL_EINVAL\);", "return -1;", rhs, flags=re.S
)
Path("rhs.inc").write_text(notice + constants + rhs)

# Preserve LAL's initial conditions, time order, final frequency cut and units.
wrapper = (
    spin((4268, 4311), (4313, 4415))
    + """
    if(approx!=SpinTaylorT4 || !params) abort();
    len = integrate_cuda(params,yinit,sgn*deltaT/Msec,&yout,&intreturn);
    if (!len || !yout) abort();
    ++spin_calls;
"""
    + spin((4462, 4587))
)
Path("orbit.c").write_text(
    notice
    + """
#include <lal/LALSimIMR.h>
#include <lal/LALSimInspiral.h>
#include <lal/TimeSeries.h>
#include <lal/AVFactories.h>
#include <lal/Units.h>
#include <lal/Date.h>
#include <stdlib.h>
int spin_calls;
extern int integrate_cuda(XLALSimInspiralSpinTaylorTxCoeffs *,double *,double,REAL8Array **,int *);
"""
    + constants
    + wrapper
)

# Extract just the pointwise seed expressions (never CPU frequency loops).
units = [
    (src / row.split()[1]).read_text()
    for row in (here / "sources.sha256").read_text().splitlines()
    if "PhenomX" in row
]
defs = {}
for text in units:
    code = re.sub(r"/\*.*?\*/|//[^\n]*", "", text, flags=re.S)
    for m in re.finditer(
        r"(?m)^[ \t]*(?:static\s+)?(?:inline\s+)?(?:double|REAL8|COMPLEX16|int|bool|INT4)\s+(\w+)\s*\([^;{}]*\)\s*\{",
        code,
    ):
        depth = 1
        for i in range(m.end(), len(code)):
            depth += (code[i] == "{") - (code[i] == "}")
            if not depth:
                break
        defs[m[1]] = code[m.start() : i + 1].strip()
done = {}


def add(name):
    if name in done:
        return
    body = defs[name]
    for dep in re.findall(r"\b(\w+)\s*\(", body):
        if dep != name and dep in defs:
            add(dep)
    done[name] = body


for name in [
    "IMRPhenomX_Initialize_Powers",
    "IMRPhenomX_Amplitude_22",
    "IMRPhenomX_Phase_22",
] + [
    "IMRPhenomXHM_" + what + "_" + mix
    for what in ["Amplitude", "Phase"]
    for mix in ["ModeMixing", "noModeMixing"]
]:
    add(name)
chunks = []
for name, body in done.items():
    body = re.sub(r"\bUNUSED\b", "", body).replace("double complex", "COMPLEX16")
    body = re.sub(r"\bXLAL_CHECK\([^;]+;", "", body)
    body = re.sub(r"\bXLAL_ERROR(?:_REAL8)?\([^;]+;", "return NAN;", body)
    body = re.sub(r"\bXLALPrint(?:Error|Warning)\([^;]+;", ";", body)
    body = re.sub(r"\b(?:powers_of_lalpiHM|powers_of_lalpi)\b", "pi_powers", body)
    body = re.sub(r"\b(?:" + "|".join(done) + r")\b", lambda m: "dev_" + m[0], body)
    chunks.append("__device__ " + body)
Path("seeds.inc").write_text(
    "\n".join(text[: text.index("*/") + 2] for text in units) + "\n" + "\n".join(chunks)
)


# LAL C stores complex coefficients as adjacent scalar pairs. Preserve
# the ABI of the imported structures and convert only the device loads.
s = Path("seeds.inc").read_text()
i = s.index("__device__ static double dev_IMRPhenomXHM_Inspiral_PNAmp_21Ansatz")
s = s[:i] + re.sub(
    r"pAmp->(?:x(?:05|1|15|25|2|3)|pn\w+)\b|pWFlm->mixingCoeffs\[\d\]",
    r"zload(\g<0>)",
    s[i:],
)
Path("seeds.inc").write_text(s.replace("COMPLEX16", "Complex"))
