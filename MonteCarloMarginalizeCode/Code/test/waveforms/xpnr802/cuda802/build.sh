#!/usr/bin/env bash
# Build in fresh scratch from the matching LALSuite source tree and prefix.
set -eu
: "${E:?set E to the installed 8.0.2 prefix}"
: "${SRC:?set SRC to the lalsuite-v8.0.2 source checkout}"
: "${CUDA_PATH:?set CUDA_PATH to the CUDA toolkit}"
here=$(cd "$(dirname "$0")" && pwd)
lib=$SRC/lalsimulation/lib
mkdir include
while read -r digest name; do
    cp "$lib/$name" include/
done < "$here/../headers.sha256"
(cd include; sha256sum -c "$here/../headers.sha256")
"$E/bin/python" "$here/generate.py" "$lib"
cp "$here"/{orbit.cu,seeds.cu} "$here"/../{setup.c,device.py,check.py} .
gcc -std=gnu11 -O2 -Iinclude -I"$E/include" -c orbit.c
gcc -std=gnu11 -DXPNR_CUDA -O2 -Iinclude -I"$E/include" -c setup.c
flags=(-std=c++17 -O3 "-arch=${GPU_ARCH:-sm_120}" --fmad=false -Iinclude -I"$E/include")
"$CUDA_PATH/bin/nvcc" "${flags[@]}" -c orbit.cu -o cudaorbit.o
"$CUDA_PATH/bin/nvcc" "${flags[@]}" -c seeds.cu -o seeds.o
gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit \
    setup.o seeds.o orbit.o cudaorbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm \
    -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o evolve802
