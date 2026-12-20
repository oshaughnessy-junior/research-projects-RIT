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
cp "$here"/{orbit.cu,seeds.cu,costs.h} "$here"/../{setup.c,device.py,check.py} .
gcc -std=gnu11 -O2 -Iinclude -I"$E/include" -c orbit.c
gcc -std=gnu11 -DXPNR_CUDA -O2 -Iinclude -I"$E/include" -c setup.c
flags=(-std=c++17 -O3 "-arch=${GPU_ARCH:-sm_120}" --fmad=false -Iinclude -I"$E/include")
"$CUDA_PATH/bin/nvcc" "${flags[@]}" -c orbit.cu -o cudaorbit.o
"$CUDA_PATH/bin/nvcc" "${flags[@]}" -c seeds.cu -o seeds.o
gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit \
    setup.o seeds.o orbit.o cudaorbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm \
    -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o evolve802

# Optional persistent worker. Linux/glibc only. The two entry points in
# orbit.cu share the same integrator, with different launch policies.
if [[ ${BUILD_XPNR_WORKER:-0} == 1 ]]; then
    cp "$here"/{worker.c,share.h,check_roll.py,check_batch.py,check_ipc.py,check_angles.py,check_angle_defaults.py,isolate_angle_defaults.py,check_pairs.py,check_share.py,check_overlap.py,audit_grids.c,request.h,worker.py,check_worker.py,wide.py,check_wide.py} .
    gcc -std=gnu11 -DXPNR_CUDA -O2 -Iinclude -I"$E/include" -c worker.c
    "$CUDA_PATH/bin/nvcc" "${flags[@]}" -DXPNR_WORKER -c orbit.cu -o worker_orbit.o
    gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit \
        worker.o seeds.o orbit.o worker_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm \
        -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o worker802
    gcc -std=gnu11 -DXPNR_CUDA -DSHARE_ORBITS -O2 -Iinclude -I"$E/include" -c worker.c -o shared.o
    gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit \
        shared.o seeds.o orbit.o worker_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm \
        -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o shared802
    gcc -std=gnu11 -DXPNR_CUDA -DSHARE_ORBITS -DPAIRED_GRIDS -O2 -Iinclude -I"$E/include" -c worker.c -o paired.o
    gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit \
        paired.o seeds.o orbit.o worker_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm \
        -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o paired802
    gcc -std=gnu11 -DXPNR_CUDA -DSHARE_ORBITS -DCOMPACT_ANGLES -O2 -Iinclude -I"$E/include" -c worker.c -o angles.o
    gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit \
        angles.o seeds.o orbit.o worker_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm \
        -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o angles802
    if [[ ${BUILD_XPNR_IPC:-0} == 1 ]]; then
        diag=()
        if [[ ${XPNR_COSTS:-0} == 1 ]]; then diag=(-DXPNR_COSTS); fi
        gcc "${diag[@]}" -std=gnu11 -DXPNR_CUDA -DSHARE_ORBITS -DCOMPACT_ANGLES -DRESIDENT_SEEDS -O2 -Iinclude -I"$E/include" -c worker.c -o ipc.o
        "$CUDA_PATH/bin/nvcc" "${flags[@]}" "${diag[@]}" -DRESIDENT_SEEDS -c seeds.cu -o ipc_seeds.o
        "$CUDA_PATH/bin/nvcc" "${flags[@]}" "${diag[@]}" -DXPNR_WORKER -DCOMPACT_ANGLES -c orbit.cu -o ipc_orbit.o
        gcc -Wl,--export-dynamic-symbol=XLALSimInspiralSpinTaylorPNEvolveOrbit \
            ipc.o ipc_seeds.o orbit.o ipc_orbit.o -L"$E/lib" -llalsimulation -llal -lgsl -lm \
            -L"$CUDA_PATH/lib64" -lcudart -lstdc++ -o ipc802
    fi
fi
