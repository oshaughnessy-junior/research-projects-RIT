// GPL-2.0-or-later. Host fits and device evaluation of the dense XPNR seeds.
#include <lal/LALSimIMR.h>
#include "LALSimIMRPhenomXPHM.h"
#include "LALSimIMRPhenomX_PNR.h"
#include <thrust/complex.h>
#include <cuda_runtime.h>
#include "costs.h"

using Complex=thrust::complex<double>;
template<class V>
__device__ Complex zload(const V& value) {
    using T=typename std::conditional<sizeof(V)==16,double,float>::type;
    auto xy=reinterpret_cast<const T*>(&value);
    return Complex(xy[0],xy[1]);
}
#define I Complex(0.,1.)
#define cabs thrust::abs
#define carg thrust::arg
#define cexp thrust::exp
#define conj thrust::conj
__device__ __constant__ IMRPhenomX_UsefulPowers pi_powers;
#include "seeds.inc"

struct Fits {
    IMRPhenomXWaveformStruct w;
    IMRPhenomXAmpCoefficients a;
    IMRPhenomXPhaseCoefficients p;
    IMRPhenomXHMWaveformStruct hm;
    IMRPhenomXHMAmpCoefficients ha;
    IMRPhenomXHMPhaseCoefficients hp;
    double shift,ref;
};

__global__ void evaluate(Fits *f,int l,int k,int start,int n,double2 *out,double *unwrapped){
    int i=blockIdx.x*blockDim.x+threadIdx.x;
    if(i>=n)return;
    auto *w=&f->w;
    double mf=w->M_sec*((i+start)*w->deltaF);
    IMRPhenomX_UsefulPowers u;
    dev_IMRPhenomX_Initialize_Powers(&u,mf);
    // LAL temporarily changes InspRescaleFactor inside the HM ansatz.
    // Each frequency needs private coefficients even when AmpEMR is zero.
    auto ha=f->ha;
    double amp,phi;
    if(l==2 && k==2){
        amp=dev_IMRPhenomX_Amplitude_22(mf,&u,&f->a,w);
        phi=dev_IMRPhenomX_Phase_22(mf,&u,&f->p,w)/w->eta+f->shift*mf+f->ref;
        unwrapped[i]=phi;
    }else if(f->hm.MixingOn){
        amp=dev_IMRPhenomXHM_Amplitude_ModeMixing(&u,&ha,&f->hp,&f->hm,&f->a,&f->p,w);
        phi=dev_IMRPhenomXHM_Phase_ModeMixing(&u,&ha,&f->hp,&f->hm,&f->a,&f->p,w);
    }else{
        amp=dev_IMRPhenomXHM_Amplitude_noModeMixing(&u,&ha,&f->hm);
        phi=dev_IMRPhenomXHM_Phase_noModeMixing(&u,&f->hp,&f->hm,w);
    }
    amp*=l%2?-w->amp0:w->amp0;
    out[i]=make_double2(amp*cos(phi),amp*sin(phi));
}

#define CUDA(call) do {cudaError_t e=(call); if(e!=cudaSuccess){ \
    fprintf(stderr,"%s: %s\n",#call,cudaGetErrorString(e)); abort();}}while(0)

#ifdef RESIDENT_SEEDS
// Dedicated allocation. No pooled memory is exported.
static double *slab;
extern "C" int seed_point(void);
extern "C" void publish_seeds(void){
    cudaIpcMemHandle_t handle;
    static_assert(sizeof(handle)==64);
    CUDA(cudaMalloc(&slab,32*11*32768*sizeof(double)));
    CUDA(cudaIpcGetMemHandle(&handle,slab));
    if(fwrite(&handle,1,sizeof(handle),stdout)!=sizeof(handle)||fflush(stdout))abort();
}
extern "C" void finish_seeds(void){ CUDA(cudaDeviceSynchronize()); }
#endif
extern "C" void cuda_seed(IMRPhenomXWaveformStruct *w,LALDict *opts,int l,int k,
                          int first,int n,double *h,double *phase,size_t wfbytes,
                          IMRPhenomXPhaseCoefficients *ph,double *shift) {
    if(wfbytes!=sizeof(*w) || w->IMRPhenomXPNRForceXHMAlignment)abort();
    BEGIN_COST(fit_start);
    Fits f{};
    if(l==2 && k==2){
        if(IMRPhenomXGetAmplitudeCoefficients(w,&f.a) || IMRPhenomXGetPhaseCoefficients(w,&f.p))abort();
        IMRPhenomX_Phase_22_ConnectionCoefficients(w,&f.p);
        f.shift=IMRPhenomX_TimeShift_22(&f.p,w);
        // The same (2,2) connection is needed immediately by asym().
        *ph=f.p;
        *shift=f.shift;
        IMRPhenomX_UsefulPowers u;
        IMRPhenomX_Initialize_Powers(&u,w->MfRef);
        f.ref=2*w->phi0+LAL_PI_4-f.shift*w->MfRef-IMRPhenomX_Phase_22(w->MfRef,&u,&f.p,w)/w->eta;
    }else{
        QNMFits q{};
        IMRPhenomXHM_Initialize_QNMs(&q);
        IMRPhenomXHM_SetHMWaveformVariables(l,k,&f.hm,w,&q,opts);
        if(f.hm.Ampzero || f.hm.IMRPhenomXHMReleaseVersion!=122019)abort();
        if(IMRPhenomXGetPhaseCoefficients(w,&f.p))abort();
        IMRPhenomXHM_FillAmpFitsArray(&f.ha);
        IMRPhenomXHM_FillPhaseFitsArray(&f.hp);
        if(f.hm.MixingOn){
            GetSpheroidalCoefficients(&f.hp,&f.p,&f.hm,w);
            if(IMRPhenomXGetAmplitudeCoefficients(w,&f.a))abort();
        }
        IMRPhenomXHM_GetAmplitudeCoefficients(&f.ha,&f.hp,&f.a,&f.p,&f.hm,w);
        IMRPhenomXHM_GetPhaseCoefficients(&f.ha,&f.hp,&f.a,&f.p,&f.hm,w,opts);
        if(f.hm.AmpEMR==1)abort(); // alternate polynomial mutates its coefficients
    }
    f.w=*w;
    ADD_COST(2,fit_start);
    BEGIN_COST(launch_start);
    // Seed calls are serialized in the single-threaded helper. Keep
    // scratch space across calls, including alternating grid lengths.
    static Fits *d=nullptr;
    static double2 *out=nullptr;
    static double *unwrapped=nullptr;
    if(n<1 || n>32768)abort();
    if(!d){
        CUDA(cudaMemcpyToSymbol(pi_powers,&powers_of_lalpi,sizeof(pi_powers)));
        CUDA(cudaMalloc(&d,sizeof(f)));
#ifndef RESIDENT_SEEDS
        CUDA(cudaMalloc(&out,32768*sizeof(double2)));
        CUDA(cudaMalloc(&unwrapped,32768*sizeof(double)));
#endif
    }
#ifdef RESIDENT_SEEDS
    const int id=l==2?k-1:k;
    double *base=slab+seed_point()*11*32768;
    out=reinterpret_cast<double2 *>(base+2*id*32768);
    unwrapped=base+10*32768;
#endif
    CUDA(cudaMemcpy(d,&f,sizeof(f),cudaMemcpyHostToDevice));
    evaluate<<<(n+127)/128,128>>>(d,l,k,first,n,out,unwrapped);
    CUDA(cudaGetLastError());
    ADD_COST(3,launch_start);
#ifndef RESIDENT_SEEDS
    CUDA(cudaMemcpy(h,out,n*sizeof(double2),cudaMemcpyDeviceToHost));
    if(l==2 && k==2)CUDA(cudaMemcpy(phase,unwrapped,n*sizeof(double),cudaMemcpyDeviceToHost));
#endif
}
