// GPL-2.0-or-later. RKF45 with LAL's Hermite output on uniform samples.
// One sequential trajectory per call. Bounded for the 20 Hz fixtures only.
#include <lal/LALSimIMR.h>
#include <lal/LALConstants.h>
#include <lal/AVFactories.h>
#include <cuda_runtime.h>
#include <gsl/gsl_errno.h>
#include <cstdio>
#include <cstdlib>
#include <vector>

__device__ void cross3(double *v,double a,double b,double c,double x,double y,double z){
    v[0]=b*z-c*y; v[1]=c*x-a*z; v[2]=a*y-b*x;
}
#include "rhs.inc"
using Params=XLALSimInspiralSpinTaylorTxCoeffs;
constexpr int N=14, capacity=131072;
struct Start { double y[N]; };
struct Status { int count,reason; };

__global__ void evolve(Params p, Start initial, double dt, double *out, Status *status) {
    double y[N],tmp[N],k[7][N];
    double t=0, sample=0, h=dt;
    int count=1;
    out[0]=0;
    for(int i=0;i<N;i++) out[1+i]=y[i]=initial.y[i];
    status->count=0;
    for(int step=0;step<100000;step++){
        if(gpuSpinTaylorT4DerivativesAvg(t,y,k[0],&p))return;
        #define STAGE(j,expr) do { \
            for(int i=0;i<N;++i) tmp[i]=y[i]+h*(expr); \
            if(gpuSpinTaylorT4DerivativesAvg(t,tmp,k[j],&p)) return; \
        } while(0)
        STAGE(1,k[0][i]/4);
        STAGE(2,3./32*k[0][i]+9./32*k[1][i]);
        STAGE(3,(1932*k[0][i]-7200*k[1][i]+7296*k[2][i])/2197);
        STAGE(4,439./216*k[0][i]-8*k[1][i]+3680./513*k[2][i]-845./4104*k[3][i]);
        STAGE(5,-8./27*k[0][i]+2*k[1][i]-3544./2565*k[2][i]+1859./4104*k[3][i]-11./40*k[4][i]);
        STAGE(6,16./135*k[0][i]+6656./12825*k[2][i]+28561./56430*k[3][i]-9./50*k[4][i]+2./55*k[5][i]);
        #undef STAGE
        double err=0;
        for(int i=0;i<N;i++){
            double diff=k[0][i]/360-128./4275*k[2][i]-2197./75240*k[3][i]+k[4][i]/50+2./55*k[5][i];
            if(!isfinite(tmp[i]) || !isfinite(diff)) return;
            err=fmax(err,fabs(h*diff)/(1e-12+1e-12*fabs(tmp[i])));
        }
        if(err>1.1) {
            h*=fmax(.2,.9/pow(err,.2));
            continue;
        }
        double prev=t;
        t+=h;
        while(fabs(sample+dt)<fabs(t)) {
            if(count>=capacity)return;
            sample+=dt;
            double used=t-prev,r=(sample-prev)/used;
            double w=r*r*(4*r-3);
            double *dest=out+(N+1)*count++;
            dest[0]=sample;
            for(int i=0;i<N;i++)
                dest[i+1]=(1-w)*y[i]+w*tmp[i]+used*r*(1-r)*k[0][i]+4*used*r*r*(1-r)*k[5][i];
        }
        int reason=XLALSimInspiralSpinTaylorStoppingTest(t,tmp,k[6],&p);
        if(reason){
            status->count=count;
            status->reason=reason;
            return;
        }
        for(int i=0;i<N;i++) y[i]=tmp[i];
        if(err<.5)h*=fmin(5.,fmax(1.,.9/pow(err,1./6)));
    }
}

#define CUDA(call) do {cudaError_t e=(call); if(e!=cudaSuccess){ \
    fprintf(stderr,"%s: %s\n",#call,cudaGetErrorString(e)); abort();}}while(0)

extern "C" int integrate_cuda(Params *p,double *y,double dt,REAL8Array **output,int *reason) {
    Start init;
    for(int i=0;i<N;i++)init.y[i]=y[i];
    double *rows;
    Status *d,s;
    CUDA(cudaMalloc(&rows,capacity*(N+1)*sizeof(double)));
    CUDA(cudaMalloc(&d,sizeof(Status)));
    evolve<<<1,1>>>(*p,init,dt,rows,d);
    CUDA(cudaGetLastError());
    CUDA(cudaMemcpy(&s,d,sizeof(s),cudaMemcpyDeviceToHost));
    if(s.count<1 || s.count>capacity) {
        fprintf(stderr,"SpinTaylor GPU integration failed dt=%g f=%g,%g\n",dt,p->fStart,p->fEnd);
        abort();
    }
    std::vector<double> host((N+1)*s.count);
    CUDA(cudaMemcpy(host.data(),rows,host.size()*sizeof(double),cudaMemcpyDeviceToHost));
    CUDA(cudaFree(rows));
    CUDA(cudaFree(d));
    *output=XLALCreateREAL8ArrayL(2,N+1,s.count);
    if(!*output)abort();
    for(int i=0;i<s.count;i++)for(int j=0;j<=N;j++)
        (*output)->data[j*s.count+i]=host[i*(N+1)+j];
    *reason=s.reason;
    return s.count;
}
