/* Optional diagnostic build. No changes to numerical operations. */
#define _GNU_SOURCE
#include <time.h>
#define cuda_seed timed_seed
#define resolve timed_resolve
#define main worker_main
#include "worker.c"
#undef main
#undef resolve
#undef cuda_seed

static double orbit_seconds,seed_seconds;

static double now(void){
    struct timespec t;
    CHECK(!clock_gettime(CLOCK_MONOTONIC,&t));
    return t.tv_sec+1e-9*t.tv_nsec;
}

extern void resolve(Request *,int);
void timed_resolve(Request *q,int n){
    double start=now();
    resolve(q,n);
    orbit_seconds+=now()-start;
}

extern void cuda_seed(IMRPhenomXWaveformStruct *,LALDict *,int,int,int,int,
                      double *,double *,size_t);
void timed_seed(IMRPhenomXWaveformStruct *w,LALDict *opts,int l,int k,
                int first,int n,double *seed,double *phase,size_t bytes){
    double start=now();
    cuda_seed(w,opts,l,k,first,n,seed,phase,bytes);
    seed_seconds+=now()-start;
}

int main(void){
    double x[MAX_POINTS][12];
    uint64_t h[2];
    while(1){
        size_t n=fread(h,1,sizeof(h),stdin);
        if(!n && feof(stdin))return 0;
        CHECK(n==sizeof(h) && h[0]>=1 && h[0]<=MAX_POINTS && h[1]==0);
        CHECK(fread(x,sizeof(x[0]),h[0],stdin)==h[0]);
        orbit_seconds=seed_seconds=0;
        double start=now();
        request((int)h[0],x);
        fprintf(stderr,"stages %g %lu %.9f %.9f %.9f\n",1/x[0][11],
                (unsigned long)h[0],orbit_seconds,seed_seconds,now()-start);
    }
}
