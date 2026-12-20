/* Optional diagnostic build. No changes to numerical operations. */
#define _GNU_SOURCE
#include <time.h>
#define cuda_seed timed_seed
#define resolve timed_resolve
#include <ucontext.h>
#ifdef SHARE_ORBITS
static int switch_task(ucontext_t *from,ucontext_t *to);
#define swapcontext switch_task
#endif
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

#ifdef SHARE_ORBITS
#undef swapcontext
static double knots,pipe_time,paused[MAX_JOBS];

// Remove time suspended in the cooperative scheduler from the enclosing
// LAL call. Other stacks may be constructing their own interpolants.
static int switch_task(ucontext_t *from,ucontext_t *to){
    if(from==&scheduler)return swapcontext(from,to);
    int i=active-tasks;
    double start=now();
    int result=swapcontext(from,to);
    paused[i]+=now()-start;
    return result;
}
extern int __real_IMRPhenomX_PNR_GeneratePNRAngleInterpolants(
    IMRPhenomX_PNR_angle_spline *,IMRPhenomXWaveformStruct *,IMRPhenomXPrecessionStruct *,LALDict *);
int __wrap_IMRPhenomX_PNR_GeneratePNRAngleInterpolants(
    IMRPhenomX_PNR_angle_spline *s,IMRPhenomXWaveformStruct *w,IMRPhenomXPrecessionStruct *p,LALDict *opts){
    int i=active-tasks;
    double before=paused[i],start=now();
    int r=__real_IMRPhenomX_PNR_GeneratePNRAngleInterpolants(s,w,p,opts);
    knots+=now()-start-(paused[i]-before);
    return r;
}
extern size_t __real_fwrite(const void *,size_t,size_t,FILE *);
size_t __wrap_fwrite(const void *p,size_t n,size_t count,FILE *f){
    if(f!=stdout)return __real_fwrite(p,n,count,f);
    double start=now();
    size_t r=__real_fwrite(p,n,count,f);
    pipe_time+=now()-start;
    return r;
}
#endif

extern void resolve(Request *,int);
void timed_resolve(Request *q,int n){
#ifdef SHARE_ORBITS
    if(getenv("TRACE_KEYS")){
        for(int i=0;i<n;i++)for(int j=0;j<used[0];j++){
            Orbit *a=&cache[0][j];
            if(q[i].p!=&a->params)continue;
            int parent=j;
            for(int k=0;k<j;k++){
                Orbit *b=&cache[0][k];
                XLALSimInspiralSpinTaylorTxCoeffs copy;
                memcpy(&copy,&a->params,sizeof(copy));
                copy.fEnd=b->params.fEnd;
                if(!memcmp(&copy,&b->params,sizeof(copy)) &&
                   !memcmp(a->y,b->y,sizeof(a->y)) && a->dt==b->dt){parent=k;break;}
            }
            fprintf(stderr,"key %d %.10g %.10g %.10g %d\n",
                j,a->params.fStart,a->params.fEnd,a->dt,parent);
        }
    }
#endif
    double start=now();
    resolve(q,n);
    orbit_seconds+=now()-start;
}

extern void cuda_seed(IMRPhenomXWaveformStruct *,LALDict *,int,int,int,int,
                      double *,double *,size_t,IMRPhenomXPhaseCoefficients *,double *);
void timed_seed(IMRPhenomXWaveformStruct *w,LALDict *opts,int l,int k,
                int first,int n,double *seed,double *phase,size_t bytes,
                IMRPhenomXPhaseCoefficients *ph,double *shift){
    double start=now();
    cuda_seed(w,opts,l,k,first,n,seed,phase,bytes,ph,shift);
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
#ifdef SHARE_ORBITS
        knots=pipe_time=0;
#endif
        orbit_seconds=seed_seconds=0;
        double start=now();
        request((int)h[0],x);
#ifdef SHARE_ORBITS
        fprintf(stderr,"host_cost %g %.9f %.9f\n",1/x[0][11],knots,pipe_time);
#endif
        fprintf(stderr,"stages %g %lu %.9f %.9f %.9f\n",1/x[0][11],
                (unsigned long)h[0],orbit_seconds,seed_seconds,now()-start);
    }
}
