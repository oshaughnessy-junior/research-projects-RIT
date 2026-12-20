/* Linux/glibc test worker. Cooperative contexts keep LAL on one host
 * thread. No additional LAL calls are made while the GPU queue drains. */
#define _GNU_SOURCE
#define XPNR_WORKER
#include <stdint.h>
#include <ucontext.h>
#include "costs.h"
double costs[4];
#include "setup.c"
#include "request.h"

extern void resolve(Request *,int);

typedef struct {
    ucontext_t context;
    double *x;
    int l,min_m,done,calls;
    FILE *stream;
    char *bytes;
    size_t length;
} Task;

static Task tasks[MAX_JOBS], *active;
#ifdef RESIDENT_SEEDS
extern void publish_seeds(void),finish_seeds(void);
int seed_point(void){return (active-tasks)/GROUPS;}
#endif
static ucontext_t scheduler;
static Request requests[MAX_JOBS];
static int queued;
#ifdef SHARE_ORBITS
#include "share.h"
#endif

int integrate_cuda(XLALSimInspiralSpinTaylorTxCoeffs *p,double *y,double dt,
                   REAL8Array **out,int *reason) {
    CHECK(active && queued<MAX_JOBS);
#ifdef SHARE_ORBITS
    owner[queued]=(active-tasks)/GROUPS;
#endif
    Request *req=&requests[queued++];
    *req=(Request){p,y,dt,out,reason,0};
    ++active->calls;
    // This stack and the input arrays remain live until resolve completes.
    CHECK(!swapcontext(&active->context,&scheduler));
    CHECK(req->count>0);
    return req->count;
}

static void run_group(void) {
    Task *job=active;
    packet(job->x,job->l,job->min_m);
    CHECK(active==job && job->calls>0);
    CHECK(!fclose(job->stream));
    job->done=1;
}

static void init_task(Task *job,double *x,int l,int m) {
    const size_t stack_size=1024*1024;
    void *stack=job->context.uc_stack.ss_sp;
    if(!stack)stack=malloc(stack_size);
    CHECK(stack);
    job->x=x;
    job->l=l;
    job->min_m=m;
    job->done=job->calls=0;
    job->bytes=NULL;
    job->length=0;
    job->stream=open_memstream(&job->bytes,&job->length);
    CHECK(job->stream);
    CHECK(!getcontext(&job->context));
    job->context.uc_link=&scheduler;
    job->context.uc_stack=(stack_t){.ss_sp=stack,.ss_size=stack_size};
    makecontext(&job->context,run_group,0);
}

#ifdef PAIRED_GRIDS
static int representative[MAX_POINTS];
#endif

static void request(int count,double x[][12]) {
    int total=0,rounds=0,peak=0,solves=0;
    BEGIN_COST(start);
    for(int j=0;j<4;j++)costs[j]=0;
    spin_calls=seed_calls=0;
    for(int i=0;i<count;i++) {
        CHECK(x[i][11]==0.125 || x[i][11]==0.0625);
#ifdef PAIRED_GRIDS
        // Same physical inputs, possibly different df. Still require an
        // exact solve-key match before any reuse.
        representative[i]=i;
        for(int j=0;j<i;j++)if(!memcmp(x[i],x[j],11*sizeof(double))){
            representative[i]=j;
            break;
        }
#endif
#ifdef COMPACT_ANGLES
        for(int l=2;l<=4;l++)init_task(&tasks[total++],x[i],l,1);
#else
        for(int l=2;l<=4;l++)for(int m=1;m<=l;m++)
            init_task(&tasks[total++],x[i],l,m);
#endif
    }
    CHECK(total==GROUPS*count);
    for(;;) {
        queued=0;
        for(int i=0;i<total;i++) {
            if(tasks[i].done)continue;
            active=&tasks[i];
            destination=active->stream;
            CHECK(!swapcontext(&scheduler,&active->context));
            active=NULL;
        }
        if(!queued)break;
#ifdef SHARE_ORBITS
#ifdef PAIRED_GRIDS
        for(int i=0;i<queued;i++)owner[i]=representative[owner[i]];
#endif
        BEGIN_COST(round_start);
        share_round();
        ADD_COST(0,round_start);
#else
        resolve(requests,queued);
#endif
        ++rounds;
        if(queued>peak)peak=queued;
        solves+=queued;
    }
#ifdef SHARE_ORBITS
    release_cache(count);
#endif
    CHECK(solves==spin_calls && seed_calls==(GROUPS==3?5:14)*count && peak==total);
#ifdef RESIDENT_SEEDS
    finish_seeds();
#endif
#ifdef XPNR_COSTS
    fprintf(stderr,"cost %d %.9f %.9f %.9f %.9f %.9f\n",count,
            costs[0],costs[1],costs[2],costs[3],stamp()-start);
#endif
    uint64_t header[]={count,solves,seed_calls,rounds,peak};
    CHECK(fwrite(header,sizeof(header),1,stdout)==1);
    for(int i=0;i<total;i++){
        Task *job=&tasks[i];
        CHECK(job->done && job->length && job->length%sizeof(double)==0);
        uint64_t n=job->length;
        CHECK(fwrite(&n,sizeof(n),1,stdout)==1);
        CHECK(fwrite(job->bytes,1,n,stdout)==n);
        free(job->bytes);
    }
    CHECK(!fflush(stdout));
}

int main(void) {
#ifdef RESIDENT_SEEDS
    publish_seeds();
#endif
    double x[MAX_POINTS][12];
    for(;;) {
        uint64_t h[2];
        size_t n=fread(h,1,sizeof(h),stdin);
        if(!n && feof(stdin))return 0;
        CHECK(n==sizeof(h) && h[0]>=1 && h[0]<=MAX_POINTS && h[1]<=1);
        verify_seeds=(int)h[1];
#ifdef RESIDENT_SEEDS
        CHECK(!verify_seeds);
#endif
        CHECK(fread(x,sizeof(x[0]),h[0],stdin)==h[0]);
        request((int)h[0],x);
    }
}
