/* Optional exact sharing within a binary. The pinned 8.0.2 parameter
 * struct is pointer-free. Byte comparison may miss padding differences,
 * but never identifies two different numerical problems as equal. */
#include <string.h>
#include <lal/AVFactories.h>
typedef struct {
    XLALSimInspiralSpinTaylorTxCoeffs params;
    double y[14],dt;
    REAL8Array *rows;
    int reason;
} Orbit;

static Orbit cache[MAX_POINTS][64];
static int used[MAX_POINTS],owner[MAX_JOBS],physical,peak_physical;
static Request ready[MAX_JOBS];

static int same(const Orbit *a,const Request *r){
    return !memcmp(&a->dt,&r->dt,sizeof(double)) &&
           !memcmp(a->y,r->y,sizeof(a->y)) &&
           !memcmp(&a->params,r->p,sizeof(a->params));
}

static void share_round(void){
    Orbit *source[MAX_JOBS];
    int n=0;
    for(int i=0;i<queued;i++){
        Request *r=requests+i;
        int point=owner[i],k=0;
        Orbit *base=cache[point];
        while(k<used[point] && !same(base+k,r))++k;
        CHECK(k<64);
        Orbit *a=source[i]=base+k;
        if(k==used[point]){
            ++used[point];
            memcpy(&a->params,r->p,sizeof(a->params));
            memcpy(a->y,r->y,sizeof(a->y));
            a->dt=r->dt;
            a->rows=NULL;
            ready[n++]=(Request){&a->params,a->y,a->dt,&a->rows,&a->reason,0};
        }
    }
    if(n)resolve(ready,n);
    physical+=n;
    if(n>peak_physical)peak_physical=n;
    for(int i=0;i<queued;i++){
        Orbit *a=source[i];
        CHECK(a->rows && a->rows->dimLength->length==2 && a->rows->dimLength->data[0]==15);
        int len=a->rows->dimLength->data[1];
        REAL8Array *copy=XLALCreateREAL8ArrayL(2,15,len);
        CHECK(copy && len>0);
        memcpy(copy->data,a->rows->data,15*(size_t)len*sizeof(double));
        *requests[i].output=copy;
        *requests[i].reason=a->reason;
        requests[i].count=len;
    }
}

static void release_cache(int count){
    fprintf(stderr,"reuse %d %d %d",count,physical,peak_physical);
    for(int i=0;i<count;i++){
        fprintf(stderr," %d",used[i]);
        for(int k=0;k<used[i];k++)XLALDestroyREAL8Array(cache[i][k].rows);
        used[i]=0;
    }
    fprintf(stderr,"\n");
    physical=peak_physical=0;
}
