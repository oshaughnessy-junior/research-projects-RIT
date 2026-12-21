/* Diagnostic only. Compare solve inputs across the two grid spacings,
 * including endpoints. No output arrays survive a request. */
#define _GNU_SOURCE
#define SHARE_ORBITS
#define main ordinary_main
#include "worker.c"
#undef main

typedef struct {
    XLALSimInspiralSpinTaylorTxCoeffs params;
    double y[14],dt;
} Key;

static Key previous[MAX_POINTS][64];
static int lengths[MAX_POINTS],seen[MAX_POINTS][64],pass,total,hits;

extern void __real_resolve(Request *,int);
void __wrap_resolve(Request *r,int n){
    for(int i=0;i<n;i++){
        int found=0;
        for(int j=0;j<MAX_POINTS && !found;j++)
            for(int k=0;k<used[j];k++)if(r[i].p==&cache[j][k].params){
                CHECK(k<64);
                ++total;
                if(pass){
                    for(int m=0;m<lengths[j];m++){
                        Key *key=&previous[j][m];
                        if(!seen[j][m] && !memcmp(&key->params,r[i].p,sizeof(key->params)) &&
                           !memcmp(key->y,r[i].y,sizeof(key->y)) &&
                           !memcmp(&key->dt,&r[i].dt,sizeof(double))){
                            seen[j][m]=1;
                            hits++;
                            break;
                        }
                    }
                }else{
                    Key *key=&previous[j][k];
                    memcpy(&key->params,r[i].p,sizeof(key->params));
                    memcpy(key->y,r[i].y,sizeof(key->y));
                    key->dt=r[i].dt;
                    lengths[j]=k+1;
                }
                found=1;
                break;
            }
        CHECK(found);
    }
    __real_resolve(r,n);
}

int main(void){
    double x[MAX_POINTS][12];
    CHECK(fread(x,sizeof(x[0]),MAX_POINTS,stdin)==MAX_POINTS);
    CHECK(freopen("/dev/null","wb",stdout));
    for(pass=0;pass<2;pass++){
        for(int i=0;i<MAX_POINTS;i++)x[i][11]=pass?0.0625:0.125;
        total=0;
        request(MAX_POINTS,x);
        fprintf(stderr,"grid_inputs %d %d %d\n",pass?16:8,total,hits);
    }
}
