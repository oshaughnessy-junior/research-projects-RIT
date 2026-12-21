// Single-threaded worker diagnostics, seconds per request.
#pragma once
#ifdef XPNR_COSTS
#include <time.h>
extern double costs[4];
static inline double stamp(void){
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC,&t);
    return t.tv_sec+t.tv_nsec*1e-9;
}
#define BEGIN_COST(name) double name=stamp()
#define ADD_COST(i,name) (costs[i]+=stamp()-(name))
#else
#define BEGIN_COST(name) ((void)0)
#define ADD_COST(i,name) ((void)0)
#endif
