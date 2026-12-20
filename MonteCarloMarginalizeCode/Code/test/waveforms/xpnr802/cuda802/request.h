/* In-process only. Each slot belongs to a suspended LAL call. */
#define MAX_POINTS 32
#define GROUPS 9
#define MAX_JOBS (MAX_POINTS*GROUPS)
typedef struct {
    XLALSimInspiralSpinTaylorTxCoeffs *p;
    double *y;
    double dt;
    REAL8Array **output;
    int *reason;
    int count;
} Request;
