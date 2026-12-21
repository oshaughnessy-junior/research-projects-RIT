/* Isolated development probe for LALSimulation 7.0.1 only.
 * Follow XLALSimIMRPhenomXPHMOneMode up to the twist. Emit numerical
 * knots and symmetric seeds, never inertial modes. Private ABI. */
#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <lal/LALSimIMR.h>
#include <lal/LALSimulationConfig.h>
#if LALSIMULATION_VERSION_MAJOR != 7 || LALSIMULATION_VERSION_MINOR != 0 || LALSIMULATION_VERSION_MICRO != 1
#error "Only LALSimulation 7.0.1 is supported"
#endif
#include "LALSimIMRPhenomXPHM.h"
#include "LALSimIMRPhenomX_PNR.h"
#include "LALSimIMRPhenomX_AntisymmetricWaveform.h"

extern LALDict *IMRPhenomXPHM_setup_mode_array(LALDict *);
#define CHECK(x) do { if (!(x)) {fprintf(stderr, "setup failed line %d\n", __LINE__); exit(1);} } while(0)
#define OK(x) CHECK((x) == XLAL_SUCCESS)
#define PARAM(key, val) OK(XLALSimInspiralWaveformParamsInsertPhenom##key(opts, val))

#ifdef XPNR_CUDA
extern int spin_calls;
static int seed_calls;
static int verify_seeds;
extern void cuda_seed(IMRPhenomXWaveformStruct *,LALDict *,int,int,int,int,
                      double *,double *,size_t,IMRPhenomXPhaseCoefficients *,double *);
#endif

#ifdef XPNR_WORKER
static FILE *destination;
#else
#define destination stdout
#endif

static void emit(const double *x, size_t n) {
    CHECK(fwrite(x, sizeof(double), n, destination) == n);
}

/* 8.0.2 antisymmetric connection constants and the intrinsic alpha.
 * The latter is evaluated directly, not through the twist interpolant. */
static void asym(IMRPhenomXWaveformStruct *w, IMRPhenomXPrecessionStruct *p,
                 LALDict *opts, size_t first, size_t n, const double *seed_phase,
                 IMRPhenomXPhaseCoefficients ph, double b) {
    double a0, a1, b0;
#ifndef XPNR_CUDA
    OK(IMRPhenomXGetPhaseCoefficients(w, &ph));
    IMRPhenomX_Phase_22_ConnectionCoefficients(w, &ph);
    b = IMRPhenomX_TimeShift_22(&ph, w);
#endif
    OK(IMRPhenomX_PNR_GenerateAntisymmetricPhaseCoefficients(
        &a0, &a1, &b0, .85*w->fRING, 0, b, 1/w->eta, w, p, &ph));
    double meta[] = {a0, a1, b0, p->phiJ_Sf, w->eta, 1-2*w->m2,
                     p->theta_antisymmetric, p->chi_singleSpin_antisymmetric};
    emit(meta, 8);
    REAL8Sequence *f = XLALCreateREAL8Sequence(n), *alpha = XLALCreateREAL8Sequence(n);
    CHECK(f && alpha);
    if (seed_phase) {
#ifndef RESIDENT_SEEDS
        emit(seed_phase,n);
#endif
        for(size_t i=0;i<n;i++) f->data[i]=(i+first)*w->deltaF;
    } else {
    IMRPhenomX_UsefulPowers u;
    OK(IMRPhenomX_Initialize_Powers(&u, w->MfRef));
    double ref = 2*w->phi0 + LAL_PI_4 - b*w->MfRef -
                 IMRPhenomX_Phase_22(w->MfRef, &u, &ph, w)/w->eta;
    for (size_t i=0; i<n; ++i) {
        f->data[i] = (i+first)*w->deltaF;
        double mf = f->data[i]*w->M_sec;
        OK(IMRPhenomX_Initialize_Powers(&u, mf));
        double phase = IMRPhenomX_Phase_22(mf, &u, &ph, w)/w->eta + b*mf + ref;
        emit(&phase, 1);
    }
    }
    OK(IMRPhenomX_PNR_GeneratePNRAlphaForAntisymmetry(alpha, f, w, p, opts));
    emit(alpha->data, n);
    XLALDestroyREAL8Sequence(f);
    XLALDestroyREAL8Sequence(alpha);
}

static void packet(double *x, int l, int min_m) {
    LALDict *opts = XLALCreateDict();
    CHECK(opts);
    PARAM(XPrecVersion,330);
    PARAM(XHMReleaseVersion,122019);
    PARAM(XHMThresholdMband,0);
    PARAM(XPHMThresholdMband,0);
    PARAM(XPHMMBandVersion,2);
    PARAM(XPNRUseTunedAngles,1);
    PARAM(XPNRUseTunedCoprec,1);
    PARAM(XPNRUseTunedCoprec33,0);
    PARAM(XPNRForceXHMAlignment,0);
    PARAM(XAntisymmetricWaveform,1);
    PARAM(XPFinalSpinMod,7);
    IMRPhenomXWaveformStruct wf = {0}, *w = &wf;
    IMRPhenomXPrecessionStruct prec = {0}, *p = &prec;
    double df=x[11];
    OK(IMRPhenomX_Initialize_Powers(&powers_of_lalpi, LAL_PI));
    OK(IMRPhenomXSetWaveformVariables(w,x[0],x[1],x[4],x[7],df,20,x[9],20,2048,x[8],x[10],opts,0));
    p->M_MIN = min_m;
    p->M_MAX = p->L_MAX_PNR = l;
#ifdef XPNR_CUDA
    int before=spin_calls;
#endif
    OK(IMRPhenomXGetAndSetPrecessionVariables(w,p,x[0],x[1],x[2],x[3],x[4],x[5],x[6],x[7],opts,0));
#ifdef XPNR_CUDA
    CHECK(spin_calls>before && p->IMRPhenomXPrecVersion==330);
#endif
    CHECK(p->precessing_tag == 3 && p->IMRPhenomXPNRUseTunedAngles && p->IMRPhenomXAntisymmetricWaveform);
    OK(IMRPhenomX_Initialize_Euler_Angles(w,p,opts));
    CHECK(IMRPhenomXPHM_setup_mode_array(opts) == opts);
    OK(IMRPhenomX_Initialize_Powers(&powers_of_lalpiHM, LAL_PI));
    IMRPhenomX_PNR_angle_spline s = {0};
    OK(IMRPhenomX_PNR_GeneratePNRAngleInterpolants(&s,w,p,opts));
    p->alpha_offset = gsl_spline_eval(s.alpha_spline,20,s.alpha_acc);
    p->epsilon_offset = -gsl_spline_eval(s.gamma_spline,20,s.gamma_acc)-p->epsilon0;
    OK(IMRPhenomX_PNR_RemapThetaJSF(gsl_spline_eval(s.beta_spline,20,s.beta_acc),w,p,opts));
    size_t first=20/df, n=(size_t)(w->f_max_prime/df)+1-first, nk=s.alpha_spline->size;
    CHECK(nk == s.beta_spline->size && nk == s.gamma_spline->size);
    double head[]={n,nk,w->M_sec,w->fRING,p->alpha_offset,p->epsilon_offset,p->PNRInspiralScaling};
    emit(head,7);
    emit(s.alpha_spline->x,nk);
    emit(s.alpha_spline->y,nk);
    emit(s.beta_spline->y,nk);
    emit(s.gamma_spline->y,nk);
    double bounds[]={20,w->f_max_prime};
    REAL8Sequence range={2,bounds};
    for (int k=(l==4?4:l-1); k<=l; ++k) {
        COMPLEX16FrequencySeries *h=NULL;
        double map[]={0,0,0};
        const int quad=l==2 && k==2;
        IMRPhenomXPhaseCoefficients ph={0};
        double shift=0;
        double *phase=NULL, *seed=NULL;
#ifdef XPNR_CUDA
        phase=malloc(n*sizeof(*phase));
        seed=malloc(2*n*sizeof(*seed));
        CHECK(seed && phase);
        IMRPhenomXWaveformStruct ref=*w;
        cuda_seed(w,opts,l,k,first,n,seed,phase,sizeof(*w),&ph,&shift);
        ++seed_calls;
        if (verify_seeds) {
            if (quad) OK(IMRPhenomXASGenerateFD(&h,&range,&ref,opts));
            else OK(IMRPhenomXHMGenerateFDOneMode(&h,&range,&ref,l,k,opts));
            CHECK(h && h->data->length>=first+n);
            double err=0, norm=0;
            for(size_t j=0;j<n;j++) {
                double complex z=h->data->data[first+j];
                double e=cabs(z-(seed[2*j]+I*seed[2*j+1]));
                err+=e*e;
                norm+=creal(z*conj(z));
            }
            fprintf(stderr,"seed %d %d %d %.12g\n",l,k,min_m,sqrt(err/norm));
            CHECK(norm>0 && err<1e-16*norm);
        }
#else
        if (quad) OK(IMRPhenomXASGenerateFD(&h,&range,w,opts));
        else OK(IMRPhenomXHMGenerateFDOneMode(&h,&range,w,l,k,opts));
        CHECK(h && h->data->length>=first+n);
        seed=(double *)(h->data->data+first);
#endif
        if (quad) asym(w,p,opts,first,n,phase,ph,shift);
        else {
            map[2]=IMRPhenomXHM_GenerateRingdownFrequency(l,k,w);
            OK(IMRPhenomX_PNR_LinearFrequencyMapTransitionFrequencies(
                map,map+1,k,head[3],map[2],p));
        }
        emit(map,3);
#ifndef RESIDENT_SEEDS
        emit(seed,2*n);
#endif
#ifdef XPNR_CUDA
        free(seed);
        free(phase);
#endif
        if(h) XLALDestroyCOMPLEX16FrequencySeries(h);
    }
    gsl_spline_free(s.alpha_spline);
    gsl_spline_free(s.beta_spline);
    gsl_spline_free(s.gamma_spline);
    gsl_interp_accel_free(s.alpha_acc);
    gsl_interp_accel_free(s.beta_acc);
    gsl_interp_accel_free(s.gamma_acc);
    XLALFree(p->alpha_params);
    XLALFree(p->beta_params);
    gsl_spline_free(p->alpha_spline);
    gsl_spline_free(p->cosbeta_spline);
    gsl_spline_free(p->gamma_spline);
    gsl_interp_accel_free(p->alpha_acc);
    gsl_interp_accel_free(p->cosbeta_acc);
    gsl_interp_accel_free(p->gamma_acc);
    XLALDestroyDict(opts);
}

#ifndef XPNR_WORKER
int main(void) {
#ifdef XPNR_CUDA
    verify_seeds=getenv("RIFT_CHECK_XPNR_SEEDS")!=NULL;
#endif
    double x[12];
    CHECK(fread(x,sizeof(double),12,stdin)==12);
    CHECK(x[11]==0.125 || x[11]==0.0625);
    for (int l=2;l<=4;++l)
        for (int m=1;m<=l;++m) packet(x,l,m);
#ifdef XPNR_CUDA
    CHECK(seed_calls==14 && spin_calls>=9);
    fprintf(stderr,"cuda_calls %d %d\n",spin_calls,seed_calls);
#endif
    return fflush(stdout)!=0;
}
#endif
