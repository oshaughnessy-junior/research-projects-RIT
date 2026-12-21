/* The whole integrand of a ledger row, one draw at a time (RIFT/ledger/backends/fused_row.py).

   draw_setup  one thread per draw.  Makes the draw from its row's key and its own number
               (Philox counters), or takes given angles; evaluates the sky proposal's density,
               the harmonics, antenna factors, arrival times and the self term.
   draw_lnL    one block of threads per draw.  Contracts Q over the modes, applies the
               time stencil, sums the detectors, looks up the distance table and integrates over
               time.

   The formulas are those of factored_likelihood.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop
   for n_cal = 1, sampled phase and time-independent U and V, with the backend's distance table and
   sky proposal (cupy_noloop.py).  No quantity is shared between draws, so a draw's value does not
   depend on which draws or rows are in the call.

   The bodies are plain C: a host compiler builds them with one thread per draw (LEDGER_HOST),
   which is how the tests run them without a GPU. */
#ifdef LEDGER_HOST
#include <math.h>
#include <stddef.h>
#define FN static inline
#define BARRIER
typedef struct { double x, y; } cplx;
static inline void sincos_(double a, double *s, double *c) { *s = sin(a); *c = cos(a); }
#else
#define FN __device__ static inline
#define BARRIER __syncthreads()
#define sincos_ sincos
typedef double2 cplx;
#endif
typedef unsigned int u32;
typedef unsigned long long u64;
#ifndef INFINITY
#define INFINITY __longlong_as_double(0x7ff0000000000000LL)
#endif

#define PI_ 3.14159265358979323846
#define TWOPI_ 6.28318530717958647692
#define MAXDET 6
#define MAXLM 80
#define MAXPOW 18

/* Sizes and constants of the run, the same for every row. */
typedef struct {
  int ndet, nlm, npts, ntaps, tap_first, stride, interp, nseg;   /* interp: 0 nearest, 1 cubic, 2 sinc */
  int nring, nmr, ngmm, nmg, njg, nterm, lut_ns, lut_nt;
  double tval0, q_dt, gmst_like, gmst_sky, phi_shift, w_prior, w_ring, w_gmm;
  double lut_s0, lut_smax, lut_ids, lut_t0, lut_tmax, lut_idt, bref, sqrt_bmax, xmin, xmax;
} Run;

FN double pymod(double a, double b) { double r = fmod(a, b); return (r < 0.0) ? r + b : r; }

/* Philox4x32-10 (Salmon et al. 2011): two uniforms in (0, 1) from a key and a counter. */
FN void philox2(u32 k0, u32 k1, u32 c0, u32 c1, u32 c2, u32 c3, double *u) {
  for (int r = 0; r < 10; ++r) {
    u64 p0 = (u64)0xD2511F53u * c0, p1 = (u64)0xCD9E8D57u * c2;
    u32 n0 = (u32)(p1 >> 32) ^ c1 ^ k0, n2 = (u32)(p0 >> 32) ^ c3 ^ k1;
    c1 = (u32)p1; c3 = (u32)p0; c0 = n0; c2 = n2;
    k0 += 0x9E3779B9u; k1 += 0xBB67AE85u;
  }
  u[0] = ((double)((((u64)c0 << 32) | c1) >> 12) + 0.5) / 4503599627370496.0;
  u[1] = ((double)((((u64)c2 << 32) | c3) >> 12) + 0.5) / 4503599627370496.0;
}

FN double reflect_cos(double c) { double u = pymod(c + 1.0, 4.0); return (u <= 2.0) ? u - 1.0 : 3.0 - u; }

FN int pick(const double *cdf, int n, double u) {
  int i = 0;
  while (i < n - 1 && u >= cdf[i]) ++i;
  return i;
}

/* sky: the proposal's arrays end to end, see fused_row._sky_table. */
FN double sky_draw(const Run *P, const double *sky, u64 key, u32 i, const double *R, double *ang) {
  double u[8];
  for (int b = 0; b < 4; ++b)
    philox2((u32)key, (u32)(key >> 32), i, (u32)b, 0x4C454447u, 0x54494C45u, u + 2 * b);
  const int nr = P->nring, ng = P->ngmm;
  const double *r_cdf = sky, *r_w = r_cdf + nr, *r_mu = r_w + nr, *r_isd = r_mu + nr, *r_sd = r_isd + nr;
  const double *g_cdf = r_sd + nr, *g_w = g_cdf + ng, *g_mu = g_w + ng, *g_ch = g_mu + 2 * ng, *g_inv = g_ch + 3 * ng;
  const double *m_r = g_inv + 3 * ng, *s_r = m_r + P->nmr, *m_g = s_r + P->nmr, *s_g = m_g + P->nmg, *j_g = s_g + P->nmg;
  double ct, ph;                                    /* ph in the proposal's shifted frame */
  double rad = sqrt(-2.0 * log(u[3])), sn, cs;
  sincos_(TWOPI_ * u[4], &sn, &cs);
  if (u[0] < P->w_prior) {
    ct = 2.0 * u[1] - 1.0; ph = TWOPI_ * u[2];
  } else if (u[0] < P->w_prior + P->w_ring) {
    int k = pick(r_cdf, nr, u[1]);
    ct = reflect_cos(r_mu[k] + r_sd[k] * rad * cs); ph = TWOPI_ * u[2];
  } else {
    int k = pick(g_cdf, ng, u[1]);
    double z0 = rad * cs, z1 = rad * sn;
    ct = reflect_cos(g_mu[2 * k] + g_ch[3 * k] * z0);
    ph = pymod(g_mu[2 * k + 1] + g_ch[3 * k + 1] * z0 + g_ch[3 * k + 2] * z1, TWOPI_);
  }
  ct = fmin(1.0, fmax(-1.0, ct));
  /* density of the mixture at (ct, ph), all components and images.  Plain sums: the draw came
     from one of the components, so the total cannot underflow. */
  double qr = 0.0, qg = 0.0;
  for (int k = 0; k < nr; ++k) {
    double s = 0.0;
    for (int m = 0; m < P->nmr; ++m) {
      double z = (s_r[m] * ct + 2.0 * m_r[m] - r_mu[k]) * r_isd[k];
      s += exp(-0.5 * z * z);
    }
    qr += r_w[k] * s;                               /* r_w: weight / (sd sqrt(2 pi) 2 pi) */
  }
  for (int k = 0; k < ng; ++k) {
    double s = 0.0;
    for (int m = 0; m < P->nmg; ++m) {
      double dc = s_g[m] * ct + 2.0 * m_g[m] - g_mu[2 * k];
      for (int j = 0; j < P->njg; ++j) {
        double dp = ph + TWOPI_ * j_g[j] - g_mu[2 * k + 1];
        s += exp(-0.5 * (g_inv[3 * k] * dc * dc + 2.0 * g_inv[3 * k + 1] * dc * dp + g_inv[3 * k + 2] * dp * dp));
      }
    }
    qg += g_w[k] * s;                               /* g_w: weight exp(lnorm) */
  }
  double p = 1.0 / (4.0 * PI_);
  double q = P->w_prior * p + P->w_ring * qr + P->w_gmm * qg;
  double th = acos(ct), pn = pymod(ph + P->phi_shift, TWOPI_), st = sin(th), v[3], e[3];
  v[0] = st * cos(pn); v[1] = st * sin(pn); v[2] = cos(th);
  for (int j = 0; j < 3; ++j) e[j] = v[0] * R[j] + v[1] * R[3 + j] + v[2] * R[6 + j];
  ang[0] = pymod(P->gmst_sky - atan2(-e[1], e[0]), TWOPI_);
  ang[1] = atan2(e[2], hypot(e[0], e[1]));
  ang[2] = TWOPI_ * u[5];
  ang[3] = acos(2.0 * u[6] - 1.0);
  ang[4] = PI_ * u[7];
  return log(p) - log(q);
}

/* One draw's inputs of the time integral.  A[ndet][nlm] = conj(F Y). */
FN void setup_one(const Run *P, int given, const double *sky, const double *R, u64 key, u32 i,
                  const double *det, const double *dt_row, const int *ylm_n, const int *ylm_m, const double *ylm_t,
                  const cplx *U, const cplx *V, double *ang, double *lw, double *rho, int *ifirst, double *frac, cplx *A) {
  *lw = given ? 0.0 : sky_draw(P, sky, key, i, R, ang);
  double cd, sd, cg, sg, cp, sp;
  sincos_(ang[1], &sd, &cd);
  sincos_(P->gmst_like - ang[0], &sg, &cg);
  sincos_(ang[4], &sp, &cp);
  double X[3] = {-cp * sg - sp * cg * sd, -cp * cg + sp * sg * sd, sp * cd};
  double Yv[3] = {sp * sg - cp * cg * sd, sp * cg + cp * sg * sd, cp * cd};
  double eh[3] = {cd * cg, -cd * sg, sd};
  /* spin -2 harmonics at (incl, -phiref), as sums of cos^p sin^q of the half angle */
  double cpw[MAXPOW], spw[MAXPOW], chalf, shalf, cph, sph;
  sincos_(0.5 * ang[3], &shalf, &chalf);
  sincos_(-ang[2], &sph, &cph);
  cpw[0] = 1.0; spw[0] = 1.0;
  for (int k = 1; k < MAXPOW; ++k) { cpw[k] = cpw[k - 1] * chalf; spw[k] = spw[k - 1] * shalf; }
  cplx em[10], Y[MAXLM];
  em[0].x = 1.0; em[0].y = 0.0;
  for (int k = 1; k < 10; ++k) {
    em[k].x = em[k - 1].x * cph - em[k - 1].y * sph;
    em[k].y = em[k - 1].x * sph + em[k - 1].y * cph;
  }
  for (int j = 0; j < P->nlm; ++j) {
    double d = 0.0;
    const double *t = ylm_t + 3 * P->nterm * j;
    for (int k = 0; k < ylm_n[j]; ++k, t += 3) d += t[0] * cpw[(int)t[1]] * spw[(int)t[2]];
    int m = ylm_m[j], am = (m < 0) ? -m : m;
    Y[j].x = d * em[am].x;
    Y[j].y = (m < 0) ? -d * em[am].y : d * em[am].y;
  }
  *rho = 0.0;
  const int n = P->nlm;
  for (int d = 0; d < P->ndet; ++d) {
    const double *D = det + 12 * d + 3;             /* location[3], response[9] */
    double fp = 0.0, fc = 0.0;
    for (int a = 0; a < 3; ++a) {
      double dx = X[0] * D[3 * a] + X[1] * D[3 * a + 1] + X[2] * D[3 * a + 2];
      double dy = Yv[0] * D[3 * a] + Yv[1] * D[3 * a + 1] + Yv[2] * D[3 * a + 2];
      fp += X[a] * dx - Yv[a] * dy;
      fc += X[a] * dy + Yv[a] * dx;
    }
    for (int j = 0; j < n; ++j) {
      A[d * n + j].x = fp * Y[j].x - fc * Y[j].y;
      A[d * n + j].y = -(fp * Y[j].y + fc * Y[j].x);
    }
    /* 0.5 |F|^2 conj(Y) U Y + 0.5 Re(F^2 Y V Y) */
    double uu = 0.0, vr = 0.0, vi = 0.0;
    for (int a = 0; a < n; ++a) {
      double ux = 0.0, uy = 0.0, vx = 0.0, vy = 0.0;
      const cplx *Ur = U + (size_t)(d * n + a) * n, *Vr = V + (size_t)(d * n + a) * n;
      for (int b = 0; b < n; ++b) {
        ux += Ur[b].x * Y[b].x - Ur[b].y * Y[b].y; uy += Ur[b].x * Y[b].y + Ur[b].y * Y[b].x;
        vx += Vr[b].x * Y[b].x - Vr[b].y * Y[b].y; vy += Vr[b].x * Y[b].y + Vr[b].y * Y[b].x;
      }
      uu += Y[a].x * ux + Y[a].y * uy;
      vr += Y[a].x * vx - Y[a].y * vy; vi += Y[a].x * vy + Y[a].y * vx;
    }
    *rho += 0.5 * ((fp * fp + fc * fc) * uu + (fp * fp - fc * fc) * vr - 2.0 * fp * fc * vi);
    const double *loc = det + 12 * d;
    double delay = (loc[0] * eh[0] + loc[1] * eh[1] + loc[2] * eh[2]) / -299792458.0;
    double pos = ((dt_row[d] + delay) + P->tval0) / P->q_dt;
    if (P->interp == 0) { ifirst[d] = (int)(rint(pos) + 0.5); frac[d] = 0.0; }
    else { double f = floor(pos); ifirst[d] = (int)f; frac[d] = pos - f; }
  }
}

FN void tap_weights(const Run *P, double u, double *w) {
  if (P->interp == 0) { w[0] = 1.0; return; }
  if (P->interp == 1) {
    w[0] = -u * (u - 1.0) * (u - 2.0) / 6.0;
    w[1] = (u + 1.0) * (u - 1.0) * (u - 2.0) / 2.0;
    w[2] = -(u + 1.0) * u * (u - 2.0) / 2.0;
    w[3] = (u + 1.0) * u * (u - 1.0) / 6.0;
    return;
  }
  const int a = P->ntaps / 2;                       /* _sinc_lanczos_weight_matrix */
  double tot = 0.0;
  for (int k = 0; k < P->ntaps; ++k) {
    double x = u - (double)(k - a + 1), v = 0.0;
    if (fabs(x) < a) {
      double y = PI_ * ((x == 0.0) ? 1e-20 : x), z = y / (double)a;
      v = (sin(y) / y) * (sin(z) / z);
    }
    w[k] = v; tot += v;
  }
  if (tot == 0.0) tot = 1.0;
  for (int k = 0; k < P->ntaps; ++k) w[k] /= tot;
}

/* ln of the time integral of one draw.  Thread tid of nt; sh is the threads' shared scratch:
   A (2 ndet nlm), w (ntaps), c (nseg stride + ntaps), k (nseg), red (nt).  The window is done in
   pieces of nseg samples, which bounds sh whatever the window's length.  With kout, the summed
   data term kappa(t) at the reference distance goes there instead and nothing is integrated. */
FN double lnL_one(const Run *P, int tid, int nt, double *sh, const cplx *Q, const double *wt, const double *lut, int nq,
                  const cplx *A, double rho, const int *ifirst, const double *frac, double *kout) {
  const int n = P->nlm, st = P->stride;
  cplx *As = (cplx *)sh;
  double *w = sh + 2 * P->ndet * n, *c = w + P->ntaps * P->ndet, *kap = c + P->nseg * st + P->ntaps, *red = kap + P->nseg;
  for (int j = tid; j < P->ndet * n; j += nt) As[j] = A[j];
  if (tid == 0) for (int d = 0; d < P->ndet; ++d) tap_weights(P, frac[d], w + d * P->ntaps);
  /* the distance table's row for this rho; its two neighbours in t are fixed for the draw */
  const double b = rho, t = asinh(fmax(b, 0.0) / P->bref), jm = (t - P->lut_t0) * P->lut_idt;
  const double jlo = floor(jm), jhi = ceil(jm);
  const int row_ok = b > 0.0 && t >= P->lut_t0 && t < P->lut_tmax && jlo >= 0.0 && jhi < (double)P->lut_nt;
  const int jl = row_ok ? (int)jlo : 0, jh = row_ok ? (int)jhi : 0;
  const double q = jm - (double)jl, ib = row_ok ? 1.0 / b : 0.0;
  const double *Tl = lut + (size_t)jl * P->lut_ns, *Th = lut + (size_t)jh * P->lut_ns;
  double M = -INFINITY, S = 0.0;
  for (int s0 = 0; (row_ok || kout) && s0 < P->npts; s0 += P->nseg) {
    const int ns = (P->npts - s0 < P->nseg) ? P->npts - s0 : P->nseg, nc = (ns - 1) * st + P->ntaps;
    for (int d = 0; d < P->ndet; ++d) {
      const cplx *Qd = Q + (size_t)d * nq * n, *Ad = As + d * n;
      const double *wd = w + d * P->ntaps;
      const int base = ifirst[d] + P->tap_first + s0 * st;
      BARRIER;
      for (int i = tid; i < nc; i += nt) {
        const int iq = base + i;
        double r = 0.0;
        if (iq >= 0 && iq < nq) {                   /* zero outside the buffer */
          const cplx *qq = Qd + (size_t)iq * n;
          for (int j = 0; j < n; ++j) r += Ad[j].x * qq[j].x - Ad[j].y * qq[j].y;
        }
        c[i] = r;
      }
      BARRIER;
      for (int i = tid; i < ns; i += nt) {
        double r = 0.0;
        for (int k = 0; k < P->ntaps; ++k) r += wd[k] * c[i * st + k];
        kap[i] = (d == 0) ? r : kap[i] + r;
      }
    }
    if (kout) {
      for (int i = tid; i < ns; i += nt) kout[s0 + i] = kap[i];
      continue;
    }
    double m = -INFINITY;
    for (int i = tid; i < ns; i += nt) {
      const double x0 = kap[i] * ib;
      const double xc = fmin(P->xmax, fmax(P->xmin, x0));
      const double s = asinh(P->sqrt_bmax * (x0 - P->xmin)) - asinh(P->sqrt_bmax * (P->xmax - x0));
      const double im = (s - P->lut_s0) * P->lut_ids, ilo = floor(im), ihi = ceil(im);
      double v = -INFINITY;
      if (s > P->lut_s0 && s < P->lut_smax && ilo >= 0.0 && ihi < (double)P->lut_ns) {
        const int il = (int)ilo, ih = (int)ihi;
        const double p = im - ilo;
        v = b * xc * (x0 - 0.5 * xc)
          + (1.0 - p) * (1.0 - q) * Tl[il] + p * (1.0 - q) * Tl[ih] + (1.0 - p) * q * Th[il] + p * q * Th[ih];
      }
      kap[i] = v;
      if (v > m) m = v;
    }
    red[tid] = m;
    BARRIER;
    for (int h = 1; h < nt; h *= 2) {
      if (tid % (2 * h) == 0 && tid + h < nt && red[tid + h] > red[tid]) red[tid] = red[tid + h];
      BARRIER;
    }
    m = red[0];
    BARRIER;
    double z = 0.0;
    if (m > -INFINITY) for (int i = tid; i < ns; i += nt) z += wt[s0 + i] * exp(kap[i] - m);
    red[tid] = z;
    BARRIER;
    for (int h = 1; h < nt; h *= 2) {
      if (tid % (2 * h) == 0 && tid + h < nt) red[tid] += red[tid + h];
      BARRIER;
    }
    z = red[0];
    BARRIER;
    if (m > -INFINITY) {
      const double N = (m > M) ? m : M;
      S = ((M > -INFINITY) ? S * exp(M - N) : 0.0) + z * exp(m - N);
      M = N;
    }
  }
  return M + log(S);
}

/* Array layouts, with nrow rows of n draws each, e = r n + i:
   key[r], dt[r][ndet], nq samples per detector, Q[r][ndet][nq][nlm], U,V[r][ndet][nlm][nlm];
   ang[e][5], lw[e], rho[e], ifirst[e][ndet], frac[e][ndet], A[e][ndet][nlm]; out[e], or with
   want_kappa out[e][npts]. */
#ifdef LEDGER_HOST
#include <stdlib.h>
void draw_setup(const Run *P, int nrow, int n, int i0, int given, const double *sky, const double *R, const u64 *key,
                const double *det, const double *dt, const int *ylm_n, const int *ylm_m, const double *ylm_t,
                const cplx *U, const cplx *V, double *ang, double *lw, double *rho, int *ifirst, double *frac, cplx *A) {
  for (int e = 0; e < nrow * n; ++e) {
    const int r = e / n; const size_t nn = (size_t)r * P->ndet * P->nlm * P->nlm;
    setup_one(P, given, sky, R, key[r], (u32)(i0 + e % n), det, dt + r * P->ndet, ylm_n, ylm_m, ylm_t, U + nn, V + nn,
              ang + 5 * e, lw + e, rho + e, ifirst + e * P->ndet, frac + e * P->ndet, A + (size_t)e * P->ndet * P->nlm);
  }
}
void draw_lnL(const Run *P, int nrow, int n, int nq, const cplx *Q, const double *wt, const double *lut, const cplx *A,
              const double *rho, const int *ifirst, const double *frac, int want_kappa, double *out) {
  double *sh = (double *)malloc(sizeof(double) * (2 * MAXDET * MAXLM + MAXDET * 64 + (size_t)P->nseg * (P->stride + 1) + 128));
  for (int e = 0; e < nrow * n; ++e) {
    const double v = lnL_one(P, 0, 1, sh, Q + (size_t)(e / n) * P->ndet * nq * P->nlm, wt, lut, nq, A + (size_t)e * P->ndet * P->nlm,
                             rho[e], ifirst + e * P->ndet, frac + e * P->ndet, want_kappa ? out + (size_t)e * P->npts : NULL);
    if (!want_kappa) out[e] = v;
  }
  free(sh);
}
#else
extern "C" {
__global__ void draw_setup(const Run *P, int nrow, int n, int i0, int given, const double *sky, const double *R,
                           const u64 *key, const double *det, const double *dt, const int *ylm_n, const int *ylm_m,
                           const double *ylm_t, const cplx *U, const cplx *V, double *ang, double *lw, double *rho,
                           int *ifirst, double *frac, cplx *A) {
  const int e = threadIdx.x + blockDim.x * blockIdx.x;
  if (e >= nrow * n) return;
  const int r = e / n; const size_t nn = (size_t)r * P->ndet * P->nlm * P->nlm;
  setup_one(P, given, sky, R, key[r], (u32)(i0 + e % n), det, dt + r * P->ndet, ylm_n, ylm_m, ylm_t, U + nn, V + nn,
            ang + 5 * (size_t)e, lw + e, rho + e, ifirst + e * P->ndet, frac + e * P->ndet, A + (size_t)e * P->ndet * P->nlm);
}
__global__ void draw_lnL(const Run *P, int nrow, int n, int nq, const cplx *Q, const double *wt, const double *lut,
                         const cplx *A, const double *rho, const int *ifirst, const double *frac, int want_kappa,
                         double *out) {
  extern __shared__ cplx sh[];
  const int e = blockIdx.x;
  const double v = lnL_one(P, threadIdx.x, blockDim.x, (double *)sh, Q + (size_t)(e / n) * P->ndet * nq * P->nlm, wt, lut, nq,
                           A + (size_t)e * P->ndet * P->nlm, rho[e], ifirst + e * P->ndet, frac + e * P->ndet,
                           want_kappa ? out + (size_t)e * P->npts : 0);
  if (threadIdx.x == 0 && !want_kappa) out[e] = v;
}
}
#endif
