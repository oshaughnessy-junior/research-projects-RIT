/* The whole integrand of a ledger row, one draw at a time (RIFT/ledger/backends/fused_row.py).

   draw_setup  one thread per draw.  Makes the draw from its row's key and its own number
               (Philox counters), or takes given angles; evaluates the sky proposal's density,
               the harmonics, antenna factors, arrival times and the self term.
   draw_angles (opt-in) one block of threads per draw.  Replaces a draw's orientation, given its sky,
               by one near the likelihood's peak, and corrects its weight; draw_setup then runs again.
   draw_mix    one block of threads per detector and GROUP draws of a row.  Contracts Q over the
               modes, c(t) = Re sum_lm A_lm Q_lm(t), at the samples each draw's window needs.  The
               draws of a group share the reads of Q, which are most of the memory traffic.
   draw_lnL    one block of threads per draw.  Applies the time stencil to c, sums the detectors,
               looks up the distance table and integrates over time.

   The formulas are those of factored_likelihood.DiscreteFactoredLogLikelihoodViaArrayVectorNoLoop
   for n_cal = 1, sampled phase and time-independent U and V, with the backend's distance table and
   sky proposal (cupy_noloop.py).  A draw's arithmetic uses no other draw, so its value does not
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
#define GROUP 16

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

/* c(t) of the nd draws whose A and ifirst start here, for detector d: c[draw][ndet][ncf] with
   ncf = (npts - 1) stride + ntaps, from sample ifirst + tap_first on; zero outside the buffer.
   Q is the detector's.  sh holds A (2 GROUP nlm). */
FN void mix_group(const Run *P, int tid, int nt, double *sh, const cplx *Q, int nq, int nd, int d, const cplx *A,
                  const int *ifirst, double *c) {
  const int n = P->nlm, ncf = (P->npts - 1) * P->stride + P->ntaps;
  for (int j = tid; j < GROUP * n; j += nt) {       /* sh[j][draw]: the order of the loop below */
    const int g = j % GROUP, lm = j / GROUP;
    sh[2 * j] = (g < nd) ? A[(size_t)(g * P->ndet + d) * n + lm].x : 0.0;
    sh[2 * j + 1] = (g < nd) ? A[(size_t)(g * P->ndet + d) * n + lm].y : 0.0;
  }
  int first[GROUP], lo = ifirst[d], hi = ifirst[d];
  for (int g = 0; g < nd; ++g) {
    first[g] = ifirst[g * P->ndet + d];
    if (first[g] < lo) lo = first[g];
    if (first[g] > hi) hi = first[g];
  }
  BARRIER;
  for (int iq = lo + P->tap_first + tid; iq < hi + P->tap_first + ncf; iq += nt) {
    double v[GROUP];
    for (int g = 0; g < GROUP; ++g) v[g] = 0.0;
    if (iq >= 0 && iq < nq) {
      const cplx *q = Q + (size_t)iq * n;
      for (int lm = 0; lm < n; ++lm) {
        const double x = q[lm].x, y = q[lm].y, *a = sh + 2 * GROUP * lm;
        for (int g = 0; g < GROUP; ++g) v[g] += a[2 * g] * x - a[2 * g + 1] * y;
      }
    }
    for (int g = 0; g < nd; ++g) {
      const int i = iq - first[g] - P->tap_first;
      if (i >= 0 && i < ncf) c[(size_t)(g * P->ndet + d) * ncf + i] = v[g];
    }
  }
}

/* Shared by the fixed grid and the reflected, refined grid. */
FN double distance_value(const Run *P, double kappa, double b, double ib, double q,
                         const double *Tl, const double *Th) {
  const double x0 = kappa * ib;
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
  return v;
}

/* One draw per block. The caller supplies one time-independent self term per draw. */
#ifdef LEDGER_HOST
void distance_grid(const Run *P, const double *lut, const double *kappa, const double *self,
                   int rows, int cols, double *out) {
  const int tid = 0, nt = 1;
  for (int row = 0; row < rows; ++row) {
#else
extern "C" __global__ void distance_grid(const Run *P, const double *lut, const double *kappa,
                                         const double *self, int rows, int cols, double *out) {
  const int tid = threadIdx.x, nt = blockDim.x;
  for (int row = blockIdx.x; row < rows; row += gridDim.x) {
#endif
    const double rho = self[row];
    /* the distance table's row for this rho; its two neighbours in t are fixed for the draw */
    const double b = rho, t = asinh(fmax(b, 0.0) / P->bref), jm = (t - P->lut_t0) * P->lut_idt;
    const double jlo = floor(jm), jhi = ceil(jm);
    const int row_ok = b > 0.0 && t >= P->lut_t0 && t < P->lut_tmax && jlo >= 0.0 && jhi < (double)P->lut_nt;
    const int jl = row_ok ? (int)jlo : 0, jh = row_ok ? (int)jhi : 0;
    const double q = jm - (double)jl, ib = row_ok ? 1.0 / b : 0.0;
    const double *Tl = lut + (size_t)jl * P->lut_ns, *Th = lut + (size_t)jh * P->lut_ns;
    for (int i = tid; i < cols; i += nt) {
      const size_t j = (size_t)row * cols + i;
      out[j] = row_ok ? distance_value(P, kappa[j], b, ib, q, Tl, Th) : -INFINITY;
    }
  }
}

/* ln of the time integral of one draw, from its c[ndet][ncf].  Thread tid of nt; sh is the threads'
   shared scratch: w (ndet ntaps), kap (nseg), red (nt).  The window is done in pieces of nseg
   samples, which bounds sh whatever the window's length.  With kout, the summed data term kappa(t)
   at the reference distance goes there instead and nothing is integrated. */
FN double lnL_one(const Run *P, int tid, int nt, double *sh, const double *wt, const double *lut, const double *c,
                  double rho, const double *frac, double *kout) {
  const int st = P->stride, ncf = (P->npts - 1) * st + P->ntaps;
  double *w = sh, *kap = w + P->ntaps * P->ndet, *red = kap + P->nseg;
  if (tid == 0) for (int d = 0; d < P->ndet; ++d) tap_weights(P, frac[d], w + d * P->ntaps);
  BARRIER;
  /* the distance table's row for this rho; its two neighbours in t are fixed for the draw */
  const double b = rho, t = asinh(fmax(b, 0.0) / P->bref), jm = (t - P->lut_t0) * P->lut_idt;
  const double jlo = floor(jm), jhi = ceil(jm);
  const int row_ok = b > 0.0 && t >= P->lut_t0 && t < P->lut_tmax && jlo >= 0.0 && jhi < (double)P->lut_nt;
  const int jl = row_ok ? (int)jlo : 0, jh = row_ok ? (int)jhi : 0;
  const double q = jm - (double)jl, ib = row_ok ? 1.0 / b : 0.0;
  const double *Tl = lut + (size_t)jl * P->lut_ns, *Th = lut + (size_t)jh * P->lut_ns;
  double M = -INFINITY, S = 0.0;
  for (int s0 = 0; (row_ok || kout) && s0 < P->npts; s0 += P->nseg) {
    const int ns = (P->npts - s0 < P->nseg) ? P->npts - s0 : P->nseg;
    for (int i = tid; i < ns; i += nt) {
      double r = 0.0;
      for (int d = 0; d < P->ndet; ++d) {
        const double *wd = w + d * P->ntaps, *cd = c + (size_t)d * ncf + (size_t)(s0 + i) * st;
        for (int k = 0; k < P->ntaps; ++k) r += wd[k] * cd[k];
      }
      kap[i] = r;
    }
    if (kout) {
      for (int i = tid; i < ns; i += nt) kout[s0 + i] = kap[i];
      continue;
    }
    double m = -INFINITY;
    for (int i = tid; i < ns; i += nt) {
      const double v = distance_value(P, kap[i], b, ib, q, Tl, Th);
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

/* Inclination, orbital phase and polarization of one draw, given its sky (angle_proposal = "ridge").

   With b = 2 psi the data term at the reference distance is kappa = Re e^{ib} S(phi, t), with
   S = sum_m e^{i m phi} C_m(t), and the self term is rho = A(phi) + Re e^{-2ib} B(phi).  Let y be the point of the
   plane at angle b and radius x = (reference distance) / distance.  At fixed inclination, phi and t,
     ln L = x kappa - x^2 rho / 2 = s.y - y.M y / 2,   s = (Re S, -Im S),   M = [[A + Re B, Im B], [Im B, A - Re B]],
   a Gaussian in y.  So b, with the distance integrated out, follows the angle of a normal vector of mean
   M^-1 s and covariance M^-1, up to the distance prior.  The proposal is, with c = cos(inclination),
     q(c, phi, b) = eps p(c, phi, b) + (1 - eps) f(c) g(phi | c) h(b | c, phi):
   f is piecewise linear over NINCL_ nodes, each weighted by the Gaussians' integrals summed over nf / 2 times around
   the peak and NPHC_ phases; g is piecewise linear over nphi nodes, each weighted by those integrals summed over
   the nf times; each of the two is 0.05 uniform.  h is the mixture of the nf angle distributions at the drawn c and
   phi themselves, so the narrow direction has no grid: each is PWIDE_ of its covariance widened by WIDE_^2 and the rest
   as it is.  A flat part, in f, g and h, stands for the far end of the distance range, where the likelihood is 1.
   The nodes' weights are in single precision, the densities in double.  This only places the draw: its ln L comes from
   the other kernels, and lw gains ln p/q, with q the density the draw was made from. */
#define NBLOCK_ 4                                    /* uniforms: blocks 4 to 7 of the draw's counter */
#define WIDE_ 3.0
#define PWIDE_ 0.15
#define NINCL_ 64
#define NVIEW_ 6                                     /* inclinations of the time search, evenly in the cosine */
#define NSCAN_ 8                                     /* and phases at each */
#define NPHC_ 32                                     /* phases of an inclination node: fewer miss a narrow ridge */
#define MAXM_ 8
#define MAXH_ (4 * MAXM_ + 1)
#define PIF_ 3.14159265358979f
#define TWOPIF_ 6.28318530717959f
#define NINF_ (-3.0e38f)
typedef struct { float x, y; } cplxf;
#ifdef LEDGER_HOST
static inline void sincosf_(float a, float *s, float *c) { *s = sinf(a); *c = cosf(a); }
#else
#define sincosf_ sincosf
#endif

FN float reduce_sum(int tid, int nt, float *red, float v) {
  red[tid] = v;
  BARRIER;
  for (int h = 1; h < nt; h *= 2) {
    if (tid % (2 * h) == 0 && tid + h < nt) red[tid] += red[tid + h];
    BARRIER;
  }
  v = red[0];
  BARRIER;
  return v;
}

/* Index of the largest of the threads' values (the lowest index on a tie), and the value. */
FN int reduce_argmax(int tid, int nt, float *red, float *v, int at) {
  red[2 * tid] = *v; red[2 * tid + 1] = (float)at;
  BARRIER;
  for (int h = 1; h < nt; h *= 2) {
    if (tid % (2 * h) == 0 && tid + h < nt) {
      const float *o = red + 2 * (tid + h); float *r = red + 2 * tid;
      if (o[0] > r[0] || (o[0] == r[0] && o[1] < r[1])) { r[0] = o[0]; r[1] = o[1]; }
    }
    BARRIER;
  }
  *v = red[0]; at = (int)red[1];
  BARRIER;
  return at;
}

/* ln weights W[0 .. n) to weights over their largest.  Returns their sum, 0 when none is finite. */
FN float normalize(int tid, int nt, float *red, float *W, int n) {
  float top = NINF_, tot = 0.0f;
  for (int j = tid; j < n; j += nt) if (W[j] > top) top = W[j];
  reduce_argmax(tid, nt, red, &top, 0);
  for (int j = tid; j < n; j += nt) { W[j] = (W[j] > NINF_) ? expf(W[j] - top) : 0.0f; tot += W[j]; }
  return reduce_sum(tid, nt, red, tot);
}

/* The Gaussian in y of data term S and self term a, b.  G = mean (2), precision (3: xx, xy, yy).  Returns
   ln of its integral / 2 pi with the volumetric prior, x^-4 dx, taken at the mean, or at the end of the distance range
   nearest to it. */
FN float ridge(float xmin, float xmax, cplxf S, float a, cplxf b, float *G) {
  const float m0 = a * 1.00001f + b.x, m1 = b.y, m2 = a * 1.00001f - b.x, det = m0 * m2 - m1 * m1;
  if (!(det > 0.0f) || !(a > 0.0f)) return NINF_;
  const float ux = (m2 * S.x + m1 * S.y) / det, uy = (-m1 * S.x - m0 * S.y) / det;
  const float m = sqrtf(ux * ux + uy * uy), x = fminf(xmax, fmaxf(xmin, m)), off = 1.0f - x / fmaxf(m, 1.0e-20f);
  G[0] = ux; G[1] = uy; G[2] = m0; G[3] = m1; G[4] = m2;
  const float v = 0.5f * (ux * S.x - uy * S.y) * (1.0f - off * off) - 0.5f * logf(det) - 5.0f * logf(x);
  return (v > NINF_ && v < 3.0e38f) ? v : NINF_;
}

/* ln of (exp(v) + flat), for the far end of the distance range, where the likelihood is 1 whatever the angles are. */
FN float with_flat(float v, float lnflat) {
  return (v > lnflat) ? v + logf(1.0f + expf(lnflat - v)) : lnflat + logf(1.0f + expf(fmaxf(v, NINF_) - lnflat));
}

/* Density in the angle b of a normal vector with mean and precision G, the covariance widened by w^2.  In double:
   the precision can be nearly singular. */
FN double angle_density(const float *G, double b, double w) {
  double s, c;
  sincos_(b, &s, &c);
  const double g0 = G[0], g1 = G[1], g2 = G[2], g3 = G[3], g4 = G[4], px = g2 * g0 + g3 * g1, py = g3 * g0 + g4 * g1;
  const double a = c * c * g2 + 2.0 * c * s * g3 + s * s * g4, det = g2 * g4 - g3 * g3;
  const double z = (c * px + s * py) / (sqrt(a) * w), t = (c * g1 - s * g0) / w;
  return sqrt(det) / (TWOPI_ * a) * (exp(-0.5 * (g0 * px + g1 * py) / (w * w))
         + z * sqrt(TWOPI_) * exp(-0.5 * det * t * t / a) * 0.5 * erfc(-z / sqrt(2.0)));      /* z^2 - mu.M mu / w^2 = -det t^2 / a */
}

FN void phases(int n, float ph, cplxf *e) {          /* e^{i k ph}, k = 0 .. n */
  float s, c;
  sincosf_(ph, &s, &c);
  e[0].x = 1.0f; e[0].y = 0.0f;
  for (int k = 1; k <= n; ++k) {
    e[k].x = e[k - 1].x * c - e[k - 1].y * s;
    e[k].y = e[k - 1].x * s + e[k - 1].y * c;
  }
}

FN cplxf fourier(const cplxf *a, int n, const cplxf *e) {  /* sum_{k = -n .. n} a[k + n] e^{i k ph} */
  cplxf r = a[n];
  for (int k = 1; k <= n; ++k) {
    const cplxf p = a[n + k], q = a[n - k];
    r.x += (p.x + q.x) * e[k].x - (p.y - q.y) * e[k].y;
    r.y += (p.y + q.y) * e[k].x + (p.x - q.x) * e[k].y;
  }
  return r;
}

/* The harmonics' real parts at cos(inclination) = c. */
FN void half_angle(const Run *P, const int *ylm_n, const double *ylm_t, float c, float *dl) {
  float cpw[MAXPOW], spw[MAXPOW];
  const float ch = sqrtf(fmaxf(0.0f, 0.5f * (1.0f + c))), sh = sqrtf(fmaxf(0.0f, 0.5f * (1.0f - c)));
  cpw[0] = 1.0f; spw[0] = 1.0f;
  for (int k = 1; k < MAXPOW; ++k) { cpw[k] = cpw[k - 1] * ch; spw[k] = spw[k - 1] * sh; }
  for (int j = 0; j < P->nlm; ++j) {
    const double *t = ylm_t + 3 * P->nterm * j;
    float d = 0.0f;
    for (int k = 0; k < ylm_n[j]; ++k, t += 3) d += (float)t[0] * cpw[(int)t[1]] * spw[(int)t[2]];
    dl[j] = d;
  }
}

/* D_lm = sum_det conj(F0) Q_lm at window sample i: at the nearest sample, or with fine at the arrival time itself by
   the four-point cubic stencil.  Zero outside the buffer. */
FN void network_modes(const Run *P, const float *F, const double *pos, const cplx *Q, int nq, int i, int fine, cplxf *D) {
  for (int j = 0; j < P->nlm; ++j) D[j].x = D[j].y = 0.0f;
  for (int d = 0; d < P->ndet; ++d) {
    const double at = pos[d] + (double)i * P->stride, lo = fine ? floor(at) - 1.0 : rint(at);
    const float f = (float)(at - floor(at));
    const float w[4] = {-f * (f - 1.0f) * (f - 2.0f) / 6.0f, (f + 1.0f) * (f - 1.0f) * (f - 2.0f) / 2.0f,
                        -(f + 1.0f) * f * (f - 2.0f) / 2.0f, (f + 1.0f) * f * (f - 1.0f) / 6.0f};
    for (int k = 0; k < (fine ? 4 : 1); ++k) {
      if (!(lo + k >= 0.0 && lo + k < (double)nq)) continue;
      const cplx *q = Q + ((size_t)d * nq + (size_t)(lo + k)) * P->nlm;
      const float wx = (fine ? w[k] : 1.0f) * F[2 * d], wy = (fine ? w[k] : 1.0f) * F[2 * d + 1];
      for (int j = 0; j < P->nlm; ++j) {
        const float x = (float)q[j].x, y = (float)q[j].y;
        D[j].x += wx * x + wy * y; D[j].y += wx * y - wy * x;
      }
    }
  }
}

FN void sum_l(int n, int mmax, const int *ylm_m, const float *dl, const cplxf *D, cplxf *C) {
  for (int m = 0; m < 2 * mmax + 1; ++m) C[m].x = C[m].y = 0.0f;
  for (int j = 0; j < n; ++j) { cplxf *c = C + ylm_m[j] + mmax; c->x += dl[j] * D[j].x; c->y += dl[j] * D[j].y; }
}

/* Harmonics of phi of the self term, a: (ma - mb) and b: -(ma + mb), from the network's packed U and V. */
FN void self_harmonics(int n, int mmax, const int *ylm_m, const float *dl, const cplxf *Un, const cplxf *Vn, cplxf *a, cplxf *b) {
  for (int h = 0; h < 4 * mmax + 1; ++h) a[h].x = a[h].y = b[h].x = b[h].y = 0.0f;
  for (int i = 0, p = 0; i < n; ++i) for (int j = 0; j <= i; ++j, ++p) {
    const float w = dl[i] * dl[j];
    cplxf *c = a + ylm_m[i] - ylm_m[j] + 2 * mmax;
    c->x += w * Un[p].x; c->y += w * Un[p].y;
    if (i != j) { c = a + ylm_m[j] - ylm_m[i] + 2 * mmax; c->x += w * Un[p].x; c->y -= w * Un[p].y; }   /* U is Hermitian */
    c = b - ylm_m[i] - ylm_m[j] + 2 * mmax;
    c->x += w * Vn[p].x; c->y += w * Vn[p].y;
  }
}

/* s.M^-1 s at self term a, b: twice the exponent at the mean. */
FN float peak_power(cplxf S, float a, cplxf b) {
  const float det = a * a * 1.00002f - b.x * b.x - b.y * b.y;
  if (!(det > 0.0f)) return NINF_;
  return (a * (S.x * S.x + S.y * S.y) - b.x * (S.x * S.x - S.y * S.y) + 2.0f * b.y * S.x * S.y) / det;
}

/* Floats of shared scratch angles_one needs. */
#define ANGLE_SHARED(nlm, ndet, mmax, nphi, nf, nt) \
  (2 * ((nlm) * ((nlm) + 1) + 2 * (4 * (mmax) + 1) + (nf) * (nlm) + (nf) * (2 * (mmax) + 1)) \
   + 2 * NPHC_ * (2 * (mmax) + 1) + NINCL_ + (nphi) + 6 * (nf) + NVIEW_ * (nlm) + 3 * NVIEW_ * NSCAN_ + 2 * (ndet) + 2 * (nt))

FN void angles_one(const Run *P, int tid, int nt, double *pos, float *sh, u64 key, u32 i, const double *det, const double *dt_row,
                   const int *ylm_n, const int *ylm_m, const double *ylm_t, const cplx *U, const cplx *V, const cplx *Q,
                   int nq, int mmax, int nphi, int nf, int scan, float eps, float fill, double *ang, double *lw) {
  const int n = P->nlm, nm = 2 * mmax + 1, nk = 4 * mmax + 1, npk = n * (n + 1) / 2;
  const float xmin = (float)P->xmin, xmax = (float)P->xmax;
  const float lnflat = logf((float)P->npts / 3.0f) - 3.0f * logf(xmin);      /* of the window's times together */
  cplxf *Un = (cplxf *)sh, *Vn = Un + npk, *rA = Vn + npk, *rB = rA + nk, *Df = rB + nk, *Cf = Df + nf * n, *pc = Cf + nf * nm;
  float *Wc = (float *)(pc + NPHC_ * nm), *W = Wc + NINCL_, *rk = W + nphi, *dl = rk + 6 * nf;
  float *sv = dl + NVIEW_ * n, *F = sv + 3 * NVIEW_ * NSCAN_, *red = F + 2 * P->ndet;
  /* antenna factors at psi = 0, and the window's first sample in each detector's Q */
  double cd, sd, cg, sg;
  sincos_(ang[1], &sd, &cd);
  sincos_(P->gmst_like - ang[0], &sg, &cg);
  const double X[3] = {-sg, -cg, 0.0}, Yv[3] = {-cg * sd, sg * sd, cd}, eh[3] = {cd * cg, -cd * sg, sd};
  for (int d = tid; d < P->ndet; d += nt) {
    const double *loc = det + 12 * d, *D = loc + 3;
    double fp = 0.0, fc = 0.0;
    for (int a = 0; a < 3; ++a) {
      const double dx = X[0] * D[3 * a] + X[1] * D[3 * a + 1] + X[2] * D[3 * a + 2];
      const double dy = Yv[0] * D[3 * a] + Yv[1] * D[3 * a + 1] + Yv[2] * D[3 * a + 2];
      fp += X[a] * dx - Yv[a] * dy;
      fc += X[a] * dy + Yv[a] * dx;
    }
    F[2 * d] = (float)fp; F[2 * d + 1] = (float)fc;
    pos[d] = ((dt_row[d] + (loc[0] * eh[0] + loc[1] * eh[1] + loc[2] * eh[2]) / -299792458.0) + P->tval0) / P->q_dt;
  }
  BARRIER;
  /* the network's self term, 0.5 |F0|^2 U and 0.5 F0^2 V, lower triangles; V's holds both of a pair */
  for (int a = tid; a < n; a += nt) for (int b = 0; b <= a; ++b) {
    cplxf su = {0.0f, 0.0f}, sv_ = {0.0f, 0.0f};
    for (int d = 0; d < P->ndet; ++d) {
      const cplx u = U[((size_t)d * n + a) * n + b], v = V[((size_t)d * n + a) * n + b], v2 = V[((size_t)d * n + b) * n + a];
      const float fp = F[2 * d], fc = F[2 * d + 1], w = 0.5f * (fp * fp + fc * fc), fr = 0.5f * (fp * fp - fc * fc), fi = fp * fc;
      const float vx = (float)((a == b) ? v.x : v.x + v2.x), vy = (float)((a == b) ? v.y : v.y + v2.y);
      su.x += w * (float)u.x; su.y += w * (float)u.y;
      sv_.x += fr * vx - fi * vy; sv_.y += fr * vy + fi * vx;
    }
    Un[a * (a + 1) / 2 + b] = su; Vn[a * (a + 1) / 2 + b] = sv_;
  }
  BARRIER;
  /* the peak time on every scan-th sample: the largest exponent over NVIEW_ inclinations and NSCAN_ phases.
     A precessing source can peak at different times in different views, so the extremes alone are not enough. */
  for (int j = tid; j < NVIEW_; j += nt) {
    cplxf a[MAXH_], b[MAXH_];
    half_angle(P, ylm_n, ylm_t, 1.0f - 2.0f * j / (NVIEW_ - 1), dl + j * n);
    self_harmonics(n, mmax, ylm_m, dl + j * n, Un, Vn, a, b);
    for (int s = 0; s < NSCAN_; ++s) {
      cplxf ph[2 * MAXM_ + 1];
      phases(2 * mmax, TWOPIF_ * s / NSCAN_, ph);
      const cplxf fa = fourier(a, 2 * mmax, ph), fb = fourier(b, 2 * mmax, ph);
      float *o = sv + 3 * (j * NSCAN_ + s);
      o[0] = fa.x; o[1] = fb.x; o[2] = fb.y;
    }
  }
  BARRIER;
  float best = NINF_;
  int at = 0;
  for (int it = tid; it * scan < P->npts; it += nt) {
    cplxf D[MAXLM], C[2 * MAXM_ + 1], ph[MAXM_ + 1];
    network_modes(P, F, pos, Q, nq, it * scan, 0, D);
    for (int j = 0; j < NVIEW_; ++j) {
      sum_l(n, mmax, ylm_m, dl + j * n, D, C);
      for (int s = 0; s < NSCAN_; ++s) {
        const float *o = sv + 3 * (j * NSCAN_ + s);
        const cplxf fb = {o[1], o[2]};
        phases(mmax, TWOPIF_ * s / NSCAN_, ph);
        const float v = peak_power(fourier(C, mmax, ph), o[0], fb);
        if (v > best) { best = v; at = it * scan; }
      }
    }
  }
  at = reduce_argmax(tid, nt, red, &best, at);
  for (int k = tid; k < nf; k += nt) network_modes(P, F, pos, Q, nq, at - nf / 2 + k, 1, Df + k * n);
  for (int s = tid; s < NPHC_; s += nt) phases(2 * mmax, TWOPIF_ * s / NPHC_, pc + s * nm);
  BARRIER;
  /* weight of each inclination node: the Gaussians' integrals over every second of the nf times and NPHC_ phases */
  for (int j = tid; j < NINCL_; j += nt) {
    float dc[MAXLM], m = NINF_, z = 0.0f, G[5];
    cplxf a[MAXH_], b[MAXH_], C[2 * MAXM_ + 1], fa[NPHC_], fb[NPHC_];
    half_angle(P, ylm_n, ylm_t, -1.0f + 2.0f * j / (NINCL_ - 1), dc);
    self_harmonics(n, mmax, ylm_m, dc, Un, Vn, a, b);
    for (int s = 0; s < NPHC_; ++s) {
      fa[s] = fourier(a, 2 * mmax, pc + s * nm); fb[s] = fourier(b, 2 * mmax, pc + s * nm);
    }
    for (int k = 0; k < nf; k += 2) {
      sum_l(n, mmax, ylm_m, dc, Df + k * n, C);
      for (int s = 0; s < NPHC_; ++s) {
        const float v = ridge(xmin, xmax, fourier(C, mmax, pc + s * nm), fa[s].x, fb[s], G);
        if (v > m) { z = z * expf(m - v) + 1.0f; m = v; } else if (v > NINF_) z += expf(v - m);
      }
    }
    Wc[j] = with_flat((z > 0.0f) ? m + logf(z / NPHC_) : NINF_, lnflat);
  }
  BARRIER;
  const float totc = normalize(tid, nt, red, Wc, NINCL_);
  double u[2 * NBLOCK_];
  for (int b = 0; b < NBLOCK_; ++b)
    philox2((u32)key, (u32)(key >> 32), i, (u32)(4 + b), 0x4C454447u, 0x54494C45u, u + 2 * b);
  int ok = totc > 0.0f;
  const int prior = !ok || u[0] < eps;
  /* f on the segments between nodes: 0.95 of the weights over their integral and 0.05 uniform */
  double c0 = 2.0 * u[6] - 1.0, dens = 0.5;
  if (ok) {
    const double dc = 2.0 / (NINCL_ - 1), norm = 0.95 / (dc * (totc - 0.5 * ((double)Wc[0] + Wc[NINCL_ - 1])));
    if (!prior) {
      double c = 0.0, w0 = 0.0, w1 = 0.0, m = 0.0;
      int j = 0;
      for (; j < NINCL_ - 1; ++j) {
        w0 = 0.025 + norm * Wc[j]; w1 = 0.025 + norm * Wc[j + 1]; m = 0.5 * dc * (w0 + w1);
        if (j == NINCL_ - 2 || u[6] < c + m) break;
        c += m;
      }
      const double r = fmin(1.0, (u[6] - c) / m);   /* invert the segment's quadratic */
      c0 = -1.0 + dc * (j + (w0 + w1) * r / (w0 + sqrt(w0 * w0 + r * (w1 * w1 - w0 * w0))));
    }
    c0 = fmin(1.0, fmax(-1.0, c0));
    const double x = (c0 + 1.0) / dc;
    const int j = (x < NINCL_ - 2) ? (int)x : NINCL_ - 2;
    dens = 0.025 + norm * (Wc[j] + (x - j) * ((double)Wc[j + 1] - Wc[j]));
  }
  /* everything at the drawn inclination */
  if (tid == 0) { half_angle(P, ylm_n, ylm_t, (float)c0, dl); self_harmonics(n, mmax, ylm_m, dl, Un, Vn, rA, rB); }
  BARRIER;
  for (int k = tid; k < nf; k += nt) sum_l(n, mmax, ylm_m, dl, Df + k * n, Cf + k * nm);
  BARRIER;
  /* weight of each phi node: its Gaussians' integrals at the nf times */
  for (int j = tid; j < nphi; j += nt) {
    cplxf ph[2 * MAXM_ + 1];
    phases(2 * mmax, TWOPIF_ * j / nphi, ph);
    const cplxf a = fourier(rA, 2 * mmax, ph), b = fourier(rB, 2 * mmax, ph);
    float m = NINF_, z = 0.0f, G[5];
    for (int k = 0; k < nf; ++k) {
      const float v = ridge(xmin, xmax, fourier(Cf + k * nm, mmax, ph), a.x, b, G);
      if (v > m) { z = z * expf(m - v) + 1.0f; m = v; } else if (v > NINF_) z += expf(v - m);
    }
    W[j] = with_flat((z > 0.0f) ? m + logf(z) : NINF_, lnflat);
  }
  BARRIER;
  float tot = normalize(tid, nt, red, W, nphi);
  ok = ok && tot > 0.0f;
  const double floor_ = 0.05 / nphi;
  double phi = TWOPI_ * u[1], g = 1.0, bb = TWOPI_ * u[5], h = 1.0 / TWOPI_;     /* uniform, unless replaced */
  if (ok) {
    if (!prior) {
      double c = 0.0;                               /* a node by its weight, then triangular noise about it */
      int j = 0;
      for (; j < nphi - 1; ++j) { c += 0.95 * W[j] / tot + floor_; if (u[1] < c) break; }
      phi = pymod(TWOPI_ * (j + ((u[2] < 0.5) ? sqrt(2.0 * u[2]) - 1.0 : 1.0 - sqrt(2.0 * (1.0 - u[2])))) / nphi, TWOPI_);
    }
    double x = phi * nphi / TWOPI_;
    const int j0 = (int)x % nphi, j1 = (j0 + 1) % nphi;
    x -= floor(x);
    g = nphi * (0.95 * ((1.0 - x) * W[j0] + x * W[j1]) / tot + floor_);
    /* the Gaussians at this phi */
    cplxf ph[2 * MAXM_ + 1];
    phases(2 * mmax, (float)phi, ph);
    const cplxf a = fourier(rA, 2 * mmax, ph), b = fourier(rB, 2 * mmax, ph);
    float *lv = rk, *Gk = rk + nf;
    for (int k = tid; k < nf; k += nt) lv[k] = ridge(xmin, xmax, fourier(Cf + k * nm, mmax, ph), a.x, b, Gk + 5 * k);
    BARRIER;
    /* the flat part's weight on the scale of the Gaussians', which normalize divides by the largest */
    float top = NINF_;
    for (int k = tid; k < nf; k += nt) if (lv[k] > top) top = lv[k];
    reduce_argmax(tid, nt, red, &top, 0);
    const float flat = (top > NINF_) ? expf(fminf(lnflat - top, 60.0f)) : 1.0f;
    tot = normalize(tid, nt, red, lv, nf);
    /* neighbouring times differ in phase: widen each along the circle, by the fraction ``fill`` of the gap to the
       next.  The time grid is the likelihood's own unless its rule refines it, so little is needed otherwise. */
    for (int k = tid; k < nf; k += nt) {
      float *G = Gk + 5 * k;
      const int k0 = (k > 0) ? k - 1 : k, k1 = (k < nf - 1) ? k + 1 : k;
      const cplxf S0 = fourier(Cf + k0 * nm, mmax, ph), S1 = fourier(Cf + k1 * nm, mmax, ph);
      const float gap = atan2f(S1.y * S0.x - S1.x * S0.y, S1.x * S0.x + S1.y * S0.y) / ((k1 > k0) ? k1 - k0 : 1);
      if (lv[k] > 0.0f) {                           /* precision of covariance + (fill gap)^2 t t^T, t = the mean turned by 90 degrees */
        const float tx = -G[1], ty = G[0], f = fill * fill * gap * gap;
        const float px = G[2] * tx + G[3] * ty, py = G[3] * tx + G[4] * ty, r = f / (1.0f + f * (tx * px + ty * py));
        G[2] -= r * px * px; G[3] -= r * px * py; G[4] -= r * py * py;
        if (!(G[2] * G[4] > 1.000001f * G[3] * G[3])) lv[k] = 0.0f;
      }
    }
    BARRIER;
    tot = 0.0f;
    for (int k = tid; k < nf; k += nt) tot += lv[k];
    tot = reduce_sum(tid, nt, red, tot) + flat;
    ok = tot > 0.0f;
    double c = flat / tot, sn, cs;
    if (ok && !prior && !(u[3] < c)) {
      int last = -1;
      for (int k = 0; k < nf; ++k) if (lv[k] > 0.0f) { last = k; c += lv[k] / tot; if (u[3] < c) break; }
      const float *G = Gk + 5 * last;
      sincos_(TWOPI_ * u[5], &sn, &cs);
      /* the inverse of the precision's Cholesky factor turns a unit normal into the draw */
      const double r = ((u[7] < PWIDE_) ? WIDE_ : 1.0) * sqrt(-2.0 * log(u[4])), l0 = sqrt((double)G[2]), l1 = G[3] / l0;
      const double l2 = sqrt(G[4] - l1 * l1), y = r * sn / l2;
      bb = atan2(G[1] + y, G[0] + (r * cs - l1 * y) / l0);
    }
    if (ok) {
      float hs = 0.0f;
      for (int k = tid; k < nf; k += nt)
        if (lv[k] > 0.0f) hs += (float)(lv[k] / tot * ((1.0 - PWIDE_) * angle_density(Gk + 5 * k, bb, 1.0)
                                                      + PWIDE_ * angle_density(Gk + 5 * k, bb, WIDE_)));
      h = reduce_sum(tid, nt, red, hs) + flat / tot / TWOPI_;
    }
  }
  BARRIER;
  if (tid == 0) {
    const double q = (totc > 0.0f) ? eps + (1.0 - eps) * 2.0 * dens * g * h * TWOPI_ : 1.0;
    ang[2] = pymod(phi, TWOPI_);
    ang[3] = acos(c0);
    ang[4] = pymod(0.5 * bb, PI_);
    *lw -= log(q);
  }
  BARRIER;
}

/* Array layouts, with nrow rows of n draws each, e = r n + i:
   key[r], dt[r][ndet], nq samples per detector, Q[r][ndet][nq][nlm], U,V[r][ndet][nlm][nlm];
   ang[e][5], lw[e], rho[e], ifirst[e][ndet], frac[e][ndet], A[e][ndet][nlm]; out[e], or with
   want_kappa out[e][npts].
   draw_mix and draw_lnL do a stretch of the draws at a time: the groups from g0 on, whose first draw
   is e0, with c[e - e0][ndet][ncf].  A row's draws are cut into groups from its first draw. */
FN void mix_of(const Run *P, int tid, int nt, double *sh, int g, int d, int n, int nq, int e0, const cplx *Q, const cplx *A,
               const int *ifirst, double *c) {
  const int per_row = (n + GROUP - 1) / GROUP, r = g / per_row, i = (g % per_row) * GROUP, e = r * n + i;
  const int ncf = (P->npts - 1) * P->stride + P->ntaps;
  mix_group(P, tid, nt, sh, Q + (size_t)(r * P->ndet + d) * nq * P->nlm, nq, (n - i < GROUP) ? n - i : GROUP, d,
            A + (size_t)e * P->ndet * P->nlm, ifirst + (size_t)e * P->ndet, c + (size_t)(e - e0) * P->ndet * ncf);
}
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
int angle_shared(int nlm, int ndet, int mmax, int nphi, int nf) { return ANGLE_SHARED(nlm, ndet, mmax, nphi, nf, 0); }
void draw_angles(const Run *P, int nrow, int n, int i0, const u64 *key, const double *det, const double *dt, const int *ylm_n,
                 const int *ylm_m, const double *ylm_t, const cplx *U, const cplx *V, const cplx *Q, int nq, int mmax,
                 int nphi, int nf, int scan, const double *opt, double *ang, double *lw) {
  double pos[MAXDET];
  float *sh = (float *)malloc(sizeof(float) * ANGLE_SHARED(P->nlm, P->ndet, mmax, nphi, nf, 1));
  for (int e = 0; e < nrow * n; ++e) {
    const int r = e / n; const size_t nn = (size_t)r * P->ndet * P->nlm;
    angles_one(P, 0, 1, pos, sh, key[r], (u32)(i0 + e % n), det, dt + r * P->ndet, ylm_n, ylm_m, ylm_t, U + nn * P->nlm,
               V + nn * P->nlm, Q + nn * nq, nq, mmax, nphi, nf, scan, opt[0], opt[1], ang + 5 * (size_t)e, lw + e);
  }
  free(sh);
}
void draw_mix(const Run *P, int g0, int ng, int e0, int n, int nq, const cplx *Q, const cplx *A, const int *ifirst, double *c) {
  double sh[2 * GROUP * MAXLM];
  for (int g = g0; g < g0 + ng; ++g) for (int d = 0; d < P->ndet; ++d) mix_of(P, 0, 1, sh, g, d, n, nq, e0, Q, A, ifirst, c);
}
void draw_lnL(const Run *P, int e0, int ne, const double *wt, const double *lut, const double *c, const double *rho,
              const double *frac, int want_kappa, double *out) {
  const size_t ncf = (P->npts - 1) * P->stride + P->ntaps;
  double *sh = (double *)malloc(sizeof(double) * (MAXDET * 64 + P->nseg + 1));
  for (int e = e0; e < e0 + ne; ++e) {
    const double v = lnL_one(P, 0, 1, sh, wt, lut, c + (e - e0) * P->ndet * ncf, rho[e], frac + e * P->ndet,
                             want_kappa ? out + (size_t)e * P->npts : NULL);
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
__global__ void draw_angles(const Run *P, int nrow, int n, int i0, const u64 *key, const double *det, const double *dt,
                            const int *ylm_n, const int *ylm_m, const double *ylm_t, const cplx *U, const cplx *V,
                            const cplx *Q, int nq, int mmax, int nphi, int nf, int scan, const double *opt, double *ang,
                            double *lw) {
  extern __shared__ double sh[];                    /* the arrival samples, then the single-precision scratch */
  const int e = blockIdx.x;
  if (e >= nrow * n) return;
  const int r = e / n; const size_t nn = (size_t)r * P->ndet * P->nlm;
  angles_one(P, threadIdx.x, blockDim.x, sh, (float *)(sh + MAXDET), key[r], (u32)(i0 + e % n), det, dt + r * P->ndet,
             ylm_n, ylm_m, ylm_t, U + nn * P->nlm, V + nn * P->nlm, Q + nn * nq, nq, mmax, nphi, nf, scan, opt[0], opt[1],
             ang + 5 * (size_t)e, lw + e);
}
__global__ void draw_mix(const Run *P, int g0, int e0, int n, int nq, const cplx *Q, const cplx *A, const int *ifirst,
                         double *c) {
  extern __shared__ double sh[];
  mix_of(P, threadIdx.x, blockDim.x, sh, g0 + blockIdx.x / P->ndet, blockIdx.x % P->ndet, n, nq, e0, Q, A, ifirst, c);
}
__global__ void draw_lnL(const Run *P, int e0, const double *wt, const double *lut, const double *c, const double *rho,
                         const double *frac, int want_kappa, double *out) {
  extern __shared__ double sh[];
  const int e = e0 + blockIdx.x;
  const size_t ncf = (P->npts - 1) * P->stride + P->ntaps;
  const double v = lnL_one(P, threadIdx.x, blockDim.x, sh, wt, lut, c + (e - e0) * P->ndet * ncf, rho[e], frac + e * P->ndet,
                           want_kappa ? out + (size_t)e * P->npts : 0);
  if (threadIdx.x == 0 && !want_kappa) out[e] = v;
}
}
#endif
