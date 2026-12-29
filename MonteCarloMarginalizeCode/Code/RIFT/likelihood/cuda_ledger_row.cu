/* The whole integrand of a ledger row, one draw at a time (RIFT/ledger/backends/fused_row.py).

   draw_setup  one thread per draw.  Makes the draw from its row's key and its own number
               (Philox counters), or takes given angles; evaluates the sky proposal's density,
               the harmonics, antenna factors, arrival times and the self term.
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

/* Orbital phase and polarization of one draw, given its sky and inclination (angle_proposal = "ridge").

   With b = 2 psi the data term at the reference distance is kappa = Re e^{ib} S(phi, t), with
   S = sum_m e^{i m phi} C_m(t), and the self term is rho = A(phi) + Re e^{-2ib} B(phi).  Let y be the point of the
   plane at angle b and radius x = (reference distance) / distance.  At fixed phi and t,
     ln L = x kappa - x^2 rho / 2 = s.y - y.M y / 2,   s = (Re S, -Im S),   M = [[A + Re B, Im B], [Im B, A - Re B]],
   a Gaussian in y.  So b, with the distance integrated out, follows the angle of a normal vector of mean
   M^-1 s and covariance M^-1, up to the distance prior.  The proposal is
     q(phi, b) = eps / (4 pi^2) + (1 - eps) g(phi) h(b | phi):
   g is piecewise linear over nphi nodes, each weighted by its Gaussians' integrals summed over nf times
   around the peak; h is the mixture of those angle distributions at the drawn phi itself, so the narrow
   direction has no grid.  Everything here only places the draw.  Its ln L comes from the kernels
   above, and lw gains ln p/q. */
#define NBLOCK_ 3                                    /* uniforms: blocks 4 to 6 of the draw's counter */
#define WIDE_ 3.0
#define PWIDE_ 0.15
#define NSCAN_ 16                                    /* phases of the time search: at most nf */

FN double reduce_sum(int tid, int nt, double *red, double v) {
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
FN int reduce_argmax(int tid, int nt, double *red, double *v, int at) {
  red[2 * tid] = *v; red[2 * tid + 1] = (double)at;
  BARRIER;
  for (int h = 1; h < nt; h *= 2) {
    if (tid % (2 * h) == 0 && tid + h < nt) {
      const double *o = red + 2 * (tid + h); double *r = red + 2 * tid;
      if (o[0] > r[0] || (o[0] == r[0] && o[1] < r[1])) { r[0] = o[0]; r[1] = o[1]; }
    }
    BARRIER;
  }
  *v = red[0]; at = (int)red[1];
  BARRIER;
  return at;
}

/* The Gaussian in y of data term S and self term a, b.  G = mean (2), precision (3: xx, xy, yy).  Returns
   ln of its integral with the volumetric prior, x^-4 dx, taken at the mean. */
FN double ridge(const Run *P, cplx S, double a, cplx b, double *G) {
  const double e = 1.0 + 1e-9, m0 = a * e + b.x, m1 = b.y, m2 = a * e - b.x, det = m0 * m2 - m1 * m1;
  if (!(det > 0.0) || !(a > 0.0)) return -INFINITY;
  const double ux = (m2 * S.x + m1 * S.y) / det, uy = (-m1 * S.x - m0 * S.y) / det;
  const double x = fmin(P->xmax, fmax(P->xmin, hypot(ux, uy)));
  G[0] = ux; G[1] = uy; G[2] = m0; G[3] = m1; G[4] = m2;
  return 0.5 * (ux * S.x - uy * S.y) - 0.5 * log(det) - 5.0 * log(x);
}

/* Density in the angle b of a normal vector with mean and precision G, the covariance widened by w^2. */
FN double angle_density(const double *G, double b, double w) {
  double s, c;
  sincos_(b, &s, &c);
  const double px = G[2] * G[0] + G[3] * G[1], py = G[3] * G[0] + G[4] * G[1], iw2 = 1.0 / (w * w);
  const double a = c * c * G[2] + 2.0 * c * s * G[3] + s * s * G[4];
  const double z = (c * px + s * py) / (sqrt(a) * w), q = (G[0] * px + G[1] * py) * iw2;
  return sqrt(G[2] * G[4] - G[3] * G[3]) / (TWOPI_ * a)
         * (exp(-0.5 * q) + z * sqrt(TWOPI_) * exp(0.5 * (z * z - q)) * 0.5 * erfc(-z / sqrt(2.0)));
}

/* C_m at window sample i: the detectors' Q summed over l, at the nearest sample, or with fine at the
   arrival time itself by the four-point cubic stencil.  Zero outside the buffer. */
FN void mode_sum(const Run *P, const double *dl, const double *F, const double *pos, const int *ylm_m, const cplx *Q,
                 int nq, int i, int fine, int mmax, cplx *C) {
  for (int m = 0; m < 2 * mmax + 1; ++m) C[m].x = C[m].y = 0.0;
  for (int d = 0; d < P->ndet; ++d) {
    const double at = pos[d] + (double)i * P->stride, lo = fine ? floor(at) - 1.0 : rint(at), f = at - floor(at);
    const double w[4] = {-f * (f - 1.0) * (f - 2.0) / 6.0, (f + 1.0) * (f - 1.0) * (f - 2.0) / 2.0,
                         -(f + 1.0) * f * (f - 2.0) / 2.0, (f + 1.0) * f * (f - 1.0) / 6.0};
    for (int k = 0; k < (fine ? 4 : 1); ++k) {
      if (!(lo + k >= 0.0 && lo + k < (double)nq)) continue;
      const cplx *q = Q + ((size_t)d * nq + (size_t)(lo + k)) * P->nlm;
      const double wx = (fine ? w[k] : 1.0) * F[2 * d], wy = (fine ? w[k] : 1.0) * F[2 * d + 1];
      for (int j = 0; j < P->nlm; ++j) {
        cplx *c = C + ylm_m[j] + mmax;              /* conj(F0) d Q */
        c->x += dl[j] * (wx * q[j].x + wy * q[j].y);
        c->y += dl[j] * (wx * q[j].y - wy * q[j].x);
      }
    }
  }
}

FN void phases(int n, double ph, cplx *e) {          /* e^{i k ph}, k = 0 .. n */
  double s, c;
  sincos_(ph, &s, &c);
  e[0].x = 1.0; e[0].y = 0.0;
  for (int k = 1; k <= n; ++k) {
    e[k].x = e[k - 1].x * c - e[k - 1].y * s;
    e[k].y = e[k - 1].x * s + e[k - 1].y * c;
  }
}

FN cplx fourier(const cplx *a, int n, const cplx *e) {  /* sum_{k = -n .. n} a[k + n] e^{i k ph} */
  cplx r = a[n];
  for (int k = 1; k <= n; ++k) {
    const cplx p = a[n + k], q = a[n - k];
    r.x += (p.x + q.x) * e[k].x - (p.y - q.y) * e[k].y;
    r.y += (p.y + q.y) * e[k].x + (p.x - q.x) * e[k].y;
  }
  return r;
}

/* Doubles of shared scratch angles_one needs. */
#define ANGLE_SHARED(nlm, ndet, mmax, nphi, nf, nt) \
  ((nlm) + 3 * (ndet) + 4 * (4 * (mmax) + 1) + 2 * (nf) * (2 * (mmax) + 1) + (nphi) + 6 * (nf) + 2 * (nt))

FN void angles_one(const Run *P, int tid, int nt, double *sh, u64 key, u32 i, const double *det, const double *dt_row,
                   const int *ylm_n, const int *ylm_m, const double *ylm_t, const cplx *U, const cplx *V, const cplx *Q,
                   int nq, int mmax, int nphi, int nf, int scan, double eps, double fill, double *ang, double *lw) {
  const int n = P->nlm, nm = 2 * mmax + 1, nk = 4 * mmax + 1;
  cplx *rA = (cplx *)sh, *rB = rA + nk, *Cf = rB + nk;         /* first: a GPU reads them on 16-byte boundaries only */
  double *W = (double *)(Cf + nf * nm), *rk = W + nphi, *red = rk + 6 * nf, *dl = red + 2 * nt, *F = dl + n, *pos = F + 2 * P->ndet;
  /* the draw's harmonics without their phase, antenna factors at psi = 0 and arrival samples */
  double cpw[MAXPOW], spw[MAXPOW], chalf, shalf, cd, sd, cg, sg;
  sincos_(0.5 * ang[3], &shalf, &chalf);
  sincos_(ang[1], &sd, &cd);
  sincos_(P->gmst_like - ang[0], &sg, &cg);
  cpw[0] = 1.0; spw[0] = 1.0;
  for (int k = 1; k < MAXPOW; ++k) { cpw[k] = cpw[k - 1] * chalf; spw[k] = spw[k - 1] * shalf; }
  for (int j = tid; j < n; j += nt) {
    double d = 0.0;
    const double *t = ylm_t + 3 * P->nterm * j;
    for (int k = 0; k < ylm_n[j]; ++k, t += 3) d += t[0] * cpw[(int)t[1]] * spw[(int)t[2]];
    dl[j] = d;
  }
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
    F[2 * d] = fp; F[2 * d + 1] = fc;
    pos[d] = ((dt_row[d] + (loc[0] * eh[0] + loc[1] * eh[1] + loc[2] * eh[2]) / -299792458.0) + P->tval0) / P->q_dt;
  }
  BARRIER;
  /* self term by harmonics of phi: 0.5 |F0|^2 d U d e^{i (ma - mb) phi} and 0.5 F0^2 d V d e^{-i (ma + mb) phi} */
  for (int h = tid; h < nk; h += nt) {
    cplx sa = {0.0, 0.0}, sb = {0.0, 0.0};
    const int k = h - 2 * mmax;
    for (int a = 0; a < n; ++a) for (int b = 0; b < n; ++b) {
      if (ylm_m[a] - ylm_m[b] == k) for (int d = 0; d < P->ndet; ++d) {
        const cplx *u = U + ((size_t)d * n + a) * n + b;
        const double w = 0.5 * dl[a] * dl[b] * (F[2 * d] * F[2 * d] + F[2 * d + 1] * F[2 * d + 1]);
        sa.x += w * u->x; sa.y += w * u->y;
      }
      if (-ylm_m[a] - ylm_m[b] == k) for (int d = 0; d < P->ndet; ++d) {
        const cplx *v = V + ((size_t)d * n + a) * n + b;
        const double w = 0.5 * dl[a] * dl[b], f2 = F[2 * d] * F[2 * d] - F[2 * d + 1] * F[2 * d + 1], g2 = 2.0 * F[2 * d] * F[2 * d + 1];
        sb.x += w * (f2 * v->x - g2 * v->y); sb.y += w * (f2 * v->y + g2 * v->x);
      }
    }
    rA[h] = sa; rB[h] = sb;
  }
  /* the time where s.M^-1 s, at the best of NSCAN_ phases, peaks, on every scan-th sample of the window.  Cf and
     rk hold the phases' e^{i m phi} and M^-1 meanwhile. */
  for (int j = tid; j < NSCAN_; j += nt) {
    cplx ph[2 * 8 + 1];
    phases(2 * mmax, TWOPI_ * j / NSCAN_, ph);
    const cplx a = fourier(rA, 2 * mmax, ph), b = fourier(rB, 2 * mmax, ph);
    const double det = a.x * a.x * (1.0 + 2e-9) - b.x * b.x - b.y * b.y, id = (det > 0.0 && a.x > 0.0) ? 1.0 / det : 0.0;
    rk[3 * j] = a.x * id; rk[3 * j + 1] = b.x * id; rk[3 * j + 2] = b.y * id;
    for (int m = 0; m <= mmax; ++m) Cf[j * nm + m] = ph[m];
  }
  BARRIER;
  double best = -INFINITY;
  int at = 0;
  for (int it = tid; it * scan < P->npts; it += nt) {
    cplx C[2 * 8 + 1];
    mode_sum(P, dl, F, pos, ylm_m, Q, nq, it * scan, 0, mmax, C);
    for (int j = 0; j < NSCAN_; ++j) {
      const cplx S = fourier(C, mmax, Cf + j * nm);
      const double v = rk[3 * j] * (S.x * S.x + S.y * S.y) - rk[3 * j + 1] * (S.x * S.x - S.y * S.y) + 2.0 * rk[3 * j + 2] * S.x * S.y;
      if (v > best) { best = v; at = it * scan; }
    }
  }
  at = reduce_argmax(tid, nt, red, &best, at);
  for (int k = tid; k < nf; k += nt) mode_sum(P, dl, F, pos, ylm_m, Q, nq, at - nf / 2 + k, 1, mmax, Cf + k * nm);
  BARRIER;
  /* weight of each phi node: its ridges, integrated over b, distance and the nf times */
  double top = -INFINITY;
  for (int j = tid; j < nphi; j += nt) {
    const double phi = TWOPI_ * j / nphi;
    cplx ph[2 * 8 + 1];
    phases(2 * mmax, phi, ph);
    const cplx a = fourier(rA, 2 * mmax, ph), b = fourier(rB, 2 * mmax, ph);
    double m = -INFINITY, z = 0.0;
    for (int k = 0; k < nf; ++k) {
      double G[5];
      const double v = ridge(P, fourier(Cf + k * nm, mmax, ph), a.x, b, G);
      if (v > m) { z = z * exp(m - v) + 1.0; m = v; } else if (v > -INFINITY) z += exp(v - m);
    }
    W[j] = m + log(z);
    if (!(z > 0.0)) W[j] = -INFINITY;
    if (W[j] > top) top = W[j];
  }
  reduce_argmax(tid, nt, red, &top, 0);
  double tot = 0.0;
  for (int j = tid; j < nphi; j += nt) { W[j] = (top > -INFINITY) ? exp(W[j] - top) : 0.0; tot += W[j]; }
  tot = reduce_sum(tid, nt, red, tot);
  double u[2 * NBLOCK_];
  for (int b = 0; b < NBLOCK_; ++b)
    philox2((u32)key, (u32)(key >> 32), i, (u32)(4 + b), 0x4C454447u, 0x54494C45u, u + 2 * b);
  const int ok = tot > 0.0 && tot < INFINITY;
  const double e = ok ? eps : 1.0, floor_ = 0.05 / nphi;
  double phi = TWOPI_ * u[1], bb = TWOPI_ * u[2];
  if (!(u[0] < e)) {
    double c = 0.0;                                 /* a node by its weight, then triangular noise about it */
    int j = 0;
    for (; j < nphi - 1; ++j) { c += 0.95 * W[j] / tot + floor_; if (u[1] < c) break; }
    phi = TWOPI_ * (j + ((u[2] < 0.5) ? sqrt(2.0 * u[2]) - 1.0 : 1.0 - sqrt(2.0 * (1.0 - u[2])))) / nphi;
  }
  phi = pymod(phi, TWOPI_);
  double ratio = 0.0;                               /* q / p of (phi, b) */
  if (ok) {
    /* the ridges at this phi: weight, centre and width of each of the nf times */
    cplx ph[2 * 8 + 1];
    phases(2 * mmax, phi, ph);
    const cplx a = fourier(rA, 2 * mmax, ph), b = fourier(rB, 2 * mmax, ph);
    double *lv = rk, *Gk = rk + nf;
    top = -INFINITY;
    for (int k = tid; k < nf; k += nt) {
      lv[k] = ridge(P, fourier(Cf + k * nm, mmax, ph), a.x, b, Gk + 5 * k);
      if (lv[k] > top) top = lv[k];
    }
    reduce_argmax(tid, nt, red, &top, 0);
    tot = 0.0;
    for (int k = tid; k < nf; k += nt) { lv[k] = (lv[k] > -INFINITY) ? exp(lv[k] - top) : 0.0; tot += lv[k]; }
    tot = reduce_sum(tid, nt, red, tot);
    /* neighbouring times differ in phase: widen each along the circle, by the fraction ``fill`` of the gap to the
       next.  The time grid is the likelihood's own unless its rule refines it, so little is needed otherwise. */
    for (int k = tid; k < nf; k += nt) {
      double *G = Gk + 5 * k;
      const int k0 = (k > 0) ? k - 1 : k, k1 = (k < nf - 1) ? k + 1 : k;
      const cplx S0 = fourier(Cf + k0 * nm, mmax, ph), S1 = fourier(Cf + k1 * nm, mmax, ph);
      const double gap = atan2(S1.y * S0.x - S1.x * S0.y, S1.x * S0.x + S1.y * S0.y) / ((k1 > k0) ? k1 - k0 : 1);
      if (lv[k] > 0.0) {                            /* precision of covariance + (fill gap)^2 t t^T, t = the mean turned by 90 degrees */
        const double tx = -G[1], ty = G[0], f = fill * fill * gap * gap;
        const double px = G[2] * tx + G[3] * ty, py = G[3] * tx + G[4] * ty, r = f / (1.0 + f * (tx * px + ty * py));
        G[2] -= r * px * px; G[3] -= r * px * py; G[4] -= r * py * py;
      }
    }
    BARRIER;
    if (!(u[0] < e)) {
      double c = 0.0, sn, cs;
      int k = 0, last = 0;
      for (; k < nf; ++k) { if (lv[k] > 0.0) last = k; c += lv[k] / tot; if (u[3] < c) break; }
      const double *G = Gk + 5 * last;
      sincos_(TWOPI_ * u[5], &sn, &cs);
      /* the inverse of the precision's Cholesky factor turns a unit normal into the draw */
      const double r = (((u[0] - e) / (1.0 - e) < PWIDE_) ? WIDE_ : 1.0) * sqrt(-2.0 * log(u[4]));
      const double l0 = sqrt(G[2]), l1 = G[3] / l0, l2 = sqrt(G[4] - l1 * l1), y = r * sn / l2;
      bb = atan2(G[1] + y, G[0] + (r * cs - l1 * y) / l0);
    }
    double h = 0.0;
    for (int k = tid; k < nf; k += nt)
      if (lv[k] > 0.0) h += lv[k] / tot * ((1.0 - PWIDE_) * angle_density(Gk + 5 * k, bb, 1.0) + PWIDE_ * angle_density(Gk + 5 * k, bb, WIDE_));
    h = reduce_sum(tid, nt, red, h);
    double x = phi * nphi / TWOPI_, sum = 0.0;
    const int j0 = (int)x % nphi, j1 = (j0 + 1) % nphi;
    x -= floor(x);
    for (int j = tid; j < nphi; j += nt) sum += W[j];
    sum = reduce_sum(tid, nt, red, sum);
    const double g = nphi * (0.95 * ((1.0 - x) * W[j0] + x * W[j1]) / sum + floor_);
    ratio = (1.0 - e) * g * h * TWOPI_;
  }
  if (tid == 0) {
    ang[2] = phi;
    ang[4] = pymod(0.5 * bb, PI_);
    *lw -= log(e + ratio);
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
void draw_angles(const Run *P, int nrow, int n, int i0, const u64 *key, const double *det, const double *dt, const int *ylm_n,
                 const int *ylm_m, const double *ylm_t, const cplx *U, const cplx *V, const cplx *Q, int nq, int mmax,
                 int nphi, int nf, int scan, const double *opt, double *ang, double *lw) {
  double *sh = (double *)malloc(sizeof(double) * ANGLE_SHARED(P->nlm, P->ndet, mmax, nphi, nf, 1));
  for (int e = 0; e < nrow * n; ++e) {
    const int r = e / n; const size_t nn = (size_t)r * P->ndet * P->nlm;
    angles_one(P, 0, 1, sh, key[r], (u32)(i0 + e % n), det, dt + r * P->ndet, ylm_n, ylm_m, ylm_t, U + nn * P->nlm,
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
  extern __shared__ cplx sc[];
  double *sh = (double *)sc;
  const int e = blockIdx.x;
  if (e >= nrow * n) return;
  const int r = e / n; const size_t nn = (size_t)r * P->ndet * P->nlm;
  angles_one(P, threadIdx.x, blockDim.x, sh, key[r], (u32)(i0 + e % n), det, dt + r * P->ndet, ylm_n, ylm_m, ylm_t,
             U + nn * P->nlm, V + nn * P->nlm, Q + nn * nq, nq, mmax, nphi, nf, scan, opt[0], opt[1], ang + 5 * (size_t)e, lw + e);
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
