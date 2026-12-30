/* Array work of a "lean-gpu" row precompute (RIFT/ledger/backends/lean_precompute.py), in a few launches.

   lean_twist    co-precessing XPHM modes and angles -> inertial modes X[mode, N], both frequency signs
   lean_gram     spectra G -> H = [G(+k); conj G(-k)] sqrt(w) per detector; U and V are blocks of H H^+
   lean_overlap  spectra G -> the integrand of Q per detector, zero outside the band
   lean_window   its transform -> Q[detector, output mode, t], rotated to the output modes

   With -DLEAN_HOST the same file compiles as C, one thread, which is how the tests run it without a GPU. */
#ifdef LEAN_HOST
#include <math.h>
typedef struct { double x, y; } cplx;
#define FN static inline
#define KERNEL void
#define LOOP(i, total) for (long i = 0; i < (total); ++i)
static inline void sincos_(double a, double *s, double *c) { *s = sin(a); *c = cos(a); }
#else
typedef double2 cplx;
#define FN __device__ static inline
#define KERNEL extern "C" __global__ void
#define LOOP(i, total) const long i = (long)blockIdx.x * blockDim.x + threadIdx.x; if (i < (total))
#define sincos_ sincos
#endif

FN cplx mul(cplx a, cplx b) { cplx r; r.x = a.x * b.x - a.y * b.y; r.y = a.x * b.y + a.y * b.x; return r; }

#define MAXP_ 9                     /* 2 l + 1 for l = 4 */

/* One thread per bin a + k.  C[j, k] is co-precessing mode j, with l = spec[3 j], the index of its m' in
   ``angles`` spec[3 j + 1], and m' = spec[3 j + 2]; its inertial modes start at row l^2 - 4.
   angles[i, 3, k] are alpha, gamma and cos beta.  coef[j, m + l, p] are the Wigner coefficients. */
KERNEL lean_twist(int N, int K, int a, int nc, int nang, int nlm, const int *spec, const double *coef,
                  const cplx *C, const double *angles, const double *highpass, cplx *X) {
  LOOP(k, K) {
    cplx pos[21], neg[21];
    for (int i = 0; i < nlm; ++i) { pos[i].x = pos[i].y = neg[i].x = neg[i].y = 0.0; }
    for (int q = 0; q < nang; ++q) {
      const double alpha = angles[(3 * q) * (long)K + k], gamma = angles[(3 * q + 1) * (long)K + k];
      const double cosb = angles[(3 * q + 2) * (long)K + k];
      const double c = sqrt(fabs(1.0 + cosb) / 2.0), s = sqrt(fabs(1.0 - cosb) / 2.0);
      double cp[MAXP_], sp[MAXP_];
      cplx z, zn[MAXP_];                                   /* exp(-i m alpha), m = -4 .. 4 */
      cp[0] = sp[0] = 1.0;
      for (int p = 1; p < MAXP_; ++p) { cp[p] = cp[p - 1] * c; sp[p] = sp[p - 1] * s; }
      sincos_(-alpha, &z.y, &z.x);
      zn[4].x = 1.0; zn[4].y = 0.0;
      for (int m = 1; m <= 4; ++m) {
        zn[4 + m] = mul(zn[3 + m], z);
        zn[4 - m].x = zn[4 + m].x; zn[4 - m].y = -zn[4 + m].y;
      }
      for (int j = 0; j < nc; ++j) {
        if (spec[3 * j + 1] != q) continue;
        const int l = spec[3 * j], mp = spec[3 * j + 2], row = l * l - 4;
        cplx g;
        sincos_(mp * gamma, &g.y, &g.x);
        const cplx A = mul(C[j * (long)K + k], g);
        for (int m = -l; m <= l; ++m) {
          const double *w = coef + MAXP_ * (MAXP_ * j + m + l);
          double d = 0.0;
          for (int p = 0; p <= 2 * l; ++p) d += w[p] * cp[p] * sp[2 * l - p];
          const cplx h = mul(A, zn[4 + m]);
          const double sign = ((l + m + mp) & 1) ? -d : d;
          pos[row + l + m].x += h.x * d; pos[row + l + m].y += h.y * d;
          neg[row + l - m].x += h.x * sign; neg[row + l - m].y -= h.y * sign;
        }
      }
    }
    const double hp = highpass[a + k];
    for (int i = 0; i < nlm; ++i) {
      X[i * (long)N + a + k].x = pos[i].x * hp; X[i * (long)N + a + k].y = pos[i].y * hp;
      X[i * (long)N + N - a - k].x = neg[i].x * hp; X[i * (long)N + N - a - k].y = neg[i].y * hp;
    }
  }
}

/* H[d, 2 n, K]: rows 0 .. n-1 are G(+k) sqrt(w), rows n .. 2n-1 conj(G(-k)) sqrt(w). */
KERNEL lean_gram(int N, int K, int k0, int n, int ndet, const cplx *G, const double *root_w, cplx *H) {
  LOOP(e, (long)ndet * n * K) {
    const int k = e % K, i = (e / K) % n, d = e / ((long)K * n);
    const double w = root_w[d * (long)K + k];
    const cplx p = G[i * (long)N + k0 + k], q = G[i * (long)N + N - k0 - k];
    cplx *h = H + (long)d * 2 * n * K + k;
    h[i * (long)K].x = p.x * w; h[i * (long)K].y = p.y * w;
    h[(n + i) * (long)K].x = q.x * w; h[(n + i) * (long)K].y = -q.y * w;
  }
}

/* I[d, n, N] = G conj(d) w at the weighted bins of either sign; the caller has set it to zero. */
KERNEL lean_overlap(int N, int K, int k0, int n, int ndet, const cplx *G, const cplx *dw_pos, const cplx *dw_neg,
                    cplx *I) {
  LOOP(e, (long)ndet * n * K) {
    const int k = e % K, i = (e / K) % n, d = e / ((long)K * n);
    cplx *out = I + ((long)d * n + i) * N;
    out[k0 + k] = mul(G[i * (long)N + k0 + k], dw_pos[d * (long)K + k]);
    out[N - k0 - k] = mul(G[i * (long)N + N - k0 - k], dw_neg[d * (long)K + k]);
  }
}

/* Q[d, o, t] = sum_i conj(D[o, i] F[d, i, (start[d] + t) mod N]), with F the forward transform of I. */
KERNEL lean_window(int N, int n, int nout, int nwin, int ndet, const int *start, const cplx *D, const cplx *F, cplx *Q) {
  LOOP(e, (long)ndet * nout * nwin) {
    const int t = e % nwin, o = (e / nwin) % nout, d = e / ((long)nwin * nout), at = (start[d] + t) % N;
    double x = 0.0, y = 0.0;
    for (int i = 0; i < n; ++i) {
      const cplx v = mul(D[o * n + i], F[((long)d * n + i) * N + at]);
      x += v.x; y -= v.y;
    }
    Q[e].x = x; Q[e].y = y;
  }
}
