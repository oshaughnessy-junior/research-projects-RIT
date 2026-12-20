"""Batched dense XPNR reconstruction from variable-length worker packets."""

import numpy as np
import cupy as cp
from device import LMS, _column

# One block per angle series. Each spline solve uses the Thomas recurrence.
# Store second derivatives / 2. The fourth input series is a reference only.
src = r"""
__device__ void spline(const double *x,const double *y,double *z,double *u,int n){
    z[0]=u[0]=z[n-1]=0;
    for(int i=1;i<n-1;i++){
        double a=x[i]-x[i-1], b=x[i+1]-x[i];
        double r=3*((y[i+1]-y[i])/b-(y[i]-y[i-1])/a);
        double d=2*(a+b)-a*u[i-1];
        u[i]=b/d;
        z[i]=(r-a*z[i-1])/d;
    }
    for(int i=n-2;i>0;i--)z[i]-=u[i]*z[i+1];
}
__device__ double value(const double *y,const double *z,double h,double d,bool deriv=false){
    double b=(y[1]-y[0])/h-h*(2*z[0]+z[1])/3;
    double g=(z[1]-z[0])/(3*h);
    return deriv? b+d*(2*z[0]+3*d*g): y[0]+d*(b+d*(z[0]+d*g));
}
extern "C" __global__ void prepare(const double *data,const int *meta,double *work){
    int j=blockIdx.x;
    const int *p=meta+6*j;
    const double *head=data+p[0], *x=head+7;
    int n=head[1];
    const double *a=x+n,*b=a+n;
    double *za=work+p[1],*zb=za+n,*zg=zb+n,*g=zg+n,*tmp=g+n;
    spline(x,a,za,tmp,n);
    spline(x,b,zb,tmp,n);
    g[0]=0;
    const int weights[]={7,32,12,32,7};
    for(int i=0;i<n-1;i++){
        double h=x[i+1]-x[i], sum=0;
        for(int k=0;k<5;k++){
            double d=h*(k*.25);
            sum-=weights[k]*value(a+i,za+i,h,d,true)*cos(value(b+i,zb+i,h,d));
        }
        g[i+1]=g[i]+sum*h/90;
    }
    spline(x,g,zg,tmp,n);
}
extern "C" __global__ void ratio(const double *data,const int *meta,double *work,int first){
    if(blockIdx.y && meta[54*blockIdx.x]==meta[54*blockIdx.x+6])return;
    const int *p=meta+6*(9*blockIdx.x+blockIdx.y);
    const double *head=data+p[0], *q=data+p[3];
    int n=head[0];
    double *vout=work+p[2];
    double eta=q[4],delta=q[5],theta=q[6],chi=q[7];
    double fit=18.0387+15.4509*eta+55.1140*theta-203.6290*eta*theta;
    for(int i=threadIdx.x;i<n;i+=blockDim.x){
        double v=cbrt(3.141592653589793*fmin((i+first)*head[2]*20/first,head[3]));
        double num=21*v*v*(1+delta)*chi*sin(theta);
        double den=2*(42+84*3.141592653589793*v*v*v+v*v*(55*eta-107)
                      -28*v*v*v*(1+delta-eta)*chi*cos(theta));
        vout[i]=num/den*(1+fit*v*v*v*v*v);
    }
    __syncthreads();
    // The updated center enters subsequent windows.
    if(threadIdx.x==0){
        double sum=0;
        for(int i=0;i<81;i++)sum+=vout[i];
        for(int i=0;i<n-81;i++){
            double next=sum/81;
            sum+=next-vout[i+40]+vout[i+81]-vout[i];
            vout[i+40]=next;
        }
    }
}
__device__ double2 mul(double2 a,double2 b){
    return make_double2(a.x*b.x-a.y*b.y,a.x*b.y+a.y*b.x);
}
__device__ double2 cis(double x){return make_double2(cos(x),sin(x));}
__device__ double3 mapped_angles(const double *head,const double *map,const double *za,
    double mf,int k,bool quad){
    int nk=head[1];
    const double *x=head+7,*zb=za+nk,*zg=zb+nk,*g=zg+nk;
    double rd=head[3];
    double lo=map[0],hi=map[1],shift=map[2]-rd;
    double f=2*mf/k;
    if(!quad && !head[6] && mf>lo)
        f=mf>hi?mf-shift:2*lo/k+(mf-lo)*(hi-shift-2*lo/k)/(hi-lo);
    f/=head[2];
    if(f<x[0] || f>x[nk-1])return make_double3(nan(""),nan(""),nan(""));
    int left=0,right=nk-1;
    while(right-left>1){
        int midx=(left+right)/2;
        if(x[midx]<f)left=midx;else right=midx;
    }
    double h=x[left+1]-x[left], d=f-x[left];
    double al=value(x+nk+left,za+left,h,d)-head[4];
    double be=value(x+2*nk+left,zb+left,h,d);
    double ga=value(g+left,zg+left,h,d)+head[5];
    return make_double3(al,be,ga);
}
// One mapped table per coprecessing harmonic. Euler angles are unwrapped.
// Keep both map junctions, band edges and the last partial interval dense.
__device__ int spacing(int i,int first,int n,const double *head,const double *map){
    int t=first/20, f=first+i;
    double scale=t/head[2];
    if(i<12 || n-i<=12 || abs(f-48*t)<=12 || abs(f-128*t)<=12 ||
       fabs(f-map[0]*scale)<=12 || fabs(f-map[1]*scale)<=12)return 1;
    return f<48*t?1:(f<128*t?2:4);
}
extern "C" __global__ void sample_angles(const double *data,const int *meta,
    const double *work,int first,int mid,double3 *angles,int sparse){
    int i=blockIdx.x*blockDim.x+threadIdx.x, id=blockIdx.y,pt=blockIdx.z;
    int l=id<2?2:(id<4?3:4), k=id<2?id+1:id;
    const int *p=meta+6*(pt*9+(l==2?0:(l==3?2:5)));
    const double *head=data+p[0];
    int n=head[0];
    if(i>=n)return;
    const double *map=data+p[5+k-l];
    if(sparse && i%spacing(i,first,n,head,map))return;
    const double *za=work+p[1];
    double mf=(first+i)*(head[2]*(20./first));
    bool quad=l==2 && k==2;
    double3 *dest=angles+(pt*5+id)*mid+i;
    *dest=mapped_angles(head,map,za,mf,k,quad);
}
__device__ double cubic4(double a,double b,double c,double d,double r){
    return b+r*((-2*a-3*b+6*c-d)/6+r*((a-2*b+c)/2+r*(-a+3*b-3*c+d)/6));
}
__device__ double3 interpolate(const double3 *table,int i,int step){
    int rem=i%step;
    if(!rem)return table[i];
    int j=i-rem;
    double3 a=table[j-step], b=table[j], c=table[j+step], d=table[j+2*step];
    double r=rem/(double)step;
    return make_double3(cubic4(a.x,b.x,c.x,d.x,r),cubic4(a.y,b.y,c.y,d.y,r),
                        cubic4(a.z,b.z,c.z,d.z,r));
}

extern "C" __global__ void rotate(const double *data,const int *meta,const double *work,
    const int *rows,const double *weights,int first,int mid,double2 *out,int sym,const double3 *angles,int policy,const double *slab){
    int i=blockIdx.x*blockDim.x+threadIdx.x, r=blockIdx.y, pt=blockIdx.z;
    int l=rows[3*r],m=rows[3*r+1];
    const int *p=meta+6*(pt*9+rows[3*r+2]);
    const double *head=data+p[0],*x=head+7;
    int n=head[0],nk=head[1];
    if(i>=n)return;
    const double *za=work+p[1],*zb=za+nk,*zg=zb+nk,*g=zg+nk;
    double mf=(first+i)*(head[2]*(20./first)),rd=head[3];
    double2 pos={0,0},neg={0,0};
    for(int k=l==4?4:l-1;k<=l;k++){
        const double *map=data+p[5+k-l];
        bool quad=l==2 && k==2;
        double3 v;
        if(policy){
            int id=l==2?k-1:k;
            int step=policy==2?spacing(i,first,n,head,map):1;
            v=interpolate(angles+(pt*5+id)*mid,i,step);
        }else v=mapped_angles(head,map,za,mf,k,quad);
        double al=v.x,be=v.y,ga=v.z;
        double c=fabs(cos(be/2)),s=fabs(sin(be/2)),cp[9],sp[9];
        cp[0]=sp[0]=1;
        for(int a=1;a<=2*l;a++){cp[a]=cp[a-1]*c;sp[a]=sp[a-1]*s;}
        int slot=l==2?k-1:k;
        const double *seed=slab?slab+(pt*11+2*slot)*32768:map+3;
        double2 z={seed[2*i],seed[2*i+1]},corr={0,0};
        if(quad && !sym){
            const double *q=data+p[3];
            double phi=slab?slab[(pt*11+10)*32768+i]:q[8+i],alpha=q[8+(slab?0:n)+i];
            double angle=q[3]+(mf<.85*rd?phi/2+alpha+q[0]*mf+q[1]:phi+q[2]);
            double amp=hypot(z.x,z.y)*work[p[2]+i];
            corr=make_double2(amp*cos(angle),amp*sin(angle));
        }
        for(int sign=0;sign<2;sign++){
            const double *w=weights+9*(2*(2*r+l-k)+sign);
            double col=0;
            for(int a=0;a<=2*l;a++)col+=w[a]*cp[2*l-a]*sp[a];
            double2 u=sign?make_double2(z.x-corr.x,corr.y-z.y):make_double2(z.x+corr.x,z.y+corr.y);
            double2 v=mul(u,cis((sign?-k:k)*ga-m*al));
            if(sign && l%2)col=-col;
            double2 &dest=sign?neg:pos;
            dest.x+=col*v.x;dest.y+=col*v.y;
        }
    }
    out+=(21*pt+r)*2*mid+mid;
    out[first+i]=pos;
    out[-first-i]=neg;
}
"""

mod = cp.RawModule(code=src, options=("--fmad=false",))
rows = []
weights = np.zeros((21, 2, 2, 9))
for r, (l, m) in enumerate(LMS):
    rows.append((l, m, {2: 0, 3: 2, 4: 5}[l] + max(abs(m), 1) - 1))
    for k in range(4 if l == 4 else l - 1, l + 1):
        for j, key in enumerate((-k, k)):
            weights[r, l - k, j] = _column(l, m, key, np.ones(9), np.eye(9))


def twist(
    packets, t, *, both=False, policy="original", stats=None, worker=None, opening=None
):
    if worker is not None and (
        not worker.current
        or len(worker.current) != len(packets)
        or any(a is not b for a, b in zip(worker.current, packets))
    ):
        raise ValueError("stale or reordered seed slots")
    if worker is not None and any(df * t != 1 for df in worker.grids):
        raise ValueError("resident seed grid mismatch")
    ptr = 0 if worker is None else worker.pointer
    if worker is not None and (not ptr or policy == "original"):
        raise ValueError("need live resident worker and compact packets")
    mode = ("original", "shared", "banded").index(policy)
    if t not in (8, 16) or not 1 <= len(packets) <= 32:
        raise ValueError("unsupported batch or grid")
    first, mid = 20 * t, 2048 * t
    meta = []
    unique = []
    samples = 0
    offset = scratch = longest = 0
    for packet in packets:
        if packet.ndim != 1 or packet.dtype != np.float64:
            raise ValueError("invalid packet")
        pos = 0
        tables = {}
        for l in (2, 3, 4):
            for _ in range(1 if mode else l):
                n, nk = map(int, packet[pos : pos + 2])
                if not (81 < n <= mid - first and 4 <= nk <= 1000000):
                    raise ValueError("bad packet dimensions")
                longest = max(longest, n)
                key = packet[pos + 7 : pos + 7 + 3 * nk].tobytes() if mode else None
                fresh = not mode or key not in tables
                if fresh:
                    tables[key] = scratch
                    scratch += 5 * nk
                rec = [offset + pos, tables[key], scratch, 0, 0, 0]
                pos += 7 + 4 * nk
                samples += n * (1 if l == 4 else 2)
                for k in range(4 if l == 4 else l - 1, l + 1):
                    if l == k == 2:
                        rec[3] = offset + pos
                        pos += 8 + (n if ptr else 2 * n)
                        scratch += n
                    elif (
                        not packet[rec[0] - offset + 6]
                        and packet[pos] >= packet[pos + 1]
                    ):
                        raise ValueError("degenerate PNR map")
                    rec[5 + k - l] = offset + pos
                    pos += 3 + (0 if ptr else 2 * n)
                if fresh:
                    unique.append(rec)
                meta.extend([rec] * (l if mode else 1))
        if pos != packet.size:
            raise ValueError("packet length mismatch")
        offset += pos
    count = len(packets)
    data = cp.asarray(np.concatenate(packets))
    index = cp.asarray(meta, dtype=cp.int32)
    work = cp.empty(scratch, dtype=cp.float64)
    args = (data, index, work)
    if stats is not None:
        stats.update(tables=len(unique), samples=samples)
    mod.get_function("prepare")(
        (len(unique),), (1,), (data, cp.asarray(unique, dtype=cp.int32), work)
    )
    angles = cp.empty((count, 5, mid, 3) if mode else (1,), dtype=cp.float64)
    if mode:
        if stats is not None:
            angles.fill(cp.nan)
        mod.get_function("sample_angles")(
            ((longest + 127) // 128, 5, count),
            (128,),
            (*args, np.int32(first), np.int32(mid), angles, np.int32(mode == 2)),
        )
    if opening is not None:
        if not mode or opening.shape != (count,):
            raise ValueError("need one opening per mapped binary")
        # (2,2) is slot one. Bin zero is the 20 Hz reference in this fixture.
        opening[:] = angles[:, 1, 0, 1]
    if mode and stats is not None:
        stats["evaluated"] = int(cp.isfinite(angles[..., 0]).sum())
    mod.get_function("ratio")((count, 2), (128,), (*args, np.int32(first)))
    args = (
        *args,
        cp.asarray(rows, dtype=cp.int32),
        cp.asarray(weights),
        np.int32(first),
        np.int32(mid),
    )

    def run(sym):
        out = cp.zeros((count, 21, 2 * mid), dtype=cp.complex128)
        mod.get_function("rotate")(
            ((longest + 127) // 128, 21, count),
            (128,),
            (*args, out, np.int32(sym), angles, np.int32(mode), np.uint64(ptr)),
        )
        if not bool(cp.isfinite(out).all()):
            raise ValueError("nonfinite output or outside angle grid")
        return out

    return (run(False), run(True)) if both else run(False)
