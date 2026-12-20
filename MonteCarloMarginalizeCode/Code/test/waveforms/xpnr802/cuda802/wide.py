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
    int j=blockIdx.x*2+blockIdx.y;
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
extern "C" __global__ void rotate(const double *data,const int *meta,const double *work,
    const int *rows,const double *weights,int first,int mid,double2 *out,int sym){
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
        double lo=map[0],hi=map[1],shift=map[2]-rd;
        double f=2*mf/k;
        if(!quad && !head[6] && mf>lo)
            f=mf>hi?mf-shift:2*lo/k+(mf-lo)*(hi-shift-2*lo/k)/(hi-lo);
        f/=head[2];
        if(f<x[0] || f>x[nk-1]){pos.x=nan("");break;}
        int left=0,right=nk-1;
        while(right-left>1){
            int midx=(left+right)/2;
            if(x[midx]<f)left=midx;else right=midx;
        }
        double h=x[left+1]-x[left], d=f-x[left];
        double al=value(x+nk+left,za+left,h,d)-head[4];
        double be=value(x+2*nk+left,zb+left,h,d);
        double ga=value(g+left,zg+left,h,d)+head[5];
        double c=fabs(cos(be/2)),s=fabs(sin(be/2)),cp[9],sp[9];
        cp[0]=sp[0]=1;
        for(int a=1;a<=2*l;a++){cp[a]=cp[a-1]*c;sp[a]=sp[a-1]*s;}
        double2 z={map[3+2*i],map[4+2*i]},corr={0,0};
        if(quad && !sym){
            const double *q=data+p[3];
            double phi=q[8+i],alpha=q[8+n+i];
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


def twist(packets, t, *, both=False):
    if t not in (8, 16) or not 1 <= len(packets) <= 32:
        raise ValueError("unsupported batch or grid")
    first, mid = 20 * t, 2048 * t
    meta = []
    offset = scratch = longest = 0
    for packet in packets:
        if packet.ndim != 1 or packet.dtype != np.float64:
            raise ValueError("invalid packet")
        pos = 0
        for l in (2, 3, 4):
            for _ in range(l):
                n, nk = map(int, packet[pos : pos + 2])
                if not (81 < n <= mid - first and 4 <= nk <= 1000000):
                    raise ValueError("bad packet dimensions")
                longest = max(longest, n)
                rec = [offset + pos, scratch, scratch + 5 * nk, 0, 0, 0]
                pos += 7 + 4 * nk
                scratch += 5 * nk
                for k in range(4 if l == 4 else l - 1, l + 1):
                    if l == k == 2:
                        rec[3] = offset + pos
                        pos += 8 + 2 * n
                        scratch += n
                    elif (
                        not packet[rec[0] - offset + 6]
                        and packet[pos] >= packet[pos + 1]
                    ):
                        raise ValueError("degenerate PNR map")
                    rec[5 + k - l] = offset + pos
                    pos += 3 + 2 * n
                meta.append(rec)
        if pos != packet.size:
            raise ValueError("packet length mismatch")
        offset += pos
    count = len(packets)
    data = cp.asarray(np.concatenate(packets))
    index = cp.asarray(meta, dtype=cp.int32)
    work = cp.empty(scratch, dtype=cp.float64)
    args = (data, index, work)
    mod.get_function("prepare")((len(meta),), (1,), args)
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
            ((longest + 127) // 128, 21, count), (128,), (*args, out, np.int32(sym))
        )
        if not bool(cp.isfinite(out).all()):
            raise ValueError("nonfinite output or outside angle grid")
        return out

    return (run(False), run(True)) if both else run(False)
