// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
int main(){
 if(!std::getenv("RINFABRIC_ENDPOINTS"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int count=0;if(cuDeviceGetCount(&count)!=CUDA_SUCCESS||count<2)return 2;
 CUcontext a=nullptr,b=nullptr;CUdevice dev=-1;CUdeviceptr p=0,q=0;
 if(cuDevicePrimaryCtxRetain(&a,0)!=CUDA_SUCCESS||cuDevicePrimaryCtxRetain(&b,1)!=CUDA_SUCCESS||a==b)return 3;
 if(cuCtxSetCurrent(a)!=CUDA_SUCCESS||cuCtxGetDevice(&dev)!=CUDA_SUCCESS||dev!=0||cuMemAlloc(&p,64)!=CUDA_SUCCESS)return 4;
 if(cuCtxSetCurrent(b)!=CUDA_SUCCESS||cuCtxGetDevice(&dev)!=CUDA_SUCCESS||dev!=1||cuMemAlloc(&q,64)!=CUDA_SUCCESS||p==q)return 5;
 if(cuMemFree(p)==CUDA_SUCCESS||cuMemFree(q)!=CUDA_SUCCESS)return 6;
 if(cuDevicePrimaryCtxRelease(1)!=CUDA_SUCCESS||cuCtxSetCurrent(a)!=CUDA_SUCCESS||cuMemFree(p)!=CUDA_SUCCESS)return 7;
 if(cuDevicePrimaryCtxRelease(0)!=CUDA_SUCCESS)return 8;
 return 0;
}
