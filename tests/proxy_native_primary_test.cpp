// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
int main(){
 if(!std::getenv("RINFABRIC_EXPERIMENTAL_HYBRID"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 CUcontext a=nullptr,b=nullptr,before=nullptr,after=nullptr;
 if(cuCtxGetCurrent(&before)!=CUDA_SUCCESS)return 2;
 if(cuDevicePrimaryCtxRetain(&a,0)!=CUDA_SUCCESS||cuDevicePrimaryCtxRetain(&b,0)!=CUDA_SUCCESS||!a||a!=b)return 3;
 if(cuCtxGetCurrent(&after)!=CUDA_SUCCESS||after!=before)return 4;
 if(cuCtxDestroy(a)==CUDA_SUCCESS||cuCtxSetCurrent(a)!=CUDA_SUCCESS)return 5;
 unsigned int flags=0;int active=0;
 if(cuDevicePrimaryCtxGetState(0,&flags,&active)!=CUDA_SUCCESS||!active)return 6;
 CUdeviceptr p=0;if(cuMemAlloc(&p,64)!=CUDA_SUCCESS)return 7;
 if(cuDevicePrimaryCtxReset(0)!=CUDA_ERROR_NOT_SUPPORTED)return 8;
 if(cuDevicePrimaryCtxRelease(0)!=CUDA_SUCCESS||cuMemFree(p)!=CUDA_SUCCESS)return 9;
 if(cuDevicePrimaryCtxRelease(0)!=CUDA_SUCCESS||cuCtxSetCurrent(a)==CUDA_SUCCESS)return 10;
 return 0;
}
