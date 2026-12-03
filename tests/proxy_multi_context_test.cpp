// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
int main(){
 if(!std::getenv("RINFABRIC_HOST"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 CUcontext a=nullptr,b=nullptr,current=nullptr;
 if(cuCtxCreate(&a,0,0)!=CUDA_SUCCESS)return 2;
 CUdeviceptr p=0,q=0;CUstream stream=nullptr;
 if(cuMemAlloc(&p,64)!=CUDA_SUCCESS||cuStreamCreate(&stream,0)!=CUDA_SUCCESS)return 3;
 if(cuCtxCreate(&b,0,0)!=CUDA_SUCCESS||a==b)return 4;
 if(cuMemAlloc(&q,64)!=CUDA_SUCCESS||p==q)return 5;
 if(cuMemFree(p)==CUDA_SUCCESS||cuStreamSynchronize(stream)==CUDA_SUCCESS)return 6;
 if(cuCtxSetCurrent(a)!=CUDA_SUCCESS||cuMemFree(q)==CUDA_SUCCESS)return 7;
 if(cuStreamDestroy(stream)!=CUDA_SUCCESS||cuMemFree(p)!=CUDA_SUCCESS)return 8;
 if(cuCtxDestroy(a)!=CUDA_SUCCESS||cuCtxPushCurrent(a)==CUDA_SUCCESS)return 9;
 if(cuCtxSetCurrent(b)!=CUDA_SUCCESS||cuCtxGetCurrent(&current)!=CUDA_SUCCESS||current!=b)return 10;
 if(cuMemFree(q)!=CUDA_SUCCESS||cuCtxDestroy(b)!=CUDA_SUCCESS)return 11;
 return 0;
}
