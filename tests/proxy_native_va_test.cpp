// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
#include <cstdint>
// Manual integration: real VMM driver and authenticated remote server.
int main(){
 if(!std::getenv("RINFABRIC_NATIVE_VA_BYTES")||(!std::getenv("RINFABRIC_HOST")&&!std::getenv("RINFABRIC_ENDPOINTS")))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 CUcontext ctx=nullptr;
 if(cuCtxCreate_v2(&ctx,0,0)!=CUDA_SUCCESS)return 2;
 CUdeviceptr a=0,b=0;
 if(cuMemAlloc(&a,64)!=CUDA_SUCCESS||cuMemFree(a)!=CUDA_SUCCESS||cuMemAlloc(&b,64)!=CUDA_SUCCESS||a==b)return 3;
 if(cuMemFree(a)==CUDA_SUCCESS||cuMemFree(b)!=CUDA_SUCCESS)return 4;
 return cuCtxDestroy(ctx)==CUDA_SUCCESS?0:5;
}
