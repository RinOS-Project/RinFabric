// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstring>
int main(){
 if(cuInit(0)!=CUDA_SUCCESS)return 77;
 CUcontext c=nullptr;if(cuCtxCreate_v2(&c,0,0)!=CUDA_SUCCESS)return 1;
 void* p=nullptr;auto rc=cuMemHostAlloc(&p,4096,0);
 if(rc==CUDA_ERROR_NOT_SUPPORTED){cuCtxDestroy(c);return 77;}
 if(rc!=CUDA_SUCCESS||!p)return 2;
 std::memset(p,42,4096);
 if(cuCtxDestroy(c)!=CUDA_ERROR_NOT_SUPPORTED)return 3;
 CUdeviceptr d=0;
 if(cuMemAlloc(&d,4096)!=CUDA_SUCCESS||cuMemcpyHtoD(d,p,4096)!=CUDA_SUCCESS)return 4;
 std::memset(p,0,4096);
 if(cuMemcpyDtoH(p,d,4096)!=CUDA_SUCCESS)return 5;
 for(unsigned i=0;i<4096;++i)if(static_cast<unsigned char*>(p)[i]!=42)return 6;
 if(cuMemFreeHost(static_cast<unsigned char*>(p)+1)!=CUDA_ERROR_INVALID_VALUE||cuMemFreeHost(p)!=CUDA_SUCCESS||cuMemFree(d)!=CUDA_SUCCESS||cuCtxDestroy(c)!=CUDA_SUCCESS)return 7;
 return 0;
}
