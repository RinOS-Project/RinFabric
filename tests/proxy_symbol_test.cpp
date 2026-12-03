// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#undef cuGetProcAddress
extern "C" CUresult CUDAAPI cuGetProcAddress(const char*,void**,int,cuuint64_t);
int main(){
  void* p=nullptr;
  if(cuGetProcAddress("cuMemAlloc",&p,3020,0)!=CUDA_SUCCESS||!p)return 1;
  if(cuGetProcAddress("cuMemAlloc",&p,2000,0)==CUDA_SUCCESS||p)return 2;
  if(cuGetProcAddress("cuCtxCreate",&p,12000,0)==CUDA_SUCCESS||p)return 3;
  if(cuGetProcAddress("cuStreamCreate",&p,12000,2)==CUDA_SUCCESS||p)return 4;
  if(cuGetProcAddress("not_a_cuda_symbol",&p,12000,0)==CUDA_SUCCESS||p)return 5;
  if(cuGetProcAddress("cuDeviceCanAccessPeer",&p,4000,0)!=CUDA_SUCCESS||!p)return 6;
  if(cuGetProcAddress("cuDeviceGetP2PAttribute",&p,8000,0)!=CUDA_SUCCESS||!p)return 7;
  if(cuGetProcAddress("cuCtxEnablePeerAccess",&p,4000,0)!=CUDA_SUCCESS||!p)return 8;
  if(cuGetProcAddress("cuCtxDisablePeerAccess",&p,4000,0)!=CUDA_SUCCESS||!p)return 9;
  if(cuGetProcAddress("cuDeviceCanAccessPeer",&p,3020,0)==CUDA_SUCCESS||p)return 10;
  if(cuGetProcAddress("cuMemcpyHtoDAsync",&p,3020,0)!=CUDA_SUCCESS||!p)return 11;
  if(cuGetProcAddress("cuMemcpyDtoHAsync",&p,3020,0)!=CUDA_SUCCESS||!p)return 12;
  if(cuGetProcAddress("cuMemcpyDtoDAsync",&p,3020,0)!=CUDA_SUCCESS||!p)return 13;
  if(cuGetProcAddress("cuStreamQuery",&p,2000,0)!=CUDA_SUCCESS||!p)return 14;
  if(cuGetProcAddress("cuEventQuery",&p,2000,0)!=CUDA_SUCCESS||!p)return 15;
  return 0;
}
