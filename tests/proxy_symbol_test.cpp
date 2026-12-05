// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdint>
#include <rinfabric/proxy_collective.h>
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
  // GPU-free bridge ABI validation: output is cleared on all failures.
  uint64_t job=123;
  RinFabricDistributedGroupOpV1 op{};
  if(rinfabricDistributedGroupEnqueueV1(0,nullptr,1,100,&job)!=CUDA_ERROR_INVALID_VALUE||job)return 16;
  job=123;
  if(rinfabricDistributedGroupEnqueueV1(0,&op,17,100,&job)!=CUDA_ERROR_INVALID_VALUE||job)return 17;
  for(std::uintptr_t token=0;token<=2;++token){
    op.stream=reinterpret_cast<CUstream>(token);job=123;
    if(rinfabricDistributedGroupEnqueueV1(0,&op,1,100,&job)!=CUDA_ERROR_INVALID_HANDLE||job)return 18;
  }
  job=123;
  if(rinfabricDistributedCloseEnqueueV1(0,0,&job)!=CUDA_ERROR_INVALID_VALUE||job)return 19;
  job=123;
  if(rinfabricDistributedCloseEnqueueV1(0,100,&job)!=CUDA_ERROR_INVALID_HANDLE||job)return 20;
  if(rinfabricDistributedCloseEnqueueV1(0,100,nullptr)!=CUDA_ERROR_INVALID_VALUE)return 21;
  if(rinfabricDistributedCancelV1(0)!=CUDA_ERROR_INVALID_HANDLE)return 22;
  if(rinfabricDistributedCancelV1(UINT64_MAX)!=CUDA_ERROR_INVALID_HANDLE)return 23;
  if(rinfabricDistributedConnectCancelV1(0)!=CUDA_ERROR_INVALID_HANDLE)return 24;
  std::uintptr_t registration=123;
  if(rinfabricDistributedRegisterV1(0,0,1,&registration)!=CUDA_ERROR_INVALID_VALUE||registration)return 25;
  registration=123;
  if(rinfabricDistributedRegisterV1(0,1,1,&registration)!=CUDA_ERROR_INVALID_HANDLE||registration)return 26;
  if(rinfabricDistributedDeregisterV1(0,1)!=CUDA_ERROR_INVALID_HANDLE||
     rinfabricDistributedDeregisterAllV1(0)!=CUDA_ERROR_INVALID_HANDLE)return 27;
  return 0;
}
