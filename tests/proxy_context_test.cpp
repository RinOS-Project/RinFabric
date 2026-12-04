// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <rinfabric/proxy_collective.h>
#include <thread>
#include <atomic>
// No server required: verify uninitialized calls fail without modifying outputs.
int main(){
 CUcontext c=nullptr;unsigned int flags=0;int active=0;
 if(cuDevicePrimaryCtxRetain(&c,0)!=CUDA_ERROR_NOT_INITIALIZED)return 1;
 if(cuDevicePrimaryCtxGetState(0,&flags,&active)!=CUDA_ERROR_NOT_INITIALIZED)return 2;
 if(cuCtxSetCurrent(nullptr)!=CUDA_ERROR_NOT_INITIALIZED)return 3;
 if(cuCtxPushCurrent(c)!=CUDA_ERROR_NOT_INITIALIZED)return 4;
 if(cuCtxPopCurrent(&c)!=CUDA_ERROR_NOT_INITIALIZED)return 5;
 if(cuDevicePrimaryCtxRelease(0)!=CUDA_ERROR_NOT_INITIALIZED)return 6;
 int capability=123;
 if(cuDeviceCanAccessPeer(&capability,0,1)!=CUDA_ERROR_NOT_INITIALIZED||capability!=123)return 8;
 if(cuDeviceGetP2PAttribute(&capability,CU_DEVICE_P2P_ATTRIBUTE_ACCESS_SUPPORTED,0,1)!=CUDA_ERROR_NOT_INITIALIZED||capability!=123)return 9;
 if(cuCtxEnablePeerAccess(nullptr,0)!=CUDA_ERROR_NOT_INITIALIZED)return 10;
 if(cuCtxDisablePeerAccess(nullptr)!=CUDA_ERROR_NOT_INITIALIZED)return 11;
 void* host=nullptr;
 if(cuMemHostAlloc(&host,4096,0)!=CUDA_ERROR_NOT_INITIALIZED||host)return 12;
 if(cuMemAllocHost(&host,4096)!=CUDA_ERROR_NOT_INITIALIZED||host)return 13;
 if(cuMemFreeHost(host)!=CUDA_ERROR_NOT_INITIALIZED)return 14;
 if(cuMemcpyHtoDAsync(0,nullptr,1,nullptr)!=CUDA_ERROR_INVALID_CONTEXT)return 15;
 if(cuMemcpyDtoHAsync(nullptr,0,1,nullptr)!=CUDA_ERROR_INVALID_CONTEXT)return 16;
 if(cuMemcpyDtoDAsync(0,0,1,nullptr)!=CUDA_ERROR_INVALID_CONTEXT)return 17;
 if(cuStreamQuery(nullptr)!=CUDA_ERROR_INVALID_CONTEXT)return 18;
 if(cuEventQuery(nullptr)!=CUDA_ERROR_INVALID_CONTEXT)return 19;
 uint64_t job=123;
 if(rinfabricGroupEndAsyncV1(&job)!=CUDA_ERROR_INVALID_VALUE||job)return 20;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS)return 21;
 job=123;
 if(rinfabricGroupEndAsyncV1(&job)!=CUDA_ERROR_INVALID_VALUE||job||
    rinfabricGroupAbortV1()!=CUDA_ERROR_INVALID_VALUE)return 22;
 size_t completed=123;CUresult completion=CUDA_SUCCESS;
 if(rinfabricCollectiveJobResultV1(0,&completion,&completed)!=CUDA_ERROR_INVALID_HANDLE||
    completed!=123||completion!=CUDA_SUCCESS)return 23;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupEndV1(&completed)!=CUDA_SUCCESS||completed)return 24;
 std::atomic<int> failures{0};
 auto test=[&]{CUcontext local=nullptr;if(cuCtxGetCurrent(&local)!=CUDA_ERROR_NOT_INITIALIZED)++failures;if(cuCtxSetCurrent(nullptr)!=CUDA_ERROR_NOT_INITIALIZED)++failures;};
 std::thread a(test),b(test);a.join();b.join();
 return failures.load()?7:0;
}
