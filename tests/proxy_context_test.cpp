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
 // Nested End is not an execution/admission boundary. An empty
 // outer synchronous batch is still valid after inner async End.
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS)return 25;
 job=123;completed=123;
 if(rinfabricGroupEndAsyncV1(&job)!=CUDA_SUCCESS||job||
    rinfabricGroupEndV1(&completed)!=CUDA_SUCCESS||completed||
    rinfabricGroupEndV1(&completed)!=CUDA_SUCCESS||completed||
    rinfabricGroupAbortV1()!=CUDA_ERROR_INVALID_VALUE)return 26;
 for(unsigned i=0;i<8;++i)if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS)return 27;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_ERROR_INVALID_VALUE)return 28;
 for(unsigned i=0;i<8;++i)if(rinfabricGroupEndV1(&completed)!=CUDA_ERROR_INVALID_VALUE||completed)return 29;
 if(rinfabricGroupAbortV1()!=CUDA_ERROR_INVALID_VALUE)return 30;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupEndV1(nullptr)!=CUDA_ERROR_INVALID_VALUE||
    rinfabricGroupAbortV1()!=CUDA_ERROR_INVALID_VALUE)return 31;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupStartV1(0,1000)!=CUDA_ERROR_INVALID_HANDLE||
    rinfabricGroupEndV1(&completed)!=CUDA_ERROR_INVALID_VALUE)return 32;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricGroupAbortV1()!=CUDA_SUCCESS||
    rinfabricGroupAbortV1()!=CUDA_ERROR_INVALID_VALUE)return 33;
 // Staging depth is host-thread local.
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS)return 34;
 std::atomic<bool> isolated{false};
 std::thread independent([&]{
   size_t done=123;
   isolated=rinfabricGroupAbortV1()==CUDA_ERROR_INVALID_VALUE&&
     rinfabricGroupStartMultiV1(1000)==CUDA_SUCCESS&&
     rinfabricGroupEndV1(&done)==CUDA_SUCCESS&&!done;
 });
 independent.join();
 if(!isolated||rinfabricGroupEndV1(&completed)!=CUDA_SUCCESS||completed)return 35;
 // Distributed handles are independent of process-local communicators.
 uint8_t ticket[32]={1};
 RinFabricDistributedConfigV1 config{"127.0.0.1",1,"ca","cert","key","server",ticket};
 uint64_t distributed=123;
 if(rinfabricDistributedConnectV1(nullptr,0,1,&config,1000,&distributed)!=CUDA_ERROR_NOT_INITIALIZED||distributed)return 36;
 distributed=123;
 if(rinfabricDistributedConnectV1(nullptr,1,1,&config,1000,&distributed)!=CUDA_ERROR_INVALID_VALUE||distributed)return 37;
 RinFabricDistributedProgressV1 progress{123,1};
 if(rinfabricDistributedSubmitV1(0,RINFABRIC_ALLREDUCE_SUM_F32_V1,1,2,4,0,1000,&progress)!=CUDA_ERROR_INVALID_HANDLE||
    progress.completed_shard_bytes||progress.write_uncertain)return 38;
 if(rinfabricDistributedCloseV1(0,1000)!=CUDA_ERROR_INVALID_HANDLE||
    rinfabricDistributedAbortV1(0)!=CUDA_ERROR_INVALID_HANDLE)return 39;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricDistributedConnectV1(nullptr,0,1,&config,1000,&distributed)!=CUDA_ERROR_INVALID_VALUE||
    rinfabricGroupEndV1(&completed)!=CUDA_ERROR_INVALID_VALUE)return 40;
 job=123;
 if(rinfabricDistributedEnqueueV1(0,RINFABRIC_ALLREDUCE_SUM_F32_V1,1,2,4,0,nullptr,1000,&job)!=CUDA_ERROR_INVALID_HANDLE||job)return 41;
 job=123;
 if(rinfabricDistributedEnqueueV1(0,RINFABRIC_ALLREDUCE_SUM_F32_V1,1,2,4,0,nullptr,0,&job)!=CUDA_ERROR_INVALID_VALUE||job)return 42;
 progress={123,1};completion=CUDA_SUCCESS;
 if(rinfabricDistributedJobResultV1(0,&completion,&progress)!=CUDA_ERROR_INVALID_HANDLE||
    completion!=CUDA_SUCCESS||progress.completed_shard_bytes!=123||progress.write_uncertain!=1)return 43;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricDistributedEnqueueV1(0,RINFABRIC_ALLREDUCE_SUM_F32_V1,1,2,4,0,nullptr,1000,&job)!=CUDA_ERROR_INVALID_VALUE||job||
    rinfabricGroupEndV1(&completed)!=CUDA_ERROR_INVALID_VALUE)return 44;
 RinFabricDistributedPeerMessageV1 messages[2]={{RINFABRIC_SEND_V3,RINFABRIC_DIST_F32_V2,4,4,1},
   {RINFABRIC_RECV_V3,RINFABRIC_DIST_F32_V2,8,4,1}};
 CUstream streams[2]={nullptr,reinterpret_cast<CUstream>(3)};
 progress={123,1};
 if(rinfabricDistributedPeerBatchV2(0,messages,2,streams,1000,&progress)!=CUDA_ERROR_INVALID_HANDLE||
    progress.completed_shard_bytes||progress.write_uncertain)return 45;
 job=123;
 if(rinfabricDistributedPeerBatchEnqueueV2(0,messages,2,streams,1000,&job)!=CUDA_ERROR_INVALID_HANDLE||job)return 46;
 job=123;
 if(rinfabricDistributedPeerBatchEnqueueV2(0,messages,2,nullptr,1000,&job)!=CUDA_ERROR_INVALID_VALUE||job)return 47;
 progress={123,1};
 if(rinfabricDistributedPeerBatchV2(0,messages,17,streams,1000,&progress)!=CUDA_ERROR_INVALID_VALUE||
    progress.completed_shard_bytes||progress.write_uncertain)return 48;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricDistributedPeerBatchEnqueueV2(0,messages,2,streams,1000,&job)!=CUDA_ERROR_INVALID_VALUE||job||
    rinfabricGroupEndV1(&completed)!=CUDA_ERROR_INVALID_VALUE)return 49;
 job=123;
 if(rinfabricDistributedConnectEnqueueV1(nullptr,0,1,&config,1000,&job)!=CUDA_ERROR_NOT_INITIALIZED||job)return 50;
 job=123;
 if(rinfabricDistributedConnectEnqueueV1(nullptr,1,1,&config,1000,&job)!=CUDA_ERROR_INVALID_VALUE||job)return 51;
 completion=CUDA_SUCCESS;distributed=123;
 if(rinfabricDistributedConnectPollV1(0,&completion,&distributed)!=CUDA_ERROR_INVALID_HANDLE||
    completion!=CUDA_SUCCESS||distributed!=123)return 52;
 if(rinfabricDistributedConnectPollV1(0,nullptr,&distributed)!=CUDA_ERROR_INVALID_VALUE)return 53;
 if(rinfabricGroupStartMultiV1(1000)!=CUDA_SUCCESS||
    rinfabricDistributedConnectEnqueueV1(nullptr,0,1,&config,1000,&job)!=CUDA_ERROR_INVALID_VALUE||job||
    rinfabricGroupEndV1(&completed)!=CUDA_ERROR_INVALID_VALUE)return 54;
 std::atomic<int> failures{0};
 auto test=[&]{CUcontext local=nullptr;if(cuCtxGetCurrent(&local)!=CUDA_ERROR_NOT_INITIALIZED)++failures;if(cuCtxSetCurrent(nullptr)!=CUDA_ERROR_NOT_INITIALIZED)++failures;};
 std::thread a(test),b(test);a.join();b.join();
 return failures.load()?7:0;
}
