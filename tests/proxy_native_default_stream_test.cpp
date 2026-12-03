// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
#include <initializer_list>
int main(){
 if(!std::getenv("RINFABRIC_EXPERIMENTAL_HYBRID"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int n=0;if(cuDeviceGetCount(&n)!=CUDA_SUCCESS||n<2)return 2;
 CUcontext local=nullptr,remote=nullptr;CUevent event=nullptr;
 if(cuCtxCreate_v2(&local,0,0)!=CUDA_SUCCESS||cuEventCreate(&event,CU_EVENT_DISABLE_TIMING)!=CUDA_SUCCESS)return 3;
 for(CUstream stream:{static_cast<CUstream>(nullptr),CU_STREAM_LEGACY,CU_STREAM_PER_THREAD}){
   if(cuEventRecord(event,stream)!=CUDA_SUCCESS||cuStreamWaitEvent(stream,event,0)!=CUDA_SUCCESS||cuStreamSynchronize(stream)!=CUDA_SUCCESS)return 4;
   if(cuStreamDestroy(stream)==CUDA_SUCCESS)return 5;
 }
 if(cuCtxCreate_v2(&remote,0,n-1)!=CUDA_SUCCESS)return 6;
 if(cuStreamSynchronize(nullptr)!=CUDA_ERROR_NOT_SUPPORTED||cuStreamSynchronize(CU_STREAM_LEGACY)!=CUDA_ERROR_NOT_SUPPORTED||cuStreamSynchronize(CU_STREAM_PER_THREAD)!=CUDA_ERROR_NOT_SUPPORTED)return 7;
 if(cuCtxSetCurrent(local)!=CUDA_SUCCESS||cuEventDestroy(event)!=CUDA_SUCCESS||cuCtxDestroy(local)!=CUDA_SUCCESS||cuCtxDestroy(remote)!=CUDA_SUCCESS)return 8;
 return 0;
}
