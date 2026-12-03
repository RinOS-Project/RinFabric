// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
int main(){
 if(!std::getenv("RINFABRIC_EXPERIMENTAL_HYBRID"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int count=0;if(cuDeviceGetCount(&count)!=CUDA_SUCCESS||count<2)return 2;
 CUcontext local=nullptr,remote=nullptr;
 CUstream a=nullptr,b=nullptr;CUevent e=nullptr;
 if(cuCtxCreate_v2(&local,0,0)!=CUDA_SUCCESS||cuStreamCreate(&a,CU_STREAM_DEFAULT)!=CUDA_SUCCESS||cuStreamCreate(&b,CU_STREAM_DEFAULT)!=CUDA_SUCCESS||cuEventCreate(&e,CU_EVENT_DISABLE_TIMING)!=CUDA_SUCCESS)return 3;
 if(cuEventRecord(e,a)!=CUDA_SUCCESS||cuStreamWaitEvent(b,e,0)!=CUDA_SUCCESS||cuEventSynchronize(e)!=CUDA_SUCCESS||cuStreamSynchronize(b)!=CUDA_SUCCESS||cuCtxSynchronize()!=CUDA_SUCCESS)return 4;
 if(cuCtxCreate_v2(&remote,0,count-1)!=CUDA_SUCCESS)return 5;
 if(cuStreamSynchronize(a)==CUDA_SUCCESS||cuEventDestroy(e)==CUDA_SUCCESS)return 6;
 if(cuCtxSetCurrent(local)!=CUDA_SUCCESS||cuEventDestroy(e)!=CUDA_SUCCESS||cuStreamDestroy(a)!=CUDA_SUCCESS||cuStreamDestroy(b)!=CUDA_SUCCESS)return 7;
 if(cuStreamSynchronize(a)==CUDA_SUCCESS||cuEventSynchronize(e)==CUDA_SUCCESS)return 8;
 if(cuCtxDestroy(local)!=CUDA_SUCCESS||cuCtxDestroy(remote)!=CUDA_SUCCESS)return 9;
 return 0;
}
