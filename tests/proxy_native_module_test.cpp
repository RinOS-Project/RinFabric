// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
int main(){
 if(!std::getenv("RINFABRIC_EXPERIMENTAL_HYBRID"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int n=0;if(cuDeviceGetCount(&n)!=CUDA_SUCCESS||n<2)return 2;
 CUcontext local=nullptr,remote=nullptr;
 CUmodule module=nullptr;CUfunction fn=nullptr;
 const char ptx[]=R"(.version 6.0
.target sm_50
.address_size 64
.visible .entry probe(.param .u32 value) { ret; }
)";
 if(cuCtxCreate_v2(&local,0,0)!=CUDA_SUCCESS||cuModuleLoadData(&module,ptx)!=CUDA_SUCCESS||cuModuleGetFunction(&fn,module,"probe")!=CUDA_SUCCESS)return 3;
 if(cuCtxCreate_v2(&remote,0,n-1)!=CUDA_SUCCESS)return 4;
 CUfunction other=nullptr;if(cuModuleGetFunction(&other,module,"probe")==CUDA_SUCCESS||cuModuleUnload(module)==CUDA_SUCCESS)return 5;
 if(cuCtxSetCurrent(local)!=CUDA_SUCCESS||cuModuleUnload(module)!=CUDA_SUCCESS)return 6;
 if(cuModuleGetFunction(&other,module,"probe")==CUDA_SUCCESS||cuModuleUnload(module)==CUDA_SUCCESS)return 7;
 if(cuCtxDestroy(local)!=CUDA_SUCCESS||cuCtxDestroy(remote)!=CUDA_SUCCESS)return 8;
 return 0;
}
