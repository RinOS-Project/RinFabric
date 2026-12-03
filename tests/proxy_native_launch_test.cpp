// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
#include <cstdint>
#include <initializer_list>
int main(){
 if(!std::getenv("RINFABRIC_EXPERIMENTAL_HYBRID"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int n=0;if(cuDeviceGetCount(&n)!=CUDA_SUCCESS||n<2)return 2;
 CUcontext local=nullptr,remote=nullptr;CUdeviceptr a=0,b=0;CUmodule module=nullptr;CUfunction fn=nullptr;CUstream stream=nullptr;
 const char ptx[]=R"(.version 6.0
.target sm_50
.address_size 64
.visible .entry store(.param .u64 .ptr .global .align 4 dest, .param .u32 value) {
.reg .b64 %rd;
.reg .b32 %r;
ld.param.u64 %rd,[dest];
ld.param.u32 %r,[value];
st.global.u32 [%rd],%r;
ret;
}
)";
 if(cuCtxCreate_v2(&local,0,0)!=CUDA_SUCCESS||cuMemAlloc(&a,4)!=CUDA_SUCCESS||cuStreamCreate(&stream,CU_STREAM_DEFAULT)!=CUDA_SUCCESS||cuModuleLoadData(&module,ptx)!=CUDA_SUCCESS||cuModuleGetFunction(&fn,module,"store")!=CUDA_SUCCESS)return 3;
 if(cuCtxCreate_v2(&remote,0,n-1)!=CUDA_SUCCESS||cuMemAlloc(&b,4)!=CUDA_SUCCESS||cuCtxSetCurrent(local)!=CUDA_SUCCESS)return 4;
 std::uint32_t value=42,output=0;void* bad[]={&b,&value};void* params[]={&a,&value};
 if(cuLaunchKernel(fn,1,1,1,1,1,1,0,stream,bad,nullptr)!=CUDA_ERROR_INVALID_VALUE)return 5;
 if(cuLaunchKernel(fn,1,1,1,1,1,1,0,stream,params,nullptr)!=CUDA_SUCCESS||cuStreamSynchronize(stream)!=CUDA_SUCCESS||cuMemcpyDtoH(&output,a,4)!=CUDA_SUCCESS||output!=value)return 6;
 for(CUstream def:{static_cast<CUstream>(nullptr),CU_STREAM_LEGACY,CU_STREAM_PER_THREAD}){
   ++value;output=0;
   if(cuLaunchKernel(fn,1,1,1,1,1,1,0,def,params,nullptr)!=CUDA_SUCCESS||cuStreamSynchronize(def)!=CUDA_SUCCESS||cuMemcpyDtoH(&output,a,4)!=CUDA_SUCCESS||output!=value)return 9;
 }
 if(cuModuleUnload(module)!=CUDA_SUCCESS||cuStreamDestroy(stream)!=CUDA_SUCCESS||cuMemFree(a)!=CUDA_SUCCESS||cuCtxDestroy(local)!=CUDA_SUCCESS)return 7;
 if(cuCtxSetCurrent(remote)!=CUDA_SUCCESS||cuMemFree(b)!=CUDA_SUCCESS||cuCtxDestroy(remote)!=CUDA_SUCCESS)return 8;
 return 0;
}
