// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <atomic>
#include <barrier>
#include <thread>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <cstdlib>
int main(){
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int count=0;if(cuDeviceGetCount(&count)!=CUDA_SUCCESS||count<2)return 77;
 CUcontext a=nullptr,b=nullptr;
 if(cuCtxCreate_v2(&a,0,0)!=CUDA_SUCCESS||cuCtxCreate_v2(&b,0,count-1)!=CUDA_SUCCESS)return 2;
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
 struct Work{CUcontext ctx;CUmodule mod=nullptr;CUfunction fn=nullptr;CUdeviceptr ptr=0;};
 Work x{a},y{b};
  std::atomic<bool> ok{true};std::barrier start(2);
 auto run=[&](Work& w,std::uint32_t value){
   auto rc=cuCtxSetCurrent(w.ctx);start.arrive_and_wait();
   if(rc!=CUDA_SUCCESS){ok=false;return;}
   if(cuMemAlloc(&w.ptr,4)!=CUDA_SUCCESS){ok=false;return;}
   for(unsigned i=0;i<8;++i){
     if(cuModuleLoadData(&w.mod,ptx)!=CUDA_SUCCESS||cuModuleGetFunction(&w.fn,w.mod,"store")!=CUDA_SUCCESS){ok=false;break;}
     CUstream stream=nullptr;CUevent event=nullptr;std::uint32_t output=0;
     ++value;void* params[]={&w.ptr,&value};
     if(cuStreamCreate(&stream,CU_STREAM_DEFAULT)!=CUDA_SUCCESS||
        cuEventCreate(&event,CU_EVENT_DISABLE_TIMING)!=CUDA_SUCCESS||
        cuLaunchKernel(w.fn,1,1,1,1,1,1,0,stream,params,nullptr)!=CUDA_SUCCESS){ok=false;break;}
     if(std::getenv("RINFABRIC_HOST_ASYNC_KERNEL")){
       // Queue independent argument snapshots on the same stream. The
       // final scalar is modified immediately after the API returns.
       for(unsigned j=0;j<17;++j){
         ++value;
         if(cuLaunchKernel(w.fn,1,1,1,1,1,1,0,stream,params,nullptr)!=CUDA_SUCCESS){ok=false;break;}
       }
       if(!ok)break;
     }
     auto expected=value;++value;
     if(std::getenv("RINFABRIC_HOST_ASYNC_EVENTS")){
       CUstream consumer=nullptr;CUevent done=nullptr;
       if(cuStreamCreate(&consumer,CU_STREAM_DEFAULT)!=CUDA_SUCCESS||
          cuEventCreate(&done,CU_EVENT_DISABLE_TIMING)!=CUDA_SUCCESS||
          cuEventRecord(event,stream)!=CUDA_SUCCESS||
          cuStreamWaitEvent(consumer,event,0)!=CUDA_SUCCESS||
          cuLaunchKernel(w.fn,1,1,1,1,1,1,0,consumer,params,nullptr)!=CUDA_SUCCESS||
          cuEventRecord(event,consumer)!=CUDA_SUCCESS||
          cuStreamWaitEvent(stream,event,0)!=CUDA_SUCCESS||
          cuEventRecord(done,stream)!=CUDA_SUCCESS||cuEventSynchronize(done)!=CUDA_SUCCESS||
          cuEventDestroy(done)!=CUDA_SUCCESS||cuStreamDestroy(consumer)!=CUDA_SUCCESS){ok=false;break;}
       expected=value;++value;
     }
     if(cuEventRecord(event,stream)!=CUDA_SUCCESS||cuEventSynchronize(event)!=CUDA_SUCCESS||
        cuMemcpyDtoH(&output,w.ptr,4)!=CUDA_SUCCESS||output!=expected||
        cuEventDestroy(event)!=CUDA_SUCCESS||cuStreamDestroy(stream)!=CUDA_SUCCESS||cuModuleUnload(w.mod)!=CUDA_SUCCESS){ok=false;break;}
     if(cuLaunchKernel(w.fn,1,1,1,1,1,1,0,nullptr,params,nullptr)!=CUDA_ERROR_INVALID_HANDLE){ok=false;break;}
     w.mod=nullptr;w.fn=nullptr;
   }
   if(w.mod&&cuModuleUnload(w.mod)!=CUDA_SUCCESS)ok=false;
   if(cuMemFree(w.ptr)!=CUDA_SUCCESS||cuCtxSetCurrent(nullptr)!=CUDA_SUCCESS)ok=false;
 };
 std::thread t(run,std::ref(x),100),u(run,std::ref(y),200);t.join();u.join();
 for(auto w:{&x,&y}){
   if(cuCtxDestroy(w->ctx)!=CUDA_SUCCESS)return 4;
 }
 return ok?0:5;
}
