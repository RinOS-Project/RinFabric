// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <array>
#include <atomic>
#include <thread>
#include <barrier>
#include <cstdlib>
#include <cstring>
int main(){
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int n=0;if(cuDeviceGetCount(&n)!=CUDA_SUCCESS||n<2)return 77;
 CUcontext a=nullptr,b=nullptr;
 if(cuCtxCreate_v2(&a,0,0)!=CUDA_SUCCESS||cuCtxCreate_v2(&b,0,n-1)!=CUDA_SUCCESS||cuCtxSetCurrent(nullptr)!=CUDA_SUCCESS)return 2;
 std::atomic<bool> ok{true};std::barrier start(2);
 auto run=[&](CUcontext ctx,unsigned char value){
   auto rc=cuCtxSetCurrent(ctx);start.arrive_and_wait();
   if(rc!=CUDA_SUCCESS){ok=false;return;}
   std::array<unsigned char,4096> input{},output{};input.fill(value);
   for(int i=0;i<16;++i){
     CUdeviceptr p=0,q=0;
     if(cuMemAlloc(&p,input.size())!=CUDA_SUCCESS||cuMemAlloc(&q,input.size())!=CUDA_SUCCESS||
        cuMemcpyHtoD(p,input.data(),input.size())!=CUDA_SUCCESS){ok=false;break;}
     if(std::getenv("RINFABRIC_HOST_ASYNC_D2D")){
       // Optional HtoD snapshot integration uses pinned source storage,
       // then queues dependent DtoD without an intervening public fence.
       if(std::getenv("RINFABRIC_HOST_ASYNC_H2D")){
         void* pinned=nullptr;
         if(cuMemAllocHost(&pinned,input.size())!=CUDA_SUCCESS){ok=false;break;}
         std::memcpy(pinned,input.data(),input.size());
         if(cuMemcpyHtoDAsync(p,pinned,input.size(),CU_STREAM_LEGACY)!=CUDA_SUCCESS||
            cuMemcpyDtoDAsync(q,p,input.size(),CU_STREAM_LEGACY)!=CUDA_SUCCESS||
            cuCtxSynchronize()!=CUDA_SUCCESS||cuMemFreeHost(pinned)!=CUDA_SUCCESS){ok=false;break;}
         if(cuMemcpyDtoH(output.data(),q,output.size())!=CUDA_SUCCESS||output!=input){ok=false;break;}
       }
       if(std::getenv("RINFABRIC_HOST_ASYNC_D2H")){
         void* pinned=nullptr;
         if(cuMemAllocHost(&pinned,input.size())!=CUDA_SUCCESS){ok=false;break;}
         std::memset(pinned,0,input.size());
         if(cuMemcpyDtoDAsync(q,p,input.size(),CU_STREAM_LEGACY)!=CUDA_SUCCESS||
            cuMemcpyDtoHAsync(pinned,q,input.size(),CU_STREAM_LEGACY)!=CUDA_SUCCESS||
            cuCtxSynchronize()!=CUDA_SUCCESS||std::memcmp(pinned,input.data(),input.size())!=0||
            cuMemFreeHost(pinned)!=CUDA_SUCCESS){ok=false;break;}
       }
       // Warm the emulated PTDS before admission, then alternate with the
       // legacy stream. Its blocking edges order the dependent copies.
       CUstream explicit_stream=nullptr;
       if(cuStreamCreate(&explicit_stream,CU_STREAM_DEFAULT)!=CUDA_SUCCESS||
          cuMemcpyDtoDAsync(q,p,input.size(),CU_STREAM_PER_THREAD)!=CUDA_SUCCESS||
          cuStreamSynchronize(CU_STREAM_PER_THREAD)!=CUDA_SUCCESS){ok=false;break;}
       for(int j=0;j<17;++j){
         auto stream=j%2?CU_STREAM_LEGACY:(j%4?explicit_stream:CU_STREAM_PER_THREAD);
         if(cuMemcpyDtoDAsync(j%2?p:q,j%2?q:p,input.size(),stream)!=CUDA_SUCCESS){ok=false;break;}
       }
       if(!ok||cuCtxSynchronize()!=CUDA_SUCCESS||cuStreamDestroy(explicit_stream)!=CUDA_SUCCESS){ok=false;break;}
     }else if(cuMemcpyDtoD(q,p,input.size())!=CUDA_SUCCESS){ok=false;break;}
     if(cuMemcpyDtoH(output.data(),q,output.size())!=CUDA_SUCCESS||output!=input||
        cuMemFree(p)!=CUDA_SUCCESS||cuMemFree(q)!=CUDA_SUCCESS){ok=false;break;}
   }
   if(cuCtxSynchronize()!=CUDA_SUCCESS||cuCtxSetCurrent(nullptr)!=CUDA_SUCCESS)ok=false;
 };
 std::thread x(run,a,17),y(run,b,43);x.join();y.join();
 if(cuCtxDestroy(b)!=CUDA_SUCCESS||cuCtxDestroy(a)!=CUDA_SUCCESS)return 3;
 return ok?0:4;
}
