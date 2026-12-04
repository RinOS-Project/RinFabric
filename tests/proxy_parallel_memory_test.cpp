// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <array>
#include <atomic>
#include <thread>
#include <barrier>
#include <cstdlib>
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
       // Consecutive commands depend on the preceding copy; a single fence
       // must cover all admitted requests, including across the 16-job cap.
       for(int j=0;j<17;++j){
         if(cuMemcpyDtoDAsync(j%2?p:q,j%2?q:p,input.size(),CU_STREAM_PER_THREAD)!=CUDA_SUCCESS){ok=false;break;}
       }
       if(!ok||cuStreamSynchronize(CU_STREAM_PER_THREAD)!=CUDA_SUCCESS){ok=false;break;}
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
