// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstring>
#include <cstdlib>
#include <chrono>
#include <thread>
template<class Query> bool poll(Query query){
 const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
 do{
   auto rc=query();if(rc==CUDA_SUCCESS)return true;
   if(rc!=CUDA_ERROR_NOT_READY)return false;
   std::this_thread::yield();
 }while(std::chrono::steady_clock::now()<deadline);
 return false;
}
int main(){
 if(cuInit(0)!=CUDA_SUCCESS)return 77;
 CUcontext c=nullptr;if(cuCtxCreate_v2(&c,0,0)!=CUDA_SUCCESS)return 1;
 void* input=nullptr;void* output=nullptr;
 auto rc=cuMemHostAlloc(&input,4096,0);
 if(rc==CUDA_ERROR_NOT_SUPPORTED){cuCtxDestroy(c);return 77;}
 if(rc!=CUDA_SUCCESS||cuMemHostAlloc(&output,4096,0)!=CUDA_SUCCESS)return 2;
 std::memset(input,37,4096);std::memset(output,0,4096);
 CUdeviceptr a=0,b=0;CUstream stream=nullptr;
 if(cuMemAlloc(&a,4096)!=CUDA_SUCCESS||cuMemAlloc(&b,4096)!=CUDA_SUCCESS||cuStreamCreate(&stream,0)!=CUDA_SUCCESS)return 3;
 unsigned char pageable[4]{};
 if(cuMemcpyHtoDAsync(a,pageable,4,stream)!=CUDA_ERROR_INVALID_VALUE)return 4;
 if(cuMemcpyHtoDAsync(a,input,4096,stream)!=CUDA_SUCCESS||cuMemcpyDtoDAsync(b,a,4096,stream)!=CUDA_SUCCESS||cuMemcpyDtoHAsync(output,b,4096,stream)!=CUDA_SUCCESS)return 5;
 // Opt-in worker mode: no explicit fence/query is issued. Only eventual
 // release of the transfer's device/host leases proves idle retirement.
#if defined(__linux__)
 if(const char* enabled=std::getenv("RINFABRIC_IDLE_PROGRESS");enabled&&std::strcmp(enabled,"1")==0){
   if(!poll([&]{return cuMemFree(a);})||!poll([&]{return cuMemFree(b);}))return 15;
   // Exact receipts can retire a before the later DtoH finishes.
   if(const char* private_events=std::getenv("RINFABRIC_NATIVE_PRIVATE_EVENTS");private_events&&std::strcmp(private_events,"1")==0){
     CUdeviceptr p=0;
     if(cuMemAlloc(&p,4096)!=CUDA_SUCCESS||cuMemcpyHtoDAsync(p,input,4096,CU_STREAM_PER_THREAD)!=CUDA_SUCCESS||
        !poll([&]{return cuMemFree(p);}))return 17;
   }
   if(std::memcmp(input,output,4096)!=0||cuStreamDestroy(stream)!=CUDA_SUCCESS||
      cuMemFreeHost(input)!=CUDA_SUCCESS||cuMemFreeHost(output)!=CUDA_SUCCESS||cuCtxDestroy(c)!=CUDA_SUCCESS)return 16;
   return 0;
 }
#endif
 if(cuMemFreeHost(input)!=CUDA_ERROR_NOT_READY||cuMemFree(a)!=CUDA_ERROR_NOT_READY||cuStreamDestroy(stream)!=CUDA_ERROR_NOT_READY||cuCtxDestroy(c)!=CUDA_ERROR_NOT_READY)return 6;
 if(!poll([&]{return cuStreamQuery(stream);})||std::memcmp(input,output,4096)!=0)return 7;
 if(cuMemcpyHtoDAsync(a,input,4096,nullptr)!=CUDA_SUCCESS||cuCtxSynchronize()!=CUDA_SUCCESS)return 8;
 CUevent event=nullptr;
 if(cuEventCreate(&event,CU_EVENT_DISABLE_TIMING)!=CUDA_SUCCESS)return 10;
 if(cuMemcpyHtoDAsync(a,input,4096,stream)!=CUDA_SUCCESS||cuEventRecord(event,stream)!=CUDA_SUCCESS||cuMemcpyHtoDAsync(b,input,4096,stream)!=CUDA_SUCCESS)return 11;
 if(!poll([&]{return cuEventQuery(event);})||cuMemFree(a)!=CUDA_SUCCESS||cuMemFree(b)!=CUDA_ERROR_NOT_READY)return 12;
 a=0;if(cuMemAlloc(&a,4096)!=CUDA_SUCCESS)return 13;
 if(cuEventRecord(event,stream)!=CUDA_SUCCESS||cuEventSynchronize(event)!=CUDA_SUCCESS||cuEventDestroy(event)!=CUDA_SUCCESS)return 14;
 if(cuStreamDestroy(stream)!=CUDA_SUCCESS||cuMemFree(a)!=CUDA_SUCCESS||cuMemFree(b)!=CUDA_SUCCESS||cuMemFreeHost(input)!=CUDA_SUCCESS||cuMemFreeHost(output)!=CUDA_SUCCESS||cuCtxDestroy(c)!=CUDA_SUCCESS)return 9;
 return 0;
}
