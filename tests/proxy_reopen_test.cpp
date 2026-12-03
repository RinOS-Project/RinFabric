// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
#include <thread>
#include <atomic>
// Requires a separately running --multi server and configured TLS environment.
int main(){
 if(!std::getenv("RINFABRIC_HOST"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 CUcontext first=nullptr,second=nullptr;
 if(cuCtxCreate(&first,0,0)!=CUDA_SUCCESS)return 2;
 std::atomic<int> phase{0};std::atomic<int> fail{0};
 std::jthread worker([&]{
   if(cuCtxSetCurrent(first)!=CUDA_SUCCESS)fail=1;
   phase=1;
   while(phase.load()==1)std::this_thread::yield();
   CUcontext current=nullptr;
   if(cuCtxGetCurrent(&current)!=CUDA_SUCCESS||current)fail=2;
   if(cuCtxSetCurrent(first)==CUDA_SUCCESS)fail=3;
 });
 while(!phase.load())std::this_thread::yield();
 auto destroyed=cuCtxDestroy(first);
 auto created=destroyed==CUDA_SUCCESS?cuCtxCreate(&second,0,0):CUDA_ERROR_UNKNOWN;
 phase=2;worker.join();
 if(destroyed!=CUDA_SUCCESS||created!=CUDA_SUCCESS||first==second||fail.load())return 3;
 if(cuCtxSetCurrent(first)==CUDA_SUCCESS)return 4;
 if(cuCtxDestroy(second)!=CUDA_SUCCESS)return 5;
 return 0;
}
