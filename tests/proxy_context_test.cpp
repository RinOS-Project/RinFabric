// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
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
 std::atomic<int> failures{0};
 auto test=[&]{CUcontext local=nullptr;if(cuCtxGetCurrent(&local)!=CUDA_ERROR_NOT_INITIALIZED)++failures;if(cuCtxSetCurrent(nullptr)!=CUDA_ERROR_NOT_INITIALIZED)++failures;};
 std::thread a(test),b(test);a.join();b.join();
 return failures.load()?7:0;
}
