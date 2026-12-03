// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
// No server required: verify uninitialized calls fail without modifying outputs.
int main(){
 CUcontext c=nullptr;unsigned int flags=0;int active=0;
 if(cuDevicePrimaryCtxRetain(&c,0)!=CUDA_ERROR_NOT_INITIALIZED)return 1;
 if(cuDevicePrimaryCtxGetState(0,&flags,&active)!=CUDA_ERROR_NOT_INITIALIZED)return 2;
 if(cuCtxSetCurrent(nullptr)!=CUDA_ERROR_NOT_INITIALIZED)return 3;
 if(cuCtxPushCurrent(c)!=CUDA_ERROR_NOT_INITIALIZED)return 4;
 if(cuCtxPopCurrent(&c)!=CUDA_ERROR_NOT_INITIALIZED)return 5;
 if(cuDevicePrimaryCtxRelease(0)!=CUDA_ERROR_NOT_INITIALIZED)return 6;
 return 0;
}
