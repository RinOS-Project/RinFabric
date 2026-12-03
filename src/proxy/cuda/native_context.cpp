// SPDX-License-Identifier: Apache-2.0
#include "native_context.hpp"
namespace rinfabric {
NativeContext::~NativeContext(){if(context_)close();}
CUresult NativeContext::open(CUdevice device){
 if(context_||poisoned_)return CUDA_ERROR_INVALID_CONTEXT;
 CUcontext before=nullptr;
 auto rc=driver_.current(&before);if(rc!=CUDA_SUCCESS)return rc;
 rc=driver_.create(&context_,0,device);if(rc!=CUDA_SUCCESS){context_=nullptr;return rc;}
 CUcontext popped=nullptr,after=nullptr;
 if(driver_.pop(&popped)!=CUDA_SUCCESS||popped!=context_||
    driver_.current(&after)!=CUDA_SUCCESS||after!=before){
   poisoned_=true;return CUDA_ERROR_UNKNOWN;
 }
 return CUDA_SUCCESS;
}
CUresult NativeContext::retain_primary(CUdevice device){
 if(context_||poisoned_)return CUDA_ERROR_INVALID_CONTEXT;
 // The native retain does not change the calling thread's current context.
 auto rc=driver_.primary_retain(&context_,device);
 if(rc!=CUDA_SUCCESS){context_=nullptr;return rc;}
 primary_=true;primary_device_=device;
 return CUDA_SUCCESS;
}
CUresult NativeContext::close(){
 if(!context_)return CUDA_ERROR_INVALID_CONTEXT;
 auto rc=primary_?driver_.primary_release(primary_device_):driver_.destroy(context_);
 if(rc==CUDA_SUCCESS)context_=nullptr;
 else poisoned_=true;
 return rc;
}
}
