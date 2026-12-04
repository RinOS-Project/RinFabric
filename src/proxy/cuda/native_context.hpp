// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "native_driver.hpp"
#include <utility>
#include <optional>
namespace rinfabric {
// Owns a dedicated native context; never publishes a native handle to the shim.
// Externally serialized; native context must not be bound by outside code.
class NativeContext {
public:
 explicit NativeContext(NativeDriver& driver):driver_(driver){}
 ~NativeContext();
 NativeContext(const NativeContext&)=delete;
 NativeContext& operator=(const NativeContext&)=delete;
 CUresult open(CUdevice);
 CUresult retain_primary(CUdevice);
 bool primary() const noexcept{return primary_;}
 CUresult close();
 bool active() const noexcept{return context_&&!poisoned_;}
 template<class F> CUresult invoke(F&& operation){
   if(!active())return CUDA_ERROR_INVALID_CONTEXT;
   CUcontext before=nullptr;
   auto rc=driver_.current(&before);if(rc!=CUDA_SUCCESS)return rc;
   rc=driver_.push(context_);if(rc!=CUDA_SUCCESS)return rc;
   CUresult result=CUDA_ERROR_UNKNOWN;
   try{result=std::forward<F>(operation)(driver_);}
   catch(...){result=CUDA_ERROR_UNKNOWN;}
   CUcontext popped=nullptr,after=nullptr;
   if(driver_.pop(&popped)!=CUDA_SUCCESS||popped!=context_||
      driver_.current(&after)!=CUDA_SUCCESS||after!=before){
     poisoned_=true;return CUDA_ERROR_UNKNOWN;
   }
   return result;
 }
 // Both context owners must be externally locked and fenced. A null
 // result is a definite pre-copy lack of support; any returned CUDA
 // status is final and must never trigger a staged retry.
 std::optional<CUresult> try_peer_copy_from(NativeContext& source,CUdeviceptr dst,CUdeviceptr src,std::size_t bytes){
   if(!active()||!source.active())return CUDA_ERROR_INVALID_CONTEXT;
   if(&driver_!=&source.driver_||context_==source.context_||!driver_.copy_peer||!driver_.can_access_peer)return {};
   CUdevice a=0,b=0;
   auto rc=invoke([&](NativeDriver& driver){return driver.device(&a);});if(rc!=CUDA_SUCCESS)return rc;
   rc=source.invoke([&](NativeDriver& driver){return driver.device(&b);});if(rc!=CUDA_SUCCESS)return rc;
   if(a!=b){
     int access=0;rc=driver_.can_access_peer(&access,a,b);
     if(rc==CUDA_ERROR_NOT_SUPPORTED)return {};
     if(rc!=CUDA_SUCCESS)return rc;
     if(!access)return {};
   }
   // Let CUDA choose the transport; do not expose peer allocations to
   // arbitrary kernels via cuCtxEnablePeerAccess.
   return invoke([&](NativeDriver& driver){return driver.copy_peer(dst,context_,src,source.context_,bytes);});
 }
private:
 NativeDriver& driver_;
 CUcontext context_=nullptr;
 bool poisoned_=false;
 bool primary_=false;
 CUdevice primary_device_=0;
};
}
