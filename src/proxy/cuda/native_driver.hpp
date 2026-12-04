// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda.h>
#include "../../backend/cuda/loader.hpp"
#include <memory>
namespace rinfabric {
// Exact, typed native ABI entry points. No generic symbol fallback to callers.
// The library must outlive every native context and resource.
class NativeDriver {
public:
 using Create=CUresult(CUDAAPI*)(CUcontext*,unsigned int,CUdevice);
 using Destroy=CUresult(CUDAAPI*)(CUcontext);
 using Push=CUresult(CUDAAPI*)(CUcontext);
 using Pop=CUresult(CUDAAPI*)(CUcontext*);
 using Alloc=CUresult(CUDAAPI*)(CUdeviceptr*,std::size_t);
 using Free=CUresult(CUDAAPI*)(CUdeviceptr);
 using HtoD=CUresult(CUDAAPI*)(CUdeviceptr,const void*,std::size_t);
 using DtoH=CUresult(CUDAAPI*)(void*,CUdeviceptr,std::size_t);
 using DtoD=CUresult(CUDAAPI*)(CUdeviceptr,CUdeviceptr,std::size_t);
 static std::unique_ptr<NativeDriver> load();
 decltype(&cuInit) init=nullptr;
 decltype(&cuDeviceGetCount) count=nullptr;
 decltype(&cuDeviceGet) get=nullptr;
 decltype(&cuDeviceGetAttribute) attribute=nullptr;
 decltype(&cuCtxGetCurrent) current=nullptr;
 decltype(&cuCtxGetDevice) device=nullptr;
 decltype(&cuCtxSynchronize) sync=nullptr;
 using Uuid=CUresult(CUDAAPI*)(CUuuid*,CUdevice);
 using MemInfo=CUresult(CUDAAPI*)(std::size_t*,std::size_t*);
 Uuid uuid=nullptr;
 MemInfo mem_info=nullptr;
 using HostAlloc=CUresult(CUDAAPI*)(void**,std::size_t,unsigned int);
 using HostFree=CUresult(CUDAAPI*)(void*);
 HostAlloc host_alloc=nullptr;
 HostFree host_free=nullptr;
 using PrimaryRetain=CUresult(CUDAAPI*)(CUcontext*,CUdevice);
 using PrimaryRelease=CUresult(CUDAAPI*)(CUdevice);
 using PrimaryState=CUresult(CUDAAPI*)(CUdevice,unsigned int*,int*);
 using PrimaryFlags=CUresult(CUDAAPI*)(CUdevice,unsigned int);
 PrimaryRetain primary_retain=nullptr;
 PrimaryRelease primary_release=nullptr;
 PrimaryState primary_state=nullptr;
 PrimaryFlags primary_flags=nullptr;
 using StreamCreate=CUresult(CUDAAPI*)(CUstream*,unsigned int);
 using StreamCall=CUresult(CUDAAPI*)(CUstream);
 using EventCreate=CUresult(CUDAAPI*)(CUevent*,unsigned int);
 using EventCall=CUresult(CUDAAPI*)(CUevent);
 using Record=CUresult(CUDAAPI*)(CUevent,CUstream);
 using Wait=CUresult(CUDAAPI*)(CUstream,CUevent,unsigned int);
 StreamCreate stream_create=nullptr;
 StreamCall stream_destroy=nullptr,stream_sync=nullptr,stream_query=nullptr;
 EventCreate event_create=nullptr;
 EventCall event_destroy=nullptr,event_sync=nullptr,event_query=nullptr;
 Record event_record=nullptr;
 Wait stream_wait=nullptr;
 using ModuleLoad=CUresult(CUDAAPI*)(CUmodule*,const void*);
 using ModuleUnload=CUresult(CUDAAPI*)(CUmodule);
 using FunctionGet=CUresult(CUDAAPI*)(CUfunction*,CUmodule,const char*);
 using ParamInfo=CUresult(CUDAAPI*)(CUfunction,std::size_t,std::size_t*,std::size_t*);
 ModuleLoad module_load=nullptr;
 ModuleUnload module_unload=nullptr;
 FunctionGet function_get=nullptr;
 ParamInfo param_info=nullptr;
 using Launch=CUresult(CUDAAPI*)(CUfunction,unsigned int,unsigned int,unsigned int,unsigned int,unsigned int,unsigned int,unsigned int,CUstream,void**,void**);
 Launch launch=nullptr;
 Create create=nullptr;
 Destroy destroy=nullptr;
 Push push=nullptr;
 Pop pop=nullptr;
 Alloc alloc=nullptr;
 Free release=nullptr;
 HtoD upload=nullptr;
 DtoH download=nullptr;
 DtoD copy=nullptr;
 using PeerCopy=CUresult(CUDAAPI*)(CUdeviceptr,CUcontext,CUdeviceptr,CUcontext,std::size_t);
 using CanAccessPeer=CUresult(CUDAAPI*)(int*,CUdevice,CUdevice);
 PeerCopy copy_peer=nullptr;
 CanAccessPeer can_access_peer=nullptr;
 using HtoDAsync=CUresult(CUDAAPI*)(CUdeviceptr,const void*,std::size_t,CUstream);
 using DtoHAsync=CUresult(CUDAAPI*)(void*,CUdeviceptr,std::size_t,CUstream);
 using DtoDAsync=CUresult(CUDAAPI*)(CUdeviceptr,CUdeviceptr,std::size_t,CUstream);
 HtoDAsync upload_async=nullptr;
 DtoHAsync download_async=nullptr;
 DtoDAsync copy_async=nullptr;
private:
 NativeDriver()=default;
 cuda_detail::Library library_;
};
}
