// SPDX-License-Identifier: Apache-2.0
// Experimental remote-only ABI subset. No vendor driver forwarding.
#include <rinfabric/remote_pointer.hpp>
#include <cuda.h>
#include <cstdlib>
#include <mutex>
#include <charconv>
#include <limits>
#include <utility>
#undef cuCtxCreate
#undef cuCtxDestroy
#undef cuMemAlloc
#undef cuMemFree
#undef cuMemcpyHtoD
#undef cuMemcpyDtoH
#undef cuMemcpyDtoD
#ifdef _WIN32
#define RF_EXPORT extern "C" __declspec(dllexport)
#else
#define RF_EXPORT extern "C" __attribute__((visibility("default")))
#endif
namespace {
using namespace rinfabric;
using namespace std::chrono_literals;
struct State {
  std::mutex mutex;
  VirtualAddressSpace addresses;
  std::unique_ptr<RemotePointers> pointers;
  std::uint64_t next=1;
  bool initialized=false;
  bool retired=false;
  std::thread::id owner;
};
State& state(){static State s;return s;}
thread_local CUcontext current=nullptr;
CUcontext token(){return reinterpret_cast<CUcontext>(static_cast<std::uintptr_t>(1));}
TcpDeadline deadline(){return std::chrono::steady_clock::now()+60s;}
CUresult status(IoStatus io,MemoryStatus s){
  if(io!=IoStatus::ok)return CUDA_ERROR_UNKNOWN;
  switch(s){
    case MemoryStatus::ok:return CUDA_SUCCESS;
    case MemoryStatus::invalid:return CUDA_ERROR_INVALID_VALUE;
    case MemoryStatus::limit:return CUDA_ERROR_OUT_OF_MEMORY;
    case MemoryStatus::unavailable:return CUDA_ERROR_NOT_SUPPORTED;
    default:return CUDA_ERROR_UNKNOWN;
  }
}
template<class F> CUresult guarded(F&& f) noexcept{
  try {auto& s=state();std::lock_guard lock(s.mutex);return f(s);}
  catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
const char* env(const char* key){auto p=std::getenv(key);return p&&*p?p:nullptr;}
bool number(const char* p,std::uint16_t& out){
  if(!p)return false;
  std::string_view v(p);auto [end,ec]=std::from_chars(v.data(),v.data()+v.size(),out);
  return ec==std::errc{}&&end==v.data()+v.size()&&out!=0;
}
bool owns(State& s){return s.pointers&&current==token()&&s.owner==std::this_thread::get_id();}
}
RF_EXPORT CUresult CUDAAPI cuInit(unsigned int flags){
  return guarded([&](State& s){if(flags)return CUDA_ERROR_INVALID_VALUE;
    std::uint16_t port=0;
    if(!env("RINFABRIC_HOST")||!number(env("RINFABRIC_PORT"),port)||!env("RINFABRIC_CA")||!env("RINFABRIC_CERT")||!env("RINFABRIC_KEY")||!env("RINFABRIC_PEER"))return CUDA_ERROR_NOT_INITIALIZED;
    s.initialized=true;return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuDeviceGetCount(int* count){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;if(!count)return CUDA_ERROR_INVALID_VALUE;
    // Configured logical slot, not verified device discovery.
    *count=1;return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuDeviceGet(CUdevice* device,int ordinal){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;if(!device)return CUDA_ERROR_INVALID_VALUE;
    if(ordinal!=0)return CUDA_ERROR_INVALID_DEVICE;*device=0;return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuCtxCreate_v2(CUcontext* out,unsigned int flags,CUdevice device){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(!out||flags)return CUDA_ERROR_INVALID_VALUE;
    *out=nullptr;if(device!=0)return CUDA_ERROR_INVALID_DEVICE;
    // A single context per process lifetime; never reuse its opaque token.
    if(s.pointers||s.retired)return CUDA_ERROR_NOT_SUPPORTED;
    std::uint16_t port=0;auto host=env("RINFABRIC_HOST"),ca=env("RINFABRIC_CA"),cert=env("RINFABRIC_CERT"),key=env("RINFABRIC_KEY"),peer=env("RINFABRIC_PEER");
    if(!host||!ca||!cert||!key||!peer||!number(env("RINFABRIC_PORT"),port))return CUDA_ERROR_NOT_INITIALIZED;
    auto d=deadline();auto tcp=connect_tcp(host,port,d);
    if(tcp.status!=IoStatus::ok)return CUDA_ERROR_UNKNOWN;
    IoStatus io;auto tls=TlsStream::authenticate(std::move(tcp.stream),{TlsRole::client,ca,cert,key,peer},d,io);
    if(!tls)return CUDA_ERROR_UNKNOWN;
    auto n=negotiate_client(*tls,{1,feature_memory,1024*1024},feature_memory,d);
    if(n.status!=IoStatus::ok||n.agreed.frame_limit<memory_min_frame)return CUDA_ERROR_UNKNOWN;
    auto remote=std::make_unique<RemoteMemory>(std::move(tls),n.agreed);
    auto reply=remote->open(0,d);auto rc=status(reply.io,reply.status);
    if(rc!=CUDA_SUCCESS)return rc;
    s.pointers=std::make_unique<RemotePointers>(std::move(remote),s.addresses,s.next++);
    s.owner=std::this_thread::get_id();current=token();*out=current;return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxDestroy_v2(CUcontext ctx){
  return guarded([&](State& s){
    if(!owns(s)||ctx!=current)return CUDA_ERROR_INVALID_CONTEXT;
    auto reply=s.pointers->close(deadline());s.pointers.reset();s.retired=true;current=nullptr;return status(reply.io,reply.status);
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxGetCurrent(CUcontext* out){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;if(!out)return CUDA_ERROR_INVALID_VALUE;*out=owns(s)?current:nullptr;return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuMemAlloc_v2(CUdeviceptr* out,std::size_t bytes){
  return guarded([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;if(!out||!bytes)return CUDA_ERROR_INVALID_VALUE;
    *out=0;auto r=s.pointers->allocate(bytes,deadline());auto rc=status(r.io,r.status);if(rc==CUDA_SUCCESS)*out=static_cast<CUdeviceptr>(r.pointer);return rc;});
}
RF_EXPORT CUresult CUDAAPI cuMemFree_v2(CUdeviceptr ptr){
  return guarded([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;auto r=s.pointers->free(ptr,deadline());return status(r.io,r.status);});
}
RF_EXPORT CUresult CUDAAPI cuMemcpyHtoD_v2(CUdeviceptr dst,const void* src,std::size_t bytes){
  return guarded([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;if(!src&&bytes)return CUDA_ERROR_INVALID_VALUE;
    auto r=s.pointers->upload(dst,{static_cast<const std::uint8_t*>(src),bytes},deadline());return status(r.io,r.status);});
}
RF_EXPORT CUresult CUDAAPI cuMemcpyDtoH_v2(void* dst,CUdeviceptr src,std::size_t bytes){
  return guarded([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;if(!dst&&bytes)return CUDA_ERROR_INVALID_VALUE;
    auto r=s.pointers->download(src,{static_cast<std::uint8_t*>(dst),bytes},deadline());return status(r.io,r.status);});
}
RF_EXPORT CUresult CUDAAPI cuMemcpyDtoD_v2(CUdeviceptr dst,CUdeviceptr src,std::size_t bytes){
  return guarded([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;auto r=s.pointers->copy(dst,src,bytes,deadline());return status(r.io,r.status);});
}
