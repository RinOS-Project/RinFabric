// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory.hpp>
#include "loader.hpp"
#include <limits>
namespace rinfabric {
namespace {
using cuda_detail::Library;
using Context=void*;
using Init=int(RF_CUDA_CALL*)(unsigned);
using Get=int(RF_CUDA_CALL*)(int*,int);
using Create=int(RF_CUDA_CALL*)(Context*,unsigned,int);
using Destroy=int(RF_CUDA_CALL*)(Context);
using Push=int(RF_CUDA_CALL*)(Context);
using Pop=int(RF_CUDA_CALL*)(Context*);
using Alloc=int(RF_CUDA_CALL*)(DeviceAddress*,std::size_t);
using Free=int(RF_CUDA_CALL*)(DeviceAddress);
using HtoD=int(RF_CUDA_CALL*)(DeviceAddress,const void*,std::size_t);
using DtoH=int(RF_CUDA_CALL*)(void*,DeviceAddress,std::size_t);
using DtoD=int(RF_CUDA_CALL*)(DeviceAddress,DeviceAddress,std::size_t);
class CudaMemory final:public MemoryBackend {
public:
  Library lib;
  Context ctx=nullptr;
  Destroy destroy=nullptr; Push push=nullptr; Pop pop=nullptr;
  Alloc alloc=nullptr; Free release=nullptr; HtoD htd=nullptr; DtoH dth=nullptr; DtoD dtd=nullptr;
  std::thread::id owner=std::this_thread::get_id();
  bool poisoned=false;
  ~CudaMemory() override {if(ctx && destroy) destroy(ctx);}
  template<class F> MemoryStatus invoke(F f){
    if(poisoned||std::this_thread::get_id()!=owner||push(ctx)!=0)return MemoryStatus::driver_error;
    int rc=f();Context popped=nullptr;
    if(pop(&popped)!=0||popped!=ctx){poisoned=true;return MemoryStatus::driver_error;}
    return rc==0?MemoryStatus::ok:MemoryStatus::driver_error;
  }
  MemoryStatus allocate(std::size_t n,DeviceAddress& out) override{return invoke([&]{return alloc(&out,n);});}
  MemoryStatus free(DeviceAddress p) override{return invoke([&]{return release(p);});}
  MemoryStatus upload(DeviceAddress p,std::span<const std::uint8_t> b)override{return invoke([&]{return htd(p,b.data(),b.size());});}
  MemoryStatus download(DeviceAddress p,std::span<std::uint8_t> b)override{return invoke([&]{return dth(b.data(),p,b.size());});}
  MemoryStatus copy(DeviceAddress d,DeviceAddress s,std::size_t n)override{return invoke([&]{return dtd(d,s,n);});}
};
}
std::unique_ptr<MemoryBackend> open_cuda_memory(std::uint32_t ordinal,MemoryStatus& status){
  status=MemoryStatus::unavailable;
  static_assert(sizeof(void*)==8,"64-bit CUDA ABI required");
  auto b=std::make_unique<CudaMemory>();
  if(!b->lib)return {};
  auto init=b->lib.symbol<Init>("cuInit");auto get=b->lib.symbol<Get>("cuDeviceGet");
  auto create=b->lib.symbol<Create>("cuCtxCreate_v2");
  b->destroy=b->lib.symbol<Destroy>("cuCtxDestroy_v2");
  b->push=b->lib.symbol<Push>("cuCtxPushCurrent_v2");b->pop=b->lib.symbol<Pop>("cuCtxPopCurrent_v2");
  b->alloc=b->lib.symbol<Alloc>("cuMemAlloc_v2");b->release=b->lib.symbol<Free>("cuMemFree_v2");
  b->htd=b->lib.symbol<HtoD>("cuMemcpyHtoD_v2");b->dth=b->lib.symbol<DtoH>("cuMemcpyDtoH_v2");b->dtd=b->lib.symbol<DtoD>("cuMemcpyDtoD_v2");
  if(!init||!get||!create||!b->destroy||!b->push||!b->pop||!b->alloc||!b->release||!b->htd||!b->dth||!b->dtd)return {};
  if(ordinal>static_cast<std::uint32_t>(std::numeric_limits<int>::max())){status=MemoryStatus::invalid;return {};}
  status=MemoryStatus::driver_error;int dev=0;
  if(init(0)!=0||get(&dev,static_cast<int>(ordinal))!=0||create(&b->ctx,0,dev)!=0)return {};
  Context popped=nullptr;if(b->pop(&popped)!=0||popped!=b->ctx)return {};
  status=MemoryStatus::ok;return b;
}
}
