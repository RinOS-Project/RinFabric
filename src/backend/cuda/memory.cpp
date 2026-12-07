// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory.hpp>
#include <rinfabric/bounded_kernel.hpp>
#include "loader.hpp"
#include "nvml_topology.hpp"
#include "vmm_ipc.hpp"
#include "gdr_aead_core.hpp"
#ifdef RINFABRIC_HAVE_GDR_AEAD
#include "gdr_aead_ptx.hpp"
#endif
#include <limits>
#include <string>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <locale>
#include <rinfabric/pinned_staging.hpp>
#include <rinfabric/peer_pipeline.hpp>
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
struct NativeUuid {char bytes[16];};
using Uuid=int(RF_CUDA_CALL*)(NativeUuid*,int);
using CurrentDevice=int(RF_CUDA_CALL*)(int*);
using PciBusId=int(RF_CUDA_CALL*)(char*,int,int);
using DeviceCount=int(RF_CUDA_CALL*)(int*);
using CanAccessPeer=int(RF_CUDA_CALL*)(int*,int,int);
using P2PAttribute=int(RF_CUDA_CALL*)(int*,int,int,int);
using MemInfo=int(RF_CUDA_CALL*)(std::size_t*,std::size_t*);
using Alloc=int(RF_CUDA_CALL*)(DeviceAddress*,std::size_t);
using Free=int(RF_CUDA_CALL*)(DeviceAddress);
// CUDA public CUmemPoolProps v1 ABI (64 bit). Older drivers use the
// final 64 bytes as reserved; newer headers consume some of that tail.
// Zero all of it for a non-exportable device-local pinned pool.
struct PoolLocation {int type=1,id=0;};
struct PoolProps {int allocation_type=1,handle_types=0;PoolLocation location{};void* security=nullptr;unsigned char reserved[64]{};};
struct PoolAccess {PoolLocation location;int flags=3;};
static_assert(sizeof(PoolProps)==88&&sizeof(PoolLocation)==8&&sizeof(PoolAccess)==12);
using PoolCreate=int(RF_CUDA_CALL*)(void**,const PoolProps*);
using PoolDestroy=int(RF_CUDA_CALL*)(void*);
using PoolSetAccess=int(RF_CUDA_CALL*)(void*,const PoolAccess*,std::size_t);
using PoolGetAccess=int(RF_CUDA_CALL*)(int*,void*,PoolLocation*);
using AllocFromPoolAsync=int(RF_CUDA_CALL*)(DeviceAddress*,std::size_t,void*,void*);
using FreeAsync=int(RF_CUDA_CALL*)(DeviceAddress,void*);
using DeviceAttribute=int(RF_CUDA_CALL*)(int*,int,int);
using HtoD=int(RF_CUDA_CALL*)(DeviceAddress,const void*,std::size_t);
using DtoH=int(RF_CUDA_CALL*)(void*,DeviceAddress,std::size_t);
using DtoD=int(RF_CUDA_CALL*)(DeviceAddress,DeviceAddress,std::size_t);
using PeerCopy=int(RF_CUDA_CALL*)(DeviceAddress,Context,DeviceAddress,Context,std::size_t);
using PeerCopyAsync=int(RF_CUDA_CALL*)(DeviceAddress,Context,DeviceAddress,Context,std::size_t,void*);
using DtoHAsync=int(RF_CUDA_CALL*)(void*,DeviceAddress,std::size_t,void*);
using HtoDAsync=int(RF_CUDA_CALL*)(DeviceAddress,const void*,std::size_t,void*);
using DtoDAsync=int(RF_CUDA_CALL*)(DeviceAddress,DeviceAddress,std::size_t,void*);
using ObjectCreate=int(RF_CUDA_CALL*)(void**,unsigned);
using ObjectCall=int(RF_CUDA_CALL*)(void*);
using ObjectPair=int(RF_CUDA_CALL*)(void*,void*);
using Wait=int(RF_CUDA_CALL*)(void*,void*,unsigned);
using ContextSync=int(RF_CUDA_CALL*)();
using HostAlloc=int(RF_CUDA_CALL*)(void**,std::size_t,unsigned);
using HostFree=int(RF_CUDA_CALL*)(void*);
PinnedBudget staging_budget;
std::size_t staging_setting(const char* name,std::size_t fallback,std::size_t maximum){
  const auto* raw=std::getenv(name);
  if(!raw||!*raw)return fallback;
  const auto value=parse_async_byte_limit(raw,maximum);
  return value?value:fallback;
}
std::chrono::seconds staging_idle_timeout(){
  static const auto value=staging_setting("RINFABRIC_PINNED_IDLE_SECONDS",30,3600);
  return std::chrono::seconds(value);
}
std::size_t staging_pressure_bytes(){
  static const auto percent=staging_setting("RINFABRIC_PINNED_PRESSURE_PERCENT",75,100);
  return PinnedBudget::limit*percent/100;
}
using ModuleLoad=int(RF_CUDA_CALL*)(void**,const void*);
using FunctionGet=int(RF_CUDA_CALL*)(void**,void*,const char*);
using ParamInfo=int(RF_CUDA_CALL*)(void*,std::size_t,std::size_t*,std::size_t*);
using Launch=int(RF_CUDA_CALL*)(void*,unsigned,unsigned,unsigned,unsigned,unsigned,unsigned,unsigned,void*,void**,void**);
class CudaMemory final:public MemoryBackend {
public:
  Library lib;
  Context ctx=nullptr;
  Create create_context=nullptr;
  int device=0;
  Destroy destroy=nullptr; Push push=nullptr; Pop pop=nullptr;
  Uuid uuid=nullptr;
  CurrentDevice current_device=nullptr;
  PciBusId pci_bus_id=nullptr;
  DeviceCount device_count=nullptr;Get device_get=nullptr;
  CanAccessPeer can_access_peer=nullptr;P2PAttribute p2p_attribute=nullptr;
  MemInfo mem_info=nullptr;
  Alloc alloc=nullptr; Free release=nullptr; HtoD htd=nullptr; DtoH dth=nullptr; DtoD dtd=nullptr;
  AllocFromPoolAsync alloc_from_pool=nullptr;FreeAsync free_async=nullptr;
  PoolCreate pool_create=nullptr;PoolDestroy pool_destroy=nullptr;
  PoolSetAccess pool_set_access=nullptr;PoolGetAccess pool_get_access=nullptr;
  void* scratch_pool=nullptr;
  bool memory_pools_supported=false;
  PeerCopy peer_copy=nullptr;
  PeerCopyAsync peer_copy_async=nullptr;
#ifdef __linux__
  cuda_detail::VmmIpc ipc;
  bool ipc_device_supported=false,gdr_device_supported=false;
  using RangeHandle=int(RF_CUDA_CALL*)(void*,DeviceAddress,std::size_t,int,unsigned long long);
  using PointerSet=int(RF_CUDA_CALL*)(const void*,int,DeviceAddress);
  using FlushGdr=int(RF_CUDA_CALL*)(int,int);
  RangeHandle range_handle=nullptr;PointerSet pointer_set=nullptr;FlushGdr flush_gdr=nullptr;
#endif
  DtoDAsync dtd_async=nullptr;
  using ClearAsync=int(RF_CUDA_CALL*)(DeviceAddress,unsigned char,std::size_t,void*);
  ClearAsync clear_async=nullptr;
  void* peer_stream=nullptr;
  HtoDAsync htd_async=nullptr;
  DtoHAsync dth_async=nullptr;
  ObjectCreate stream_create=nullptr,event_create=nullptr;
  ObjectCall stream_destroy=nullptr,event_destroy=nullptr,stream_sync=nullptr,event_sync=nullptr,stream_query=nullptr,event_query=nullptr;
  ObjectPair event_record=nullptr;
  Wait stream_wait=nullptr;
  ContextSync context_sync=nullptr;
  ModuleLoad module_load=nullptr;
  ObjectCall module_unload=nullptr;
  FunctionGet function_get=nullptr;
  ParamInfo param_info=nullptr;
  Launch kernel_launch=nullptr;
  void* reduction_module=nullptr;void* reduction_fn=nullptr;
  void* narrow_module=nullptr;void* narrow_fn=nullptr;
  void* integer_avg_module=nullptr;std::array<void*,4> integer_avg_fns{};
  void* integer_module=nullptr;std::array<void*,3> integer_fns{};
  void* arithmetic_module=nullptr;std::array<void*,4> arithmetic_fns{};
  void* extrema_module=nullptr;void* extrema_f32_fn=nullptr;void* extrema_f64_fn=nullptr;
  void* reduction_f64_module=nullptr;void* reduction_f64_fn=nullptr;
  void* gdr_aead_module=nullptr;void* gdr_xor_fn=nullptr;void* gdr_partial_fn=nullptr;void* gdr_tag_fn=nullptr;void* gdr_verify_fn=nullptr;
  bool gdr_aead_validated=false,gdr_aead_rejected=false;
  std::thread::id owner=std::this_thread::get_id();
  bool poisoned=false;
  bool staging_cleanup_failed=false;
  bool use_staging=false;
  HostAlloc host_alloc=nullptr;HostFree host_free=nullptr;
  PinnedSessionBudget session_budget{staging_budget};
  PinnedStaging<PinnedSessionBudget> staging{session_budget};
  using StagingClock=std::chrono::steady_clock;
  StagingClock::time_point sync_idle_since{};
  struct UploadSlot {void* pointer=nullptr;void* event=nullptr;bool busy=false;bool quarantined=false;std::uint64_t tracker_ticket=0;StagingClock::time_point idle_since{};bool reserved=false;};
  std::array<UploadSlot,8> uploads{};
  struct CopySlot {void* event=nullptr;std::uint64_t ticket=0;bool quarantined=false;};
  std::array<CopySlot,32> copies{};
  bool release_copies(){
    bool ok=true;
    for(auto& slot:copies){
      if(slot.quarantined){ok=false;continue;}
      if(slot.event&&invoke([&]{return event_destroy(slot.event);})!=MemoryStatus::ok){slot.quarantined=true;ok=false;continue;}
      slot={};
    }
    return ok;
  }
  struct DownloadSlot {void* pointer=nullptr;void* event=nullptr;std::uint64_t ticket=0;std::size_t bytes=0;bool quarantined=false;StagingClock::time_point idle_since{};bool reserved=false;};
  std::array<DownloadSlot,8> downloads{};
  bool wave_active=false,wave_download=false;
  std::size_t wave_remaining=0;
  bool release_downloads(){
    bool ok=true;
    for(auto& slot:downloads){
      if(slot.quarantined){ok=false;continue;}
      if(slot.event){if(invoke([&]{return event_destroy(slot.event);})!=MemoryStatus::ok){slot.quarantined=true;ok=false;continue;}slot.event=nullptr;}
      if(slot.pointer){if(invoke([&]{return host_free(slot.pointer);})!=MemoryStatus::ok){slot.quarantined=true;ok=false;continue;}slot.pointer=nullptr;session_budget.release();}
      slot={};
    }
    return ok;
  }
  // A failed free is never retried: driver may have freed before pop failed.
  bool release_uploads(){
    bool ok=true;
    for(auto& slot:uploads){
      if(slot.quarantined){ok=false;continue;}
      if(slot.event){if(invoke([&]{return event_destroy(slot.event);})!=MemoryStatus::ok){slot.quarantined=true;ok=false;continue;}slot.event=nullptr;}
      if(slot.pointer){if(invoke([&]{return host_free(slot.pointer);})!=MemoryStatus::ok){slot.quarantined=true;ok=false;continue;}slot.pointer=nullptr;session_budget.release();}
      slot.busy=false;slot.tracker_ticket=0;
    }
    return ok;
  }
  ~CudaMemory() override {
    session_budget.cancel_wait();
    if(ctx&&destroy){
      if(synchronize_context()==MemoryStatus::ok){release_scratch_pool();release_peer_stream();release_copies();if(use_staging){release_downloads();release_uploads();release_staging();}}
      destroy(ctx);
    }
    const auto* report=std::getenv("RINFABRIC_RPC_METRICS");
    if(report&&std::strcmp(report,"1")==0)
      std::fprintf(stderr,"RINFABRIC_PINNED_METRICS {\"schema\":1,\"session_peak_bytes\":%zu,\"session_remaining_bytes\":%zu,\"process_peak_bytes\":%zu,\"process_current_bytes\":%zu,\"process_limit_bytes\":%zu}\n",
        session_budget.peak(),session_budget.used(),staging_budget.peak(),staging_budget.used(),PinnedBudget::limit);
  }
  bool release_staging(){
    sync_idle_since={};
    staging.confirm_idle();
    return staging.close([&](void* p){return invoke([&]{return host_free(p);})==MemoryStatus::ok;});
  }
  bool ensure_staging(){
    sync_idle_since={};
    return host_alloc&&host_free&&staging.ensure([&](void** p){return invoke([&]{return host_alloc(p,PinnedBudget::chunk,0);})==MemoryStatus::ok;});
  }
  template<class F> MemoryStatus invoke(F f){
    if(poisoned||std::this_thread::get_id()!=owner||push(ctx)!=0)return MemoryStatus::driver_error;
    int rc=f();Context popped=nullptr;
    if(pop(&popped)!=0||popped!=ctx){poisoned=true;return MemoryStatus::driver_error;}
    return rc==0?MemoryStatus::ok:MemoryStatus::driver_error;
  }
  bool scoped_peer_supported()const noexcept override{
    return !poisoned&&dtd_async&&stream_create&&stream_destroy&&stream_sync;
  }
  MemoryStatus prepare_peer_stream(){
    if(poisoned)return MemoryStatus::driver_error;
    if(!scoped_peer_supported())return MemoryStatus::unavailable;
    if(peer_stream)return MemoryStatus::ok;
    // CU_STREAM_NON_BLOCKING: no implicit legacy-default-stream barrier.
    auto rc=invoke([&]{return stream_create(&peer_stream,1u);});
    if(rc!=MemoryStatus::ok||!peer_stream){poisoned=true;return MemoryStatus::driver_error;}
    return rc;
  }
  bool release_peer_stream(){
    if(!peer_stream)return true;
    if(invoke([&]{return stream_destroy(peer_stream);})!=MemoryStatus::ok){poisoned=true;return false;}
    peer_stream=nullptr;return true;
  }
  MemoryStatus peer_copy_completed(DeviceAddress dst,DeviceAddress src,std::size_t n)override{
    auto rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return rc;
    rc=invoke([&]{
      auto result=dtd_async(dst,src,n,peer_stream);
      return result?result:stream_sync(peer_stream);
    });
    if(rc!=MemoryStatus::ok)poisoned=true;
    return rc;
  }
  MemoryStatus create_sync(SyncKind k,NativeObject& out) override {
    auto fn=k==SyncKind::stream?stream_create:event_create;
    if(!fn)return MemoryStatus::unavailable;
    void* object=nullptr;
    auto status=invoke([&]{return fn(&object,k==SyncKind::event?2u:0u);});
    out=reinterpret_cast<NativeObject>(object);return status;
  }
  MemoryStatus destroy_sync(SyncKind k,NativeObject o) override {
    auto fn=k==SyncKind::stream?stream_destroy:event_destroy;
    return fn?invoke([&]{return fn(reinterpret_cast<void*>(o));}):MemoryStatus::unavailable;
  }
  MemoryStatus synchronize(SyncKind k,NativeObject o) override {
    auto fn=k==SyncKind::stream?stream_sync:event_sync;
    return fn?invoke([&]{return fn(reinterpret_cast<void*>(o));}):MemoryStatus::unavailable;
  }
  MemoryStatus query(SyncKind k,NativeObject o) override {
    auto fn=k==SyncKind::stream?stream_query:event_query;
    if(!fn)return MemoryStatus::unavailable;
    int result=-1;
    // Only translate NOT_READY after successful context restoration.
    auto status=invoke([&]{result=fn(reinterpret_cast<void*>(o));return result==600?0:result;});
    return status==MemoryStatus::ok&&result==600?MemoryStatus::not_ready:status;
  }
  MemoryStatus record(NativeObject e,NativeObject s) override {
    return event_record?invoke([&]{return event_record(reinterpret_cast<void*>(e),reinterpret_cast<void*>(s));}):MemoryStatus::unavailable;
  }
  MemoryStatus wait_event(NativeObject s,NativeObject e) override {
    return stream_wait?invoke([&]{return stream_wait(reinterpret_cast<void*>(s),reinterpret_cast<void*>(e),0);}):MemoryStatus::unavailable;
  }
  MemoryStatus synchronize_context() override {
    return context_sync?invoke([&]{return context_sync();}):MemoryStatus::unavailable;
  }
  MemoryStatus prepare_narrow_reduce()override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(narrow_fn)return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    auto rc=invoke([&]{return module_load(&narrow_module,bounded_narrow_reduce_ptx);});
    // A rejected optional module with a healthy context is a pre-launch decline.
    if(rc!=MemoryStatus::ok||!narrow_module){
      if(poisoned||narrow_module)return MemoryStatus::driver_error;
      return MemoryStatus::unavailable;
    }
    rc=invoke([&]{return function_get(&narrow_fn,narrow_module,"rf_narrow_reduce");});
    if(rc!=MemoryStatus::ok||!narrow_fn){poisoned=true;return MemoryStatus::driver_error;}
    return MemoryStatus::ok;
  }
  MemoryStatus narrow_reduce(NarrowReduce op,DeviceAddress dst,DeviceAddress src,std::size_t elements)override{
    if(!valid_narrow_reduce(op)||!elements||elements>narrow_reduce_max_elements||
       dst%narrow_dst_width(op)||src%narrow_src_width(op))return MemoryStatus::invalid;
    auto rc=prepare_narrow_reduce();if(rc!=MemoryStatus::ok)return rc;
    auto count=static_cast<std::uint32_t>(elements),mode=static_cast<std::uint32_t>(op);
    void* params[]{&dst,&src,&count,&mode};
    return invoke([&]{return kernel_launch(narrow_fn,(count+255)/256,1,1,256,1,1,0,nullptr,params,nullptr);});
  }
  MemoryStatus prepare_integer_average()override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(integer_avg_fns[3])return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    auto rc=invoke([&]{return module_load(&integer_avg_module,bounded_integer_avg_ptx);});
    if(rc!=MemoryStatus::ok||!integer_avg_module){if(poisoned||integer_avg_module)return MemoryStatus::driver_error;return MemoryStatus::unavailable;}
    constexpr const char* names[]{"rf_integer_avg_8","rf_integer_avg_32","rf_integer_avg_64","rf_integer_avg_merge"};
    for(unsigned i=0;i<4;++i){rc=invoke([&]{return function_get(&integer_avg_fns[i],integer_avg_module,names[i]);});if(rc!=MemoryStatus::ok||!integer_avg_fns[i]){poisoned=true;return MemoryStatus::driver_error;}}
    return MemoryStatus::ok;
  }
  MemoryStatus integer_average(IntegerAverage op,DeviceAddress dst,DeviceAddress src,std::size_t elements,unsigned divisor)override{
    if(!valid_integer_average(op)||!elements||elements>integer_average_max_elements)return MemoryStatus::invalid;
    const auto dw=integer_average_dst_width(op),sw=integer_average_src_width(op),phase=integer_average_phase(op);
    if(dst%dw||src%sw||(phase==2?(!divisor||divisor>64):divisor!=0)||
       (dst<=src?src-dst<elements*dw:dst-src<elements*sw))return MemoryStatus::invalid;
    auto rc=prepare_integer_average();if(rc!=MemoryStatus::ok)return rc;
    auto count=static_cast<std::uint32_t>(elements),stage=static_cast<std::uint32_t>(phase),sign=static_cast<std::uint32_t>(integer_average_signed(op)),denom=static_cast<std::uint32_t>(divisor);
    void* params[]{&dst,&src,&count,&stage,&sign,&denom};
    return invoke([&]{return kernel_launch(integer_avg_fns[static_cast<unsigned>(op)/6],(count+255)/256,1,1,256,1,1,0,nullptr,params,nullptr);});
  }
  MemoryStatus prepare_integer_reduce()override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(integer_fns[2])return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    auto rc=invoke([&]{return module_load(&integer_module,bounded_integer_ptx);});
    if(rc!=MemoryStatus::ok||!integer_module){
      if(poisoned||integer_module)return MemoryStatus::driver_error;
      return MemoryStatus::unavailable;
    }
    constexpr const char* names[]{"rf_integer_8","rf_integer_32","rf_integer_64"};
    for(unsigned i=0;i<3;++i){
      rc=invoke([&]{return function_get(&integer_fns[i],integer_module,names[i]);});
      if(rc!=MemoryStatus::ok||!integer_fns[i]){poisoned=true;return MemoryStatus::driver_error;}
    }
    return MemoryStatus::ok;
  }
  MemoryStatus reduce_integer(IntegerReduce op,DeviceAddress dst,DeviceAddress src,std::size_t bytes)override{
    if(!valid_integer_reduce(op))return MemoryStatus::invalid;
    const auto width=integer_reduce_width(op);
    if(!bytes||bytes>reduction_max_bytes||bytes%width||dst%width||src%width||
       (dst>=src?dst-src:src-dst)<bytes)return MemoryStatus::invalid;
    auto rc=prepare_integer_reduce();if(rc!=MemoryStatus::ok)return rc;
    auto count=static_cast<std::uint32_t>(bytes/width),mode=static_cast<std::uint32_t>(integer_reduce_operation(op)),signed_order=static_cast<std::uint32_t>(integer_reduce_signed(op));
    void* params[]{&dst,&src,&count,&mode,&signed_order};
    return invoke([&]{return kernel_launch(integer_fns[static_cast<unsigned>(op)/8],(count+255)/256,1,1,256,1,1,0,nullptr,params,nullptr);});
  }
  MemoryStatus prepare_arithmetic()override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(arithmetic_fns[3])return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    auto rc=invoke([&]{return module_load(&arithmetic_module,bounded_arithmetic_ptx);});
    if(rc!=MemoryStatus::ok||!arithmetic_module){
      if(poisoned||arithmetic_module)return MemoryStatus::driver_error;
      return MemoryStatus::unavailable;
    }
    constexpr const char* names[]{"rf_product_f32","rf_product_f64","rf_divide_f32","rf_divide_f64"};
    for(unsigned i=0;i<4;++i){
      rc=invoke([&]{return function_get(&arithmetic_fns[i],arithmetic_module,names[i]);});
      if(rc!=MemoryStatus::ok||!arithmetic_fns[i]){poisoned=true;return MemoryStatus::driver_error;}
    }
    return MemoryStatus::ok;
  }
  MemoryStatus reduce_arithmetic(NativeArithmetic op,DeviceAddress dst,DeviceAddress src,std::size_t bytes,unsigned divisor)override{
    if(!valid_native_arithmetic(op))return MemoryStatus::invalid;
    const auto width=arithmetic_width(op);const bool divide=arithmetic_divide(op);
    if(!bytes||bytes>reduction_max_bytes||bytes%width||dst%width||
       (divide?(!divisor||divisor>arithmetic_max_divisor||src):(divisor||src%width||(dst>=src?dst-src:src-dst)<bytes)))return MemoryStatus::invalid;
    auto rc=prepare_arithmetic();if(rc!=MemoryStatus::ok)return rc;
    auto count=static_cast<std::uint32_t>(bytes/width);
    auto scalar=static_cast<std::uint32_t>(divisor);
    void* params[]{&dst,divide?static_cast<void*>(&scalar):static_cast<void*>(&src),&count};
    return invoke([&]{return kernel_launch(arithmetic_fns[static_cast<unsigned>(op)],(count+255)/256,1,1,256,1,1,0,nullptr,params,nullptr);});
  }
  MemoryStatus prepare_extrema()override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(extrema_f32_fn&&extrema_f64_fn)return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    auto rc=invoke([&]{return module_load(&extrema_module,bounded_extrema_ptx);});
    if(rc!=MemoryStatus::ok||!extrema_module){
      if(poisoned||extrema_module)return MemoryStatus::driver_error;
      return MemoryStatus::unavailable;
    }
    rc=invoke([&]{return function_get(&extrema_f32_fn,extrema_module,"rf_extrema_f32");});
    if(rc!=MemoryStatus::ok||!extrema_f32_fn){poisoned=true;return MemoryStatus::driver_error;}
    rc=invoke([&]{return function_get(&extrema_f64_fn,extrema_module,"rf_extrema_f64");});
    if(rc!=MemoryStatus::ok||!extrema_f64_fn){poisoned=true;return MemoryStatus::driver_error;}
    return MemoryStatus::ok;
  }
  MemoryStatus reduce_extrema(NativeExtrema op,DeviceAddress dst,DeviceAddress src,std::size_t bytes)override{
    if(!valid_native_extrema(op))return MemoryStatus::invalid;
    const auto width=extrema_width(op);
    if(!bytes||bytes>reduction_max_bytes||bytes%width||dst%width||src%width||
       (dst>=src?dst-src:src-dst)<bytes)return MemoryStatus::invalid;
    auto rc=prepare_extrema();if(rc!=MemoryStatus::ok)return rc;
    auto count=static_cast<std::uint32_t>(bytes/width),minimum=static_cast<std::uint32_t>(op)&1u;
    void* params[]{&dst,&src,&count,&minimum};
    return invoke([&]{return kernel_launch(width==8?extrema_f64_fn:extrema_f32_fn,(count+255)/256,1,1,256,1,1,0,nullptr,params,nullptr);});
  }
  MemoryStatus prepare_reduce_f64()override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(reduction_f64_fn)return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    auto rc=invoke([&]{return module_load(&reduction_f64_module,bounded_add_f64_ptx);});
    if(rc!=MemoryStatus::ok||!reduction_f64_module){
      if(poisoned||reduction_f64_module)return MemoryStatus::driver_error;
      return MemoryStatus::unavailable;
    }
    rc=invoke([&]{return function_get(&reduction_f64_fn,reduction_f64_module,"rf_add_f64");});
    if(rc!=MemoryStatus::ok||!reduction_f64_fn){poisoned=true;return MemoryStatus::driver_error;}
    return MemoryStatus::ok;
  }
  MemoryStatus reduce_f64_on_stream(DeviceAddress dst,DeviceAddress src,std::size_t bytes,NativeObject stream){
    if(!bytes||bytes>reduction_max_bytes||bytes%8||dst%8||src%8||
       (dst>=src?dst-src:src-dst)<bytes)return MemoryStatus::invalid;
    auto rc=prepare_reduce_f64();if(rc!=MemoryStatus::ok)return rc;
    auto count=static_cast<std::uint32_t>(bytes/8);
    void* params[]{&dst,&src,&count};
    return invoke([&]{return kernel_launch(reduction_f64_fn,(count+255)/256,1,1,256,1,1,0,reinterpret_cast<void*>(stream),params,nullptr);});
  }
  MemoryStatus reduce_add_f64(DeviceAddress dst,DeviceAddress src,std::size_t bytes)override{
    return reduce_f64_on_stream(dst,src,bytes,0);
  }
  MemoryStatus prepare_reduce_f32()override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(reduction_fn)return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    // Fixed bounded kernel; the remote peer cannot supply PTX or select
    // launch dimensions. Cached for the lifetime of this private context.
    // Shared exact source with the server-side footprint classifier.
    auto status=invoke([&]{return module_load(&reduction_module,bounded_add_f32_ptx);});
    if(status!=MemoryStatus::ok||!reduction_module){poisoned=true;return MemoryStatus::driver_error;}
    status=invoke([&]{return function_get(&reduction_fn,reduction_module,"rf_add_f32");});
    if(status!=MemoryStatus::ok||!reduction_fn){poisoned=true;return MemoryStatus::driver_error;}
    return MemoryStatus::ok;
  }
  MemoryStatus reduce_on_stream(DeviceAddress dst,DeviceAddress src,std::size_t bytes,NativeObject stream){
    if(!bytes||bytes>reduction_max_bytes||bytes%4||dst%4||src%4)return MemoryStatus::invalid;
    auto status=prepare_reduce_f32();if(status!=MemoryStatus::ok)return status;
    auto count=static_cast<std::uint32_t>(bytes/4);
    void* params[]{&dst,&src,&count};
    return invoke([&]{return kernel_launch(reduction_fn,(count+255)/256,1,1,256,1,1,0,reinterpret_cast<void*>(stream),params,nullptr);});
  }
  MemoryStatus reduce_add_f32(DeviceAddress dst,DeviceAddress src,std::size_t bytes)override{
    return reduce_on_stream(dst,src,bytes,0);
  }
  MemoryStatus reduce_add_f32_completed(DeviceAddress dst,DeviceAddress src,std::size_t bytes)override{
    auto rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return rc;
    rc=reduce_on_stream(dst,src,bytes,reinterpret_cast<NativeObject>(peer_stream));
    if(rc==MemoryStatus::unavailable)return rc; // no kernel launch
    if(rc==MemoryStatus::ok)rc=invoke([&]{return stream_sync(peer_stream);});
    if(rc!=MemoryStatus::ok)poisoned=true;
    return rc;
  }
  MemoryStatus reduce_add_f32_tracked(DeviceAddress dst,DeviceAddress src,std::size_t bytes,NativeObject stream,std::uint64_t ticket)override{
    if(!stream||!ticket||!bytes||bytes>reduction_max_bytes||bytes%4||dst%4||src%4)return MemoryStatus::invalid;
    auto rc=prepare_reduce_f32();if(rc!=MemoryStatus::ok)return rc;
    return track_device_work(stream,ticket,[&]{return reduce_on_stream(dst,src,bytes,stream);});
  }
  MemoryStatus load_ptx(std::string_view text,NativeObject& out) override{
    if(!module_load||!module_unload||!function_get||!param_info||!kernel_launch)return MemoryStatus::unavailable;
    std::string terminated(text);void* m=nullptr;
    auto s=invoke([&]{return module_load(&m,terminated.c_str());});
    out=reinterpret_cast<NativeObject>(m);return s;
  }
  MemoryStatus load_image(ImageKind kind,std::span<const std::uint8_t> image,NativeObject& out) override{
    if(!valid_module_image(kind,image))return MemoryStatus::invalid;
    if(!module_load||!module_unload||!function_get||!param_info||!kernel_launch)return MemoryStatus::unavailable;
    void* m=nullptr;
    auto s=invoke([&]{return module_load(&m,image.data());});
    out=reinterpret_cast<NativeObject>(m);return s;
  }
  MemoryStatus unload_module(NativeObject m) override{
    return module_unload?invoke([&]{return module_unload(reinterpret_cast<void*>(m));}):MemoryStatus::unavailable;
  }
  MemoryStatus get_function(NativeObject m,std::string_view name,NativeObject& out) override{
    if(!function_get)return MemoryStatus::unavailable;
    std::string terminated(name);void* fn=nullptr;
    auto s=invoke([&]{return function_get(&fn,reinterpret_cast<void*>(m),terminated.c_str());});
    out=reinterpret_cast<NativeObject>(fn);return s;
  }
  MemoryStatus parameter_info(NativeObject fn,std::size_t index,ParameterInfo& out) override{
    if(!param_info)return MemoryStatus::unavailable;
    if(index>max_kernel_args)return MemoryStatus::invalid;
    std::size_t offset=0,size=0;int rc=-1;
    auto s=invoke([&]{rc=param_info(reinterpret_cast<void*>(fn),index,&offset,&size);return rc==1?0:rc;});
    if(s!=MemoryStatus::ok)return s;
    if(rc==1){out={0,0};return MemoryStatus::ok;}
    if(!size)return MemoryStatus::driver_error;
    out={offset,size};return MemoryStatus::ok;
  }
  MemoryStatus launch(NativeObject fn,NativeObject stream,LaunchShape shape,std::span<const KernelArg> args) override{
    if(!param_info||!kernel_launch||args.size()>max_kernel_args)return MemoryStatus::unavailable;
    std::array<std::uint8_t,max_kernel_args> byte{};
    std::array<std::uint16_t,max_kernel_args> half{};
    std::array<std::uint64_t,max_kernel_args> wide{};
    std::array<std::uint32_t,max_kernel_args> narrow{};
    std::array<void*,max_kernel_args> pointers{};
    auto function=reinterpret_cast<void*>(fn);
    // Query real CUDA parameter sizes before allowing the driver to read host buffers.
    return invoke([&]{
      for(std::size_t i=0;i<args.size();++i){
        std::size_t offset=0,size=0;
        if(param_info(function,i,&offset,&size)!=0)return 1;
        if(args[i].kind==ArgKind::u8){if(size!=1)return 1;byte[i]=static_cast<std::uint8_t>(args[i].value);pointers[i]=&byte[i];}
        else if(args[i].kind==ArgKind::u16){if(size!=2)return 1;half[i]=static_cast<std::uint16_t>(args[i].value);pointers[i]=&half[i];}
        else if(args[i].kind==ArgKind::u32){if(size!=4)return 1;narrow[i]=static_cast<std::uint32_t>(args[i].value);pointers[i]=&narrow[i];}
        else {if(size!=8)return 1;wide[i]=args[i].value;pointers[i]=&wide[i];}
      }
      std::size_t offset=0,size=0;
      // CUDA_ERROR_INVALID_VALUE (1) denotes an out-of-range parameter index.
      if(param_info(function,args.size(),&offset,&size)!=1)return 1;
      return kernel_launch(function,shape.grid[0],shape.grid[1],shape.grid[2],shape.block[0],shape.block[1],shape.block[2],shape.shared_bytes,reinterpret_cast<void*>(stream),pointers.data(),nullptr);
    });
  }
  MemoryStatus context_uuid(DeviceUuid& out) override{
    if(!uuid||!current_device)return MemoryStatus::unavailable;
    NativeUuid native{};int actual=0;
    auto status=invoke([&]{auto rc=current_device(&actual);return rc?rc:uuid(&native,actual);});
    if(status!=MemoryStatus::ok)return status;
    DeviceUuid result{};for(std::size_t i=0;i<result.size();++i)result[i]=static_cast<std::uint8_t>(native.bytes[i]);
    if(!valid_uuid(result))return MemoryStatus::driver_error;
    out=result;return MemoryStatus::ok;
  }
  MemoryStatus gpu_location(GpuLocation& out)override{
    if(!pci_bus_id)return MemoryStatus::unavailable;
    GpuLocation value{};
    auto status=context_uuid(value.uuid);if(status!=MemoryStatus::ok)return status;
    std::array<char,32> bus{};
    status=invoke([&]{return pci_bus_id(bus.data(),static_cast<int>(bus.size()),device);});
    if(status!=MemoryStatus::ok)return status;
    if(!bus[0]||std::find(bus.begin(),bus.end(),'\0')==bus.end())return MemoryStatus::driver_error;
    for(std::size_t i=0;i<bus.size();++i)value.pci_bus_id[i]=static_cast<std::uint8_t>(bus[i]);
    out=value;return MemoryStatus::ok;
  }
  MemoryStatus gpu_topology(const DeviceUuid& target,GpuTopology& out)override{
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    GpuTopology value{};
#ifdef __linux__
    GpuLocation location{};
    auto status=gpu_location(location);
    if(status==MemoryStatus::driver_error)return status;
    if(status==MemoryStatus::ok){
      // Only a canonical BDF returned by the local driver may select sysfs.
      std::string bus(reinterpret_cast<const char*>(location.pci_bus_id.data()));
      bool valid=bus.size()==12;
      for(std::size_t i=0;valid&&i<bus.size();++i){
        const auto c=bus[i];const bool hex=(c>='0'&&c<='9')||(c>='a'&&c<='f')||(c>='A'&&c<='F');
        valid=i==4||i==7?c==':':i==10?c=='.':hex;
      }
      if(valid){
        const auto base="/sys/bus/pci/devices/"+bus+"/";
        auto integer=[&](const char* name,std::uint32_t max){
          std::ifstream file(base+name);file.imbue(std::locale::classic());long long n=-1;
          if(file>>n&&n>=0&&static_cast<unsigned long long>(n)<=max)return static_cast<std::uint32_t>(n);
          return topology_unknown;
        };
        value.numa=integer("numa_node",0x7fffffffu);
        auto width=integer("current_link_width",64);
        if(width!=0)value.pcie_width=width;
        std::ifstream speed(base+"current_link_speed");speed.imbue(std::locale::classic());
        double rate=0;std::string unit;
        if(speed>>rate>>unit&&unit=="GT/s"&&rate>0&&rate<=256)
          value.pcie_mgtps=static_cast<std::uint32_t>(rate*1000+0.5);
      }
    }
#endif
    if(valid_uuid(target)&&device_count&&device_get&&uuid&&can_access_peer){
      int count=0;
      // These are read-only device queries. Missing target or unsupported
      // attribute remains unknown; no context creation or peer enabling.
      if(device_count(&count)==0&&count>=0&&count<=static_cast<int>(max_devices)){
        for(int ordinal=0;ordinal<count;++ordinal){
          int candidate=0;NativeUuid native{};
          if(device_get(&candidate,ordinal)!=0||uuid(&native,candidate)!=0||candidate==device)continue;
          DeviceUuid id{};for(std::size_t i=0;i<id.size();++i)id[i]=static_cast<std::uint8_t>(native.bytes[i]);
          if(id!=target)continue;
          int access=-1;
          if(can_access_peer(&access,device,candidate)==0&&(access==0||access==1))
            value.peer_access=static_cast<std::uint32_t>(access);
          if(value.peer_access==1&&p2p_attribute){
            // CU_DEVICE_P2P_ATTRIBUTE_PERFORMANCE_RANK=1, NATIVE_ATOMIC_SUPPORTED=3.
            int rank=-1,atomics=-1;
            if(p2p_attribute(&rank,1,device,candidate)==0&&rank>=0)value.performance_rank=static_cast<std::uint32_t>(rank);
            if(p2p_attribute(&atomics,3,device,candidate)==0&&(atomics==0||atomics==1))value.native_atomics=static_cast<std::uint32_t>(atomics);
          }
          break;
        }
      }
    }
    out=value;return MemoryStatus::ok;
  }
  MemoryStatus nvlink_topology(const DeviceUuid& target,NvlinkTopology& out)override{
    DeviceUuid source{};
    auto status=context_uuid(source);if(status!=MemoryStatus::ok)return status;
    return cuda_detail::query_nvlink(source,target,out);
  }
  MemoryStatus reset_context() override{
    session_budget.cancel_wait();
    if(poisoned||!ctx||!create_context||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    // Synchronize before destroying the private server context. Do not create
    // another context if teardown failed; caller must terminate this session.
    if(synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(!release_scratch_pool()||!release_peer_stream()||!release_copies())return MemoryStatus::driver_error;
    if(use_staging&&(!release_downloads()||!release_uploads()||!release_staging()))return MemoryStatus::driver_error;
    if(destroy(ctx)!=0){poisoned=true;return MemoryStatus::driver_error;}
    ctx=nullptr;reduction_module=nullptr;reduction_fn=nullptr;narrow_module=nullptr;narrow_fn=nullptr;reduction_f64_module=nullptr;reduction_f64_fn=nullptr;extrema_module=extrema_f32_fn=extrema_f64_fn=nullptr;arithmetic_module=nullptr;arithmetic_fns.fill(nullptr);integer_module=nullptr;integer_fns.fill(nullptr);integer_avg_module=nullptr;integer_avg_fns.fill(nullptr);
    gdr_aead_module=gdr_xor_fn=gdr_partial_fn=gdr_tag_fn=gdr_verify_fn=nullptr;gdr_aead_validated=gdr_aead_rejected=false;
    if(create_context(&ctx,0,device)!=0){poisoned=true;return MemoryStatus::driver_error;}
    Context popped=nullptr;
    if(pop(&popped)!=0||popped!=ctx){poisoned=true;return MemoryStatus::driver_error;}
    return MemoryStatus::ok;
  }
  MemoryStatus memory_info(MemoryInfo& out) override{
    if(!mem_info)return MemoryStatus::unavailable;
    std::size_t free=0,total=0;
    auto s=invoke([&]{return mem_info(&free,&total);});
    if(s==MemoryStatus::ok){if(free>total||!total)return MemoryStatus::driver_error;out={free,total};}
    return s;
  }
  MemoryStatus allocate(std::size_t n,DeviceAddress& out) override{return invoke([&]{return alloc(&out,n);});}
  MemoryStatus free(DeviceAddress p) override{return invoke([&]{return release(p);});}
  bool ordered_allocator_supported()const noexcept override{
    return memory_pools_supported&&alloc_from_pool&&free_async&&pool_create&&pool_destroy&&scoped_peer_supported();
  }
  MemoryStatus prepare_scratch_pool(){
    if(scratch_pool)return MemoryStatus::ok;
    PoolProps props{};props.location.id=device;
    int raw=-1;
    auto rc=invoke([&]{raw=pool_create(&scratch_pool,&props);return 0;});
    if(rc==MemoryStatus::ok&&!scratch_pool){
      if(raw==801){memory_pools_supported=false;return MemoryStatus::unavailable;}
      if(raw==2)return MemoryStatus::limit;
    }
    if(rc!=MemoryStatus::ok||raw!=0||!scratch_pool){poisoned=true;return MemoryStatus::driver_error;}
    return MemoryStatus::ok;
  }
  bool release_scratch_pool(){
    if(!scratch_pool)return true;
    if(invoke([&]{return pool_destroy(scratch_pool);})!=MemoryStatus::ok){poisoned=true;return false;}
    scratch_pool=nullptr;return true;
  }
  MemoryStatus allocate_ordered(std::size_t n,DeviceAddress& out)override{
    out=0;
    if(poisoned)return MemoryStatus::driver_error;
    if(!ordered_allocator_supported())return MemoryStatus::unavailable;
    auto rc=prepare_scratch_pool();if(rc!=MemoryStatus::ok)return rc;
    rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return rc;
    int raw=-1;
    // Preserve the CUDA result separately from context push/pop success.
    rc=invoke([&]{raw=alloc_from_pool(&out,n,scratch_pool,peer_stream);return 0;});
    if(rc==MemoryStatus::ok&&!out){
      if(raw==2)return MemoryStatus::limit; // CUDA_ERROR_OUT_OF_MEMORY
      if(raw==801){memory_pools_supported=false;return MemoryStatus::unavailable;} // CUDA_ERROR_NOT_SUPPORTED
    }
    if(rc!=MemoryStatus::ok||raw!=0||!out){poisoned=true;return MemoryStatus::driver_error;}
    // The wire handle can be used from any later stream, so wait for
    // positive allocation completion before publishing it.
    rc=invoke([&]{return stream_sync(peer_stream);});
    if(rc!=MemoryStatus::ok)poisoned=true;
    return rc;
  }
  MemoryStatus free_ordered(DeviceAddress p)override{
    if(poisoned||!p||!free_async)return MemoryStatus::driver_error;
    auto rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return MemoryStatus::driver_error;
    rc=invoke([&]{auto result=free_async(p,peer_stream);return result?result:stream_sync(peer_stream);});
    if(rc!=MemoryStatus::ok)poisoned=true;
    return rc;
  }
  MemoryStatus peer_upload_completed(DeviceAddress p,std::span<const std::uint8_t> b)override{
    if(b.empty())return MemoryStatus::ok;
    if(poisoned)return MemoryStatus::driver_error;
    if(!use_staging||!htd_async||!scoped_peer_supported())return MemoryStatus::unavailable;
    auto rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return rc;
    if(!ensure_staging())return poisoned?MemoryStatus::driver_error:MemoryStatus::unavailable;
    for(std::size_t offset=0;offset<b.size();){
      auto chunk=staging.bytes().first(std::min(staging.bytes().size(),b.size()-offset));
      if(chunk.empty()){poisoned=true;return MemoryStatus::driver_error;}
      std::memcpy(chunk.data(),b.data()+offset,chunk.size());
      rc=invoke([&]{
        auto result=htd_async(p+offset,chunk.data(),chunk.size(),peer_stream);
        return result?result:stream_sync(peer_stream);
      });
      if(rc!=MemoryStatus::ok){staging.mark_uncertain();poisoned=true;return MemoryStatus::driver_error;}
      offset+=chunk.size();
    }
    sync_idle_since=StagingClock::now();return MemoryStatus::ok;
  }
  MemoryStatus peer_download_pipeline(DeviceAddress p,std::size_t n,const PeerDownloadSink& sink)override{
    static_assert(peer_pipeline_workspace<=PinnedBudget::chunk);
    if(poisoned)return MemoryStatus::driver_error;
    if(n<=peer_pipeline_chunk||n>PinnedBudget::chunk||!use_staging||!dth_async||!scoped_peer_supported())return MemoryStatus::unavailable;
    auto rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return rc;
    if(!ensure_staging())return poisoned?MemoryStatus::driver_error:MemoryStatus::unavailable;
    auto quarantine=[&](MemoryStatus result){
      if(result!=MemoryStatus::ok){staging.mark_uncertain();poisoned=true;return MemoryStatus::driver_error;}
      return result;
    };
    rc=peer_download_pingpong(staging.bytes(),n,
      [&](std::size_t off,std::span<std::uint8_t> chunk){
        return quarantine(invoke([&]{return dth_async(chunk.data(),p+off,chunk.size(),peer_stream);}));
      },
      [&]{return quarantine(invoke([&]{return stream_sync(peer_stream);}));},
      sink);
    if(!poisoned)sync_idle_since=StagingClock::now();
    return rc;
  }
  MemoryStatus peer_download_completed(DeviceAddress p,std::span<std::uint8_t> b)override{
    if(b.empty())return MemoryStatus::ok;
    if(poisoned)return MemoryStatus::driver_error;
    if(!use_staging||!dth_async||!scoped_peer_supported())return MemoryStatus::unavailable;
    auto rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return rc;
    if(!ensure_staging())return poisoned?MemoryStatus::driver_error:MemoryStatus::unavailable;
    for(std::size_t offset=0;offset<b.size();){
      auto chunk=staging.bytes().first(std::min(staging.bytes().size(),b.size()-offset));
      if(chunk.empty()){poisoned=true;return MemoryStatus::driver_error;}
      rc=invoke([&]{
        auto result=dth_async(chunk.data(),p+offset,chunk.size(),peer_stream);
        return result?result:stream_sync(peer_stream);
      });
      if(rc!=MemoryStatus::ok){staging.mark_uncertain();poisoned=true;return MemoryStatus::driver_error;}
      std::memcpy(b.data()+offset,chunk.data(),chunk.size());offset+=chunk.size();
    }
    sync_idle_since=StagingClock::now();return MemoryStatus::ok;
  }
  MemoryStatus upload(DeviceAddress p,std::span<const std::uint8_t> b)override{
    if(!use_staging)return invoke([&]{return htd(p,b.data(),b.size());});
    if(b.empty())return MemoryStatus::ok;
    if(!ensure_staging())return MemoryStatus::unavailable;
    for(std::size_t offset=0;offset<b.size();){
      auto chunk=staging.bytes().first(std::min(staging.bytes().size(),b.size()-offset));
      std::memcpy(chunk.data(),b.data()+offset,chunk.size());
      // A pinned HtoD synchronous API may still return before DMA completes.
      // Fence before reusing the staging bytes.
      auto rc=invoke([&]{return htd(p+offset,chunk.data(),chunk.size());});
      if(rc!=MemoryStatus::ok||synchronize_context()!=MemoryStatus::ok){staging.mark_uncertain();return MemoryStatus::driver_error;}
      offset+=chunk.size();
    }
    sync_idle_since=StagingClock::now();
    return MemoryStatus::ok;
  }
  MemoryStatus download(DeviceAddress p,std::span<std::uint8_t> b)override{
    if(!use_staging)return invoke([&]{return dth(b.data(),p,b.size());});
    if(b.empty())return MemoryStatus::ok;
    if(!ensure_staging())return MemoryStatus::unavailable;
    for(std::size_t offset=0;offset<b.size();){
      auto chunk=staging.bytes().first(std::min(staging.bytes().size(),b.size()-offset));
      auto rc=invoke([&]{return dth(chunk.data(),p+offset,chunk.size());});
      if(rc!=MemoryStatus::ok||synchronize_context()!=MemoryStatus::ok){staging.mark_uncertain();return MemoryStatus::driver_error;}
      std::memcpy(b.data()+offset,chunk.data(),chunk.size());
      offset+=chunk.size();
    }
    sync_idle_since=StagingClock::now();
    return MemoryStatus::ok;
  }
  MemoryStatus copy(DeviceAddress d,DeviceAddress s,std::size_t n)override{return invoke([&]{return dtd(d,s,n);});}
  MemoryStatus prepare_gdr_aead()override{
#ifdef RINFABRIC_HAVE_GDR_AEAD
    if(poisoned||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(gdr_xor_fn&&gdr_partial_fn&&gdr_tag_fn&&gdr_verify_fn)return MemoryStatus::ok;
    if(!module_load||!module_unload||!function_get||!kernel_launch||!context_sync)return MemoryStatus::unavailable;
    auto status=invoke([&]{return module_load(&gdr_aead_module,cuda_detail::gdr_aead_ptx);});
    if(status==MemoryStatus::ok&&gdr_aead_module){
      status=invoke([&]{return function_get(&gdr_xor_fn,gdr_aead_module,"rf_gdr_xor");});
      if(status==MemoryStatus::ok)status=invoke([&]{return function_get(&gdr_partial_fn,gdr_aead_module,"rf_gdr_partial");});
      if(status==MemoryStatus::ok)status=invoke([&]{return function_get(&gdr_tag_fn,gdr_aead_module,"rf_gdr_tag");});
      if(status==MemoryStatus::ok)status=invoke([&]{return function_get(&gdr_verify_fn,gdr_aead_module,"rf_gdr_verify");});
      if(status==MemoryStatus::ok&&gdr_xor_fn&&gdr_partial_fn&&gdr_tag_fn&&gdr_verify_fn)return status;
    }
    if(poisoned)return MemoryStatus::driver_error;
    if(gdr_aead_module&&invoke([&]{return module_unload(gdr_aead_module);})!=MemoryStatus::ok){poisoned=true;return MemoryStatus::driver_error;}
    gdr_aead_module=gdr_xor_fn=gdr_partial_fn=gdr_tag_fn=gdr_verify_fn=nullptr;
#endif
    return MemoryStatus::unavailable;
  }
  MemoryStatus gdr_aead(DeviceAddress address,std::size_t capacity,std::size_t bytes,std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,bool encrypt)override{
    if(!address||address%4||capacity!=gdr_scratch_bytes||address>std::numeric_limits<DeviceAddress>::max()-capacity||
       !bytes||bytes>gdr_scratch_bytes/2||key.size()!=32||aad.size()!=40)return MemoryStatus::invalid;
    auto status=prepare_gdr_aead();if(status!=MemoryStatus::ok)return status;
    auto scoped=prepare_peer_stream();if(scoped!=MemoryStatus::ok&&scoped!=MemoryStatus::unavailable)return scoped;
    auto* work=scoped==MemoryStatus::ok?peer_stream:nullptr;
    auto fence=[&]{return work?invoke([&]{return stream_sync(work);}):synchronize_context();};
    // Kernel parameter storage is local to the private owner context.
    struct Secret {
      gdr_aead_detail::Input input{};
      ~Secret(){volatile std::uint8_t* p=input.key;for(unsigned i=0;i<32;++i)p[i]=0;}
    } secret;
    std::copy(key.begin(),key.end(),secret.input.key);
    std::copy(aad.begin(),aad.end(),secret.input.aad);
    auto n=static_cast<std::uint32_t>(bytes);
    auto flag=address+capacity-4;
    void* params[]{&address,&n,&secret.input,&flag};
    const unsigned blocks=(n+63)/64;
    auto run=[&](void* fn,unsigned grid,unsigned threads){
      auto rc=invoke([&]{return kernel_launch(fn,grid,1,1,threads,1,1,0,work,params,nullptr);});
      if(rc==MemoryStatus::ok)rc=fence();
      if(rc!=MemoryStatus::ok)poisoned=true;
      return rc;
    };
    auto mac=[&](void* final_fn){
      // Same private stream orders partial and final kernels.
      // Only fence that stream after final completion.
      constexpr unsigned threads=gdr_aead_detail::reduce_threads;
      const unsigned groups=(gdr_aead_detail::segments(n)+threads-1)/threads;
      auto rc=invoke([&]{
        int result=kernel_launch(gdr_partial_fn,groups,1,1,threads,1,1,0,work,params,nullptr);
        return result?result:kernel_launch(final_fn,1,1,1,threads,1,1,0,work,params,nullptr);
      });
      if(rc==MemoryStatus::ok)rc=fence();
      if(rc!=MemoryStatus::ok)poisoned=true;
      return rc;
    };
    if(!encrypt){
      status=mac(gdr_verify_fn);if(status!=MemoryStatus::ok)return status;
      std::uint32_t verified=0;
      status=invoke([&]{return dth(&verified,flag,sizeof(verified));});
      if(status!=MemoryStatus::ok){poisoned=true;return status;}
      // Neither plaintext nor a user allocation is touched on tag failure.
      if(verified!=1)return MemoryStatus::invalid;
    }
    status=run(gdr_xor_fn,(blocks+127)/128,128);if(status!=MemoryStatus::ok)return status;
    return encrypt?mac(gdr_tag_fn):MemoryStatus::ok;
  }
  MemoryStatus validate_gdr_aead(DeviceAddress address,std::size_t capacity)override{
    if(gdr_aead_validated)return MemoryStatus::ok;
    if(gdr_aead_rejected)return MemoryStatus::unavailable;
    auto rc=prepare_gdr_aead();if(rc!=MemoryStatus::ok)return rc;
    // Independently generated known-answer vector: zero nonce,
    // key 0..31, AAD 0..39, plaintext 0..64.
    constexpr std::array<std::uint8_t,81> expected{
      24,185,64,50,169,227,160,214,27,104,86,106,163,78,64,40,232,160,225,230,245,184,77,75,244,225,230,9,54,40,107,67,
      82,41,42,78,245,203,26,122,181,168,114,15,72,35,46,19,171,145,196,109,234,104,111,249,53,19,112,68,13,168,100,242,2,
      246,235,111,131,250,208,159,179,149,190,242,197,49,61,226,151};
    std::array<std::uint8_t,32> key{};std::array<std::uint8_t,40> aad{};
    std::array<std::uint8_t,65> plain{},decoded{};std::array<std::uint8_t,81> wire{};
    for(unsigned i=0;i<key.size();++i)key[i]=static_cast<std::uint8_t>(i);
    for(unsigned i=0;i<aad.size();++i)aad[i]=static_cast<std::uint8_t>(i);
    for(unsigned i=0;i<plain.size();++i)plain[i]=static_cast<std::uint8_t>(i);
    auto transform=[&](bool encrypt){return gdr_aead(address,capacity,plain.size(),key,aad,encrypt);};
    auto put=[&](auto& data){auto rc=invoke([&]{return htd(address,data.data(),data.size());});return rc==MemoryStatus::ok?synchronize_context():rc;};
    auto get=[&](auto& data){return invoke([&]{return dth(data.data(),address,data.size());});};
    auto reject=[&]{gdr_aead_rejected=true;return MemoryStatus::unavailable;};
    if(put(plain)!=MemoryStatus::ok||transform(true)!=MemoryStatus::ok||get(wire)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(wire!=expected)return reject();
    wire.back()^=1;if(put(wire)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    rc=transform(false);if(rc==MemoryStatus::driver_error)return rc;
    if(rc!=MemoryStatus::invalid)return reject();
    std::array<std::uint8_t,81> unchanged{};
    if(get(unchanged)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(unchanged!=wire)return reject();
    wire=expected;if(put(wire)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    rc=transform(false);if(rc==MemoryStatus::driver_error)return rc;
    if(rc!=MemoryStatus::ok)return reject();
    if(get(decoded)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(decoded!=plain)return reject();
    // A second independent known-answer tag crosses several 64-block
    // segments, including a partial final ciphertext block.
    constexpr std::array<std::uint8_t,16> multi_tag{28,2,145,102,9,240,57,190,156,84,27,156,40,252,93,12};
    std::array<std::uint8_t,4097> multi{},roundtrip{};
    std::array<std::uint8_t,16> actual_tag{};
    for(auto& x:key)x^=0x80;
    for(unsigned i=0;i<multi.size();++i)multi[i]=static_cast<std::uint8_t>(i);
    if(put(multi)!=MemoryStatus::ok||gdr_aead(address,capacity,multi.size(),key,aad,true)!=MemoryStatus::ok||
       invoke([&]{return dth(actual_tag.data(),address+multi.size(),actual_tag.size());})!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(actual_tag!=multi_tag)return reject();
    if(gdr_aead(address,capacity,multi.size(),key,aad,false)!=MemoryStatus::ok||get(roundtrip)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(roundtrip!=multi)return reject();
    gdr_aead_validated=true;return MemoryStatus::ok;
  }
  bool gdr_supported()const noexcept override{
#ifdef __linux__
    return !poisoned&&gdr_device_supported&&range_handle&&pointer_set&&flush_gdr&&context_sync;
#else
    return false;
#endif
  }
  MemoryStatus gdr_allocate(GdrRegion& r)override{
#ifdef __linux__
    if(!gdr_supported())return MemoryStatus::unavailable;
    int result=999;
    auto status=invoke([&]{
      result=alloc(&r.address,gdr_scratch_bytes);if(result)return 0;
      r.capacity=gdr_scratch_bytes;unsigned sync=1;
      result=pointer_set(&sync,6,r.address); // CU_POINTER_ATTRIBUTE_SYNC_MEMOPS
      if(!result)result=range_handle(&r.fd,r.address,r.capacity,1,0); // DMA_BUF_FD
      if(!result&&(r.fd<0||fcntl(r.fd,F_SETFD,FD_CLOEXEC)!=0))result=999;
      if(result){
        if(r.fd>=0){::close(r.fd);r.fd=-1;}
        if(release(r.address)==0){r.address=0;r.capacity=0;}else r.uncertain=true;
      }
      return 0;
    });
    if(status!=MemoryStatus::ok||r.uncertain||(result&&r.address)){r.uncertain=true;poisoned=true;return MemoryStatus::driver_error;}
    if(result)return result==2?MemoryStatus::limit:MemoryStatus::unavailable;
    return r.address&&r.fd>=0?MemoryStatus::ok:MemoryStatus::driver_error;
#else
    return MemoryStatus::unavailable;
#endif
  }
  MemoryStatus gdr_flush()override{
#ifdef __linux__
    if(!gdr_supported())return MemoryStatus::unavailable;
    return invoke([&]{return flush_gdr(0,100);}); // current context, to owner
#else
    return MemoryStatus::unavailable;
#endif
  }
  MemoryStatus gdr_release(GdrRegion& r)override{
#ifdef __linux__
    if(r.uncertain||!r.address)return MemoryStatus::driver_error;
    // Called only after successful MR deregistration / no MR registration.
    if(r.fd>=0){::close(r.fd);r.fd=-1;}
    auto rc=invoke([&]{return release(r.address);});
    if(rc==MemoryStatus::ok){r.address=0;r.capacity=0;}
    else{r.uncertain=true;poisoned=true;}
    return rc;
#else
    return MemoryStatus::unavailable;
#endif
  }
  bool ipc_supported()const noexcept override{
#ifdef __linux__
    return !poisoned&&ipc_device_supported&&ipc.available()&&context_sync;
#else
    return false;
#endif
  }
#ifdef __linux__
  MemoryStatus ipc_transfer(DeviceAddress user,std::size_t n,int& fd,bool importing,int& result){
    auto rc=clear_async?prepare_peer_stream():MemoryStatus::unavailable;
    if(rc!=MemoryStatus::ok&&rc!=MemoryStatus::unavailable)return rc;
    if(rc==MemoryStatus::ok){
      // VMM setup, initialization, copy and fence all run while the
      // owner context is current. Never unmap before the stream fence.
      return invoke([&]{
        result=ipc.transfer(device,user,n,fd,importing,
          [&](DeviceAddress dst,DeviceAddress src,std::size_t bytes){return dtd_async(dst,src,bytes,peer_stream);},
          [&]{return stream_sync(peer_stream);},
          [&](DeviceAddress dst,unsigned char value,std::size_t bytes){return clear_async(dst,value,bytes,peer_stream);});
        return 0;
      });
    }
    return invoke([&]{result=ipc.transfer(device,user,n,fd,importing,dtd,context_sync,ipc.clear);return 0;});
  }
#endif
  MemoryStatus ipc_export(DeviceAddress src,std::size_t n,int& fd)override{
#ifdef __linux__
    if(!ipc_supported())return MemoryStatus::unavailable;
    int result=999;
    auto status=ipc_transfer(src,n,fd,false,result);
    if(status==MemoryStatus::ok&&result==0)return MemoryStatus::ok;
    if(fd>=0){::close(fd);fd=-1;}
    if(status==MemoryStatus::ok&&(result==801||result==800))return MemoryStatus::unavailable;
    if(status==MemoryStatus::ok&&result==2)return MemoryStatus::limit;
    poisoned=true;return MemoryStatus::driver_error;
#else
    return MemoryStatus::unavailable;
#endif
  }
  MemoryStatus ipc_import(DeviceAddress dst,std::size_t n,int fd)override{
#ifdef __linux__
    if(!ipc_supported())return MemoryStatus::unavailable;
    int result=999;
    auto status=ipc_transfer(dst,n,fd,true,result);
    if(status==MemoryStatus::ok&&result==0)return MemoryStatus::ok;
    poisoned=true;return MemoryStatus::driver_error;
#else
    return MemoryStatus::unavailable;
#endif
  }
  bool native_peer_stream_supported()const noexcept override{return peer_copy_async&&can_access_peer&&scoped_peer_supported();}
  MemoryStatus check_peer_access(const CudaMemory* other){
    if(!other||other==this||!can_access_peer)return MemoryStatus::unavailable;
    if(poisoned||other->poisoned||!ctx||!other->ctx||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(device!=other->device){
      int access=0;auto rc=can_access_peer(&access,device,other->device);
      if(rc==801||rc==217)return MemoryStatus::unavailable;
      if(rc!=0||access<0||access>1)return MemoryStatus::driver_error;
      if(!access)return MemoryStatus::unavailable;
    }
    return MemoryStatus::ok;
  }
  // Both pools belong to dedicated session contexts, not the device's
  // default/current pool. Only the authenticated local broker calls
  // this with a live, blocked source. Grant read/write solely to the
  // actual participating peer device; never enumerate/grant all GPUs.
  MemoryStatus authorize_ordered_peer(const MemoryBackend& source,bool dst_ordered,bool src_ordered)override{
    auto* other=dynamic_cast<const CudaMemory*>(&source);
    auto rc=check_peer_access(other);if(rc!=MemoryStatus::ok)return rc;
    if((dst_ordered&&!scratch_pool)||(src_ordered&&!other->scratch_pool))return MemoryStatus::driver_error;
    if(device==other->device)return MemoryStatus::ok;
    if(!pool_get_access||!pool_set_access)return MemoryStatus::unavailable;
    auto prove=[&](void* pool,int peer,int owner_device)->MemoryStatus{
      int supported=0;
      auto raw=can_access_peer(&supported,peer,owner_device);
      if(raw==801||raw==217||(!raw&&!supported))return MemoryStatus::unavailable;
      if(raw||supported!=1)return MemoryStatus::driver_error;
      PoolLocation location{1,peer};
      int flags=0;
      rc=invoke([&]{raw=pool_get_access(&flags,pool,&location);return 0;});
      if(rc!=MemoryStatus::ok)return rc;
      if(raw==801||raw==217||raw==1)return MemoryStatus::unavailable;
      if(raw)return MemoryStatus::driver_error;
      if(flags==3)return MemoryStatus::ok;
      PoolAccess permission{location,3};
      rc=invoke([&]{raw=pool_set_access(pool,&permission,1);return 0;});
      if(rc!=MemoryStatus::ok)return rc;
      if(raw==801||raw==217||raw==1)return MemoryStatus::unavailable;
      if(raw)return MemoryStatus::driver_error;
      flags=0;
      rc=invoke([&]{raw=pool_get_access(&flags,pool,&location);return 0;});
      if(rc!=MemoryStatus::ok)return rc;
      if(raw==801||raw==217||raw==1)return MemoryStatus::unavailable;
      if(raw)return MemoryStatus::driver_error;
      return flags==3?MemoryStatus::ok:MemoryStatus::unavailable;
    };
    if(src_ordered){rc=prove(other->scratch_pool,device,other->device);if(rc!=MemoryStatus::ok)return rc;}
    if(dst_ordered){rc=prove(scratch_pool,other->device,device);if(rc!=MemoryStatus::ok)return rc;}
    return MemoryStatus::ok;
  }
  MemoryStatus copy_peer_completed(const MemoryBackend& source,DeviceAddress dst,DeviceAddress src,std::size_t n)override{
    if(!native_peer_stream_supported())return MemoryStatus::unavailable;
    auto* other=dynamic_cast<const CudaMemory*>(&source);
    auto rc=check_peer_access(other);if(rc!=MemoryStatus::ok)return rc;
    rc=prepare_peer_stream();if(rc!=MemoryStatus::ok)return rc;
    rc=invoke([&]{
      auto result=peer_copy_async(dst,ctx,src,other->ctx,n,peer_stream);
      return result?result:stream_sync(peer_stream);
    });
    if(rc!=MemoryStatus::ok)poisoned=true;
    return rc;
  }
  MemoryStatus copy_peer_from(const MemoryBackend& source,DeviceAddress dst,DeviceAddress src,std::size_t n)override{
    auto* other=dynamic_cast<const CudaMemory*>(&source);
    if(!other||other==this||!peer_copy||!can_access_peer)return MemoryStatus::unavailable;
    if(poisoned||other->poisoned||!ctx||!other->ctx||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    if(device!=other->device){
      int access=0;
      const auto rc=can_access_peer(&access,device,other->device);
      if(rc==801||rc==217)return MemoryStatus::unavailable; // NOT_SUPPORTED / PEER_ACCESS_UNSUPPORTED
      if(rc!=0||access<0||access>1)return MemoryStatus::driver_error;
      if(!access)return MemoryStatus::unavailable;
    }
    // Source owner is blocked by the local broker; native handles are
    // never serialized or given to the remote control client.
    return invoke([&]{return peer_copy(dst,ctx,src,other->ctx,n);});
  }
  MemoryStatus download_async(DeviceAddress src,std::size_t bytes,NativeObject stream,std::uint64_t ticket)override{
    if(!use_staging||!dth_async||!host_alloc||!host_free||!event_query||!event_record||!event_create||!event_destroy)return MemoryStatus::unavailable;
    if(!ticket||!bytes||bytes>PinnedBudget::chunk)return MemoryStatus::invalid;
    if(wave_active&&(!wave_download||!wave_remaining))return MemoryStatus::limit;
    for(bool existing:{true,false})for(auto& slot:downloads){
      if(wave_active&&(!slot.reserved||!slot.pointer||!slot.event))continue;
      if(bool(slot.pointer)!=existing)continue;
      if(slot.quarantined||slot.ticket)continue;
      auto prepared=materialize_staging(slot);
      if(prepared==MemoryStatus::limit)continue;
      if(prepared!=MemoryStatus::ok)return prepared;
      if(wave_active)--wave_remaining;
      slot.ticket=ticket;slot.bytes=bytes;
      auto rc=invoke([&]{return dth_async(slot.pointer,src,bytes,reinterpret_cast<void*>(stream));});
      if(rc!=MemoryStatus::ok){slot.quarantined=true;return rc;}
      rc=invoke([&]{return event_record(slot.event,reinterpret_cast<void*>(stream));});
      if(rc!=MemoryStatus::ok)slot.quarantined=true;
      return rc;
    }
    return MemoryStatus::limit;
  }
  MemoryStatus collect_download(std::uint64_t ticket,std::span<std::uint8_t> out)override{
    for(auto& slot:downloads)if(slot.ticket==ticket&&ticket){
      if(slot.quarantined)return MemoryStatus::driver_error;
      if(out.size()!=slot.bytes)return MemoryStatus::invalid;
      int result=-1;
      auto rc=invoke([&]{result=event_query(slot.event);return result==600?0:result;});
      if(rc!=MemoryStatus::ok){slot.quarantined=true;return rc;}
      if(result==600)return MemoryStatus::not_ready;
      std::memcpy(out.data(),slot.pointer,out.size());
      slot.ticket=0;slot.bytes=0;slot.idle_since=StagingClock::now();
      // Collection has succeeded; retain the payload, report cleanup failure on the next maintenance.
      (void)reclaim_completed_staging(slot);return MemoryStatus::ok;
    }
    return MemoryStatus::invalid;
  }
  // Reclaim only positively completed slots, never an unconsumed download
  // or an unexpired reservation awaiting its first submission. Keep events for reuse.
  template<class Slot> MemoryStatus reclaim_completed_staging(Slot& slot,bool expired=false){
    if(slot.quarantined||!slot.pointer)return MemoryStatus::ok;
    if(!expired&&staging_budget.used()<staging_pressure_bytes())return MemoryStatus::ok;
    if(invoke([&]{return host_free(slot.pointer);})!=MemoryStatus::ok){
      // The driver may have freed before a failed context pop. Never retry.
      slot.quarantined=true;staging_cleanup_failed=true;return MemoryStatus::driver_error;
    }
    slot.pointer=nullptr;
    slot.idle_since={};slot.reserved=false;
    session_budget.release();
    return MemoryStatus::ok;
  }
  template<class Slot> MemoryStatus materialize_staging(Slot& slot,bool precharged=false){
    if(staging_cleanup_failed)return MemoryStatus::driver_error;
    slot.idle_since={};slot.reserved=false;
    if(!slot.pointer){
      if(!precharged&&!session_budget.reserve())return MemoryStatus::limit;
      auto rc=invoke([&]{return host_alloc(&slot.pointer,PinnedBudget::chunk,0);});
      if(rc!=MemoryStatus::ok||!slot.pointer){
        if(slot.pointer)slot.quarantined=true;else session_budget.release();
        return MemoryStatus::driver_error;
      }
    }
    if(!slot.event){
      auto rc=invoke([&]{return event_create(&slot.event,2u);});
      if(rc!=MemoryStatus::ok||!slot.event){slot.quarantined=true;return MemoryStatus::driver_error;}
    }
    return MemoryStatus::ok;
  }
  void cancel_staging_wait()noexcept override{session_budget.cancel_wait();}
  MemoryStatus reserve_staging(bool download,std::uint64_t count)override{
    if(!count||count>8){cancel_staging_wait();return MemoryStatus::invalid;}
    TransferCredits observed{};
    auto rc=transfer_credits(observed);if(rc!=MemoryStatus::ok){cancel_staging_wait();return rc;}
    if((download?!dth_async:!htd_async)){cancel_staging_wait();return MemoryStatus::unavailable;}
    // Select idle slots without mutating them, then charge all missing buffers
    // in one atomic operation. No CUDA call or partial reservation on quota denial.
    auto prepare=[&](auto& slots,auto idle){
      std::array<std::size_t,8> selected{};
      std::size_t ready=0,existing_count=0;
      for(bool existing:{true,false})for(std::size_t i=0;i<slots.size()&&ready<count;++i){
        if(!idle(slots[i])||bool(slots[i].pointer)!=existing)continue;
        selected[ready++]=i;
        if(existing)++existing_count;
      }
      if(ready!=count){cancel_staging_wait();return MemoryStatus::limit;}
      auto admission=session_budget.reserve_ordered_result(ready-existing_count,count+(download?8:0));
      if(admission==PinnedAdmission::quota_limit)return MemoryStatus::limit;
      if(admission==PinnedAdmission::contended)return MemoryStatus::staging_busy;
      for(std::size_t i=existing_count;i<ready;++i){
        auto status=materialize_staging(slots[selected[i]],true);
        if(status==MemoryStatus::ok)continue;
        // The failed slot handles its own charge (quarantine if uncertain).
        // Return charges for unattempted slots and reclaim successful new slots.
        for(std::size_t j=i+1;j<ready;++j)session_budget.release();
        for(std::size_t j=existing_count;j<i;++j)
          if(reclaim_completed_staging(slots[selected[j]],true)!=MemoryStatus::ok)status=MemoryStatus::driver_error;
        return status;
      }
      const auto now=StagingClock::now();
      for(std::size_t i=0;i<ready;++i){
        auto& slot=slots[selected[i]];
        // Publish reservations only after all allocations succeed. Do not renew old ones.
        if(!slot.reserved)slot.idle_since=now;
        slot.reserved=true;
      }
      return MemoryStatus::ok;
    };
    if(download)return prepare(downloads,[](const auto& slot){return !slot.quarantined&&!slot.ticket;});
    return prepare(uploads,[](const auto& slot){return !slot.quarantined&&!slot.busy;});
  }
  MemoryStatus begin_staging_wave(bool download,std::uint64_t count)override{
    if(wave_active||!count||count>8)return MemoryStatus::invalid;
    // Supersede any old, same-direction standalone reservation. Its idle
    // buffers remain charged caches, but must not become extra wave grants.
    auto unreserve=[](auto& slots){for(auto& slot:slots)slot.reserved=false;};
    if(download)unreserve(downloads);else unreserve(uploads);
    auto rc=reserve_staging(download,count);
    if(rc!=MemoryStatus::ok){cancel_staging_wait();return rc;}
    wave_active=true;wave_download=download;wave_remaining=static_cast<std::size_t>(count);
    return MemoryStatus::ok;
  }
  void end_staging_wave()noexcept override{
    if(!wave_active)return;
    // Release unused grants immediately; idle allocations are ordinary
    // charged caches and may be reclaimed by existing pressure maintenance.
    // Never touch active or quarantined DMA buffers.
    auto unreserve=[](auto& slots){for(auto& slot:slots)slot.reserved=false;};
    if(wave_download)unreserve(downloads);else unreserve(uploads);
    wave_remaining=0;wave_active=false;
  }
  MemoryStatus reap_uploads(std::array<std::uint64_t,8>& ids)override{
    ids={};
    std::size_t count=0;
    if(!use_staging)return MemoryStatus::ok;
    if(poisoned)return MemoryStatus::driver_error;
    for(auto& slot:uploads){
      if(slot.quarantined||!slot.busy)continue;
      int result=-1;
      auto rc=invoke([&]{result=event_query(slot.event);return result==600?0:result;});
      if(rc!=MemoryStatus::ok){slot.quarantined=true;return rc;}
      if(result==600)continue;
      if(slot.tracker_ticket)ids[count++]=slot.tracker_ticket;
      slot.tracker_ticket=0;slot.busy=false;
      slot.idle_since=StagingClock::now();
      if(reclaim_completed_staging(slot)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    }
    return MemoryStatus::ok;
  }
  MemoryStatus maintain_idle_staging()override{
    if(!use_staging)return MemoryStatus::ok;
    if(poisoned||staging_cleanup_failed||std::this_thread::get_id()!=owner)return MemoryStatus::driver_error;
    // Only completed or never-submitted reservations have idle timestamps.
    // Active submission clears the timestamp before touching DMA.
    const auto now=StagingClock::now();
    auto over_quota=[&]{return session_budget.used()>session_budget.effective_limit();};
    // Under full global pressure, idle caches must not monopolize the last
    // chunk even when every session is already within its nominal share.
    const bool waiting=staging_budget.has_waiters(now);
    auto saturated=[&]{return waiting||staging_budget.used()>=PinnedBudget::limit;};
    auto reclaimable=[&](const auto& slot){return !(wave_active&&slot.reserved)&&slot.idle_since!=StagingClock::time_point{}&&
      pinned_idle_reclaimable(now-slot.idle_since,slot.reserved,staging_idle_timeout(),over_quota()||saturated());};
    for(auto& slot:uploads)if(!slot.busy&&reclaimable(slot)){
      if(reclaim_completed_staging(slot,true)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    }
    for(auto& slot:downloads)if(!slot.ticket&&reclaimable(slot)){
      if(reclaim_completed_staging(slot,true)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    }
    if(sync_idle_since!=StagingClock::time_point{}&&(now-sync_idle_since>=staging_idle_timeout()||over_quota()||saturated())){
      sync_idle_since={};
      if(!staging.close([&](void* p){return invoke([&]{return host_free(p);})==MemoryStatus::ok;}))return MemoryStatus::driver_error;
    }
    if(poisoned)return MemoryStatus::driver_error;
    return MemoryStatus::ok;
  }
  MemoryStatus transfer_credits(TransferCredits& out)override{
    out={};
    if(!use_staging||!host_alloc||!host_free||!event_query||!event_record||!event_create||!event_destroy)return MemoryStatus::unavailable;
    if(poisoned)return MemoryStatus::driver_error;
    auto maintenance=maintain_idle_staging();if(maintenance!=MemoryStatus::ok)return maintenance;
    // Count already allocated, reusable slots separately from potential new
    // allocations. Global budget is shared, so this is a snapshot, not a grant.
    std::uint64_t upload_ready=0,download_ready=0,upload_new=0,download_new=0;
    if(htd_async)for(auto& slot:uploads){
      if(slot.quarantined)continue;
      if(slot.busy)continue;
      if(slot.pointer)++upload_ready;else ++upload_new;
    }
    if(dth_async)for(const auto& slot:downloads){
      if(slot.quarantined||slot.ticket)continue;
      if(slot.pointer)++download_ready;else ++download_new;
    }
    auto used=staging_budget.used();
    auto free=used<=PinnedBudget::limit?(PinnedBudget::limit-used)/PinnedBudget::chunk:0;
    free=std::min(free,session_budget.available()/PinnedBudget::chunk);
    out.upload=upload_ready+std::min<std::uint64_t>(upload_new,free);
    out.download=download_ready+std::min<std::uint64_t>(download_new,free);
    return MemoryStatus::ok;
  }
  MemoryStatus upload_async(DeviceAddress dst,std::span<const std::uint8_t> data,NativeObject stream)override{return upload_tracked(dst,data,stream,0);}
  MemoryStatus upload_tracked(DeviceAddress dst,std::span<const std::uint8_t> data,NativeObject stream,std::uint64_t tracker_ticket)override{
    if(!use_staging||!htd_async||!host_alloc||!host_free||!event_query||!event_record||!event_create||!event_destroy)return MemoryStatus::unavailable;
    if(data.empty()||data.size()>PinnedBudget::chunk)return MemoryStatus::invalid;
    if(wave_active&&(wave_download||!wave_remaining))return MemoryStatus::limit;
    for(bool existing:{true,false})for(auto& slot:uploads){
      if(wave_active&&(!slot.reserved||!slot.pointer||!slot.event))continue;
      if(bool(slot.pointer)!=existing)continue;
      if(slot.quarantined)continue;
      if(slot.busy)continue;
      auto prepared=materialize_staging(slot);
      if(prepared==MemoryStatus::limit)continue;
      if(prepared!=MemoryStatus::ok)return prepared;
      if(wave_active)--wave_remaining;
      std::memcpy(slot.pointer,data.data(),data.size());
      slot.busy=true;slot.tracker_ticket=tracker_ticket;
      auto rc=invoke([&]{return htd_async(dst,slot.pointer,data.size(),reinterpret_cast<void*>(stream));});
      if(rc!=MemoryStatus::ok){slot.quarantined=true;return rc;}
      rc=invoke([&]{return event_record(slot.event,reinterpret_cast<void*>(stream));});
      if(rc!=MemoryStatus::ok)slot.quarantined=true;
      return rc;
    }
    return MemoryStatus::limit; // no DMA submitted for this request
  }
  MemoryStatus reap_copies(std::array<std::uint64_t,32>& ids)override{
    ids={};std::size_t count=0;
    for(auto& slot:copies){
      if(!slot.ticket||slot.quarantined)continue;
      int result=-1;
      auto rc=invoke([&]{result=event_query(slot.event);return result==600?0:result;});
      if(rc!=MemoryStatus::ok){slot.quarantined=true;return rc;}
      if(result==600)continue;
      ids[count++]=slot.ticket;slot.ticket=0;
    }
    return MemoryStatus::ok;
  }
  MemoryStatus copy_async(DeviceAddress d,DeviceAddress s,std::size_t n,NativeObject stream)override{
    return dtd_async?invoke([&]{return dtd_async(d,s,n,reinterpret_cast<void*>(stream));}):MemoryStatus::unavailable;
  }
  // Bounded private-event pool shared by copies and fixed reductions.
  // When full, explicit stream/event fences still retire their leases.
  template<class Submit> MemoryStatus track_device_work(NativeObject stream,std::uint64_t ticket,Submit&& submit){
    if(!ticket)return MemoryStatus::invalid;
    if(!event_create||!event_destroy||!event_record||!event_query)return submit();
    for(auto& slot:copies){
      if(slot.ticket||slot.quarantined)continue;
      if(!slot.event){
        auto rc=invoke([&]{return event_create(&slot.event,2u);});
        if(rc!=MemoryStatus::ok||!slot.event){slot.quarantined=true;return MemoryStatus::driver_error;}
      }
      slot.ticket=ticket;
      auto rc=submit();
      if(rc!=MemoryStatus::ok){slot.quarantined=true;return MemoryStatus::driver_error;}
      rc=invoke([&]{return event_record(slot.event,reinterpret_cast<void*>(stream));});
      if(rc!=MemoryStatus::ok)slot.quarantined=true;
      return rc;
    }
    // Full event pool: preserve explicit-fence completion.
    return submit();
  }
  MemoryStatus copy_tracked(DeviceAddress d,DeviceAddress s,std::size_t n,NativeObject stream,std::uint64_t ticket)override{
    if(!dtd_async)return MemoryStatus::unavailable;
    return track_device_work(stream,ticket,[&]{return copy_async(d,s,n,stream);});
  }
};
}
bool cuda_pinned_staging_supported(){
  Library lib;
  return lib&&lib.symbol<HostAlloc>("cuMemHostAlloc")&&lib.symbol<HostFree>("cuMemFreeHost")&&
    lib.symbol<HtoDAsync>("cuMemcpyHtoDAsync_v2")&&lib.symbol<DtoHAsync>("cuMemcpyDtoHAsync_v2")&&
    lib.symbol<DtoDAsync>("cuMemcpyDtoDAsync_v2")&&lib.symbol<ObjectCall>("cuEventQuery")&&
    lib.symbol<ObjectCall>("cuStreamQuery");
}
bool cuda_gdr_aead_compiled() noexcept{
#ifdef RINFABRIC_HAVE_GDR_AEAD
  return true;
#else
  return false;
#endif
}
std::unique_ptr<MemoryBackend> open_cuda_memory(std::uint32_t ordinal,MemoryStatus& status,bool pinned_staging){
  status=MemoryStatus::unavailable;
  static_assert(sizeof(void*)==8,"64-bit CUDA ABI required");
  auto b=std::make_unique<CudaMemory>();
  if(!b->lib)return {};
  b->use_staging=pinned_staging;
  b->host_alloc=b->lib.symbol<HostAlloc>("cuMemHostAlloc");
  b->host_free=b->lib.symbol<HostFree>("cuMemFreeHost");
  if(pinned_staging&&(!b->host_alloc||!b->host_free))return {};
  auto init=b->lib.symbol<Init>("cuInit");auto get=b->lib.symbol<Get>("cuDeviceGet");
  auto create=b->lib.symbol<Create>("cuCtxCreate_v2");b->create_context=create;
  b->destroy=b->lib.symbol<Destroy>("cuCtxDestroy_v2");
  b->push=b->lib.symbol<Push>("cuCtxPushCurrent_v2");b->pop=b->lib.symbol<Pop>("cuCtxPopCurrent_v2");
  b->uuid=b->lib.symbol<Uuid>("cuDeviceGetUuid_v2");
  if(!b->uuid)b->uuid=b->lib.symbol<Uuid>("cuDeviceGetUuid");
  b->current_device=b->lib.symbol<CurrentDevice>("cuCtxGetDevice");
  b->pci_bus_id=b->lib.symbol<PciBusId>("cuDeviceGetPCIBusId");
  b->device_count=b->lib.symbol<DeviceCount>("cuDeviceGetCount");b->device_get=get;
  b->can_access_peer=b->lib.symbol<CanAccessPeer>("cuDeviceCanAccessPeer");
  b->peer_copy=b->lib.symbol<PeerCopy>("cuMemcpyPeer");
  b->peer_copy_async=b->lib.symbol<PeerCopyAsync>("cuMemcpyPeerAsync");
#ifdef __linux__
  b->ipc.load(b->lib);
  b->range_handle=b->lib.symbol<CudaMemory::RangeHandle>("cuMemGetHandleForAddressRange");
  b->pointer_set=b->lib.symbol<CudaMemory::PointerSet>("cuPointerSetAttribute");
  b->flush_gdr=b->lib.symbol<CudaMemory::FlushGdr>("cuFlushGPUDirectRDMAWrites");
#endif
  b->p2p_attribute=b->lib.symbol<P2PAttribute>("cuDeviceGetP2PAttribute");
  b->mem_info=b->lib.symbol<MemInfo>("cuMemGetInfo_v2");
  b->alloc=b->lib.symbol<Alloc>("cuMemAlloc_v2");b->release=b->lib.symbol<Free>("cuMemFree_v2");
  b->alloc_from_pool=b->lib.symbol<AllocFromPoolAsync>("cuMemAllocFromPoolAsync");b->free_async=b->lib.symbol<FreeAsync>("cuMemFreeAsync");
  b->pool_create=b->lib.symbol<PoolCreate>("cuMemPoolCreate");b->pool_destroy=b->lib.symbol<PoolDestroy>("cuMemPoolDestroy");
  b->pool_set_access=b->lib.symbol<PoolSetAccess>("cuMemPoolSetAccess");b->pool_get_access=b->lib.symbol<PoolGetAccess>("cuMemPoolGetAccess");
  b->htd=b->lib.symbol<HtoD>("cuMemcpyHtoD_v2");b->dth=b->lib.symbol<DtoH>("cuMemcpyDtoH_v2");b->dtd=b->lib.symbol<DtoD>("cuMemcpyDtoD_v2");
  b->dtd_async=b->lib.symbol<DtoDAsync>("cuMemcpyDtoDAsync_v2");
  b->clear_async=b->lib.symbol<CudaMemory::ClearAsync>("cuMemsetD8Async");
  b->htd_async=b->lib.symbol<HtoDAsync>("cuMemcpyHtoDAsync_v2");
  b->dth_async=b->lib.symbol<DtoHAsync>("cuMemcpyDtoHAsync_v2");
  b->stream_create=b->lib.symbol<ObjectCreate>("cuStreamCreate");
  b->event_create=b->lib.symbol<ObjectCreate>("cuEventCreate");
  b->stream_destroy=b->lib.symbol<ObjectCall>("cuStreamDestroy_v2");
  b->event_destroy=b->lib.symbol<ObjectCall>("cuEventDestroy_v2");
  b->stream_sync=b->lib.symbol<ObjectCall>("cuStreamSynchronize");
  b->event_sync=b->lib.symbol<ObjectCall>("cuEventSynchronize");
  b->stream_query=b->lib.symbol<ObjectCall>("cuStreamQuery");
  b->event_query=b->lib.symbol<ObjectCall>("cuEventQuery");
  b->event_record=b->lib.symbol<ObjectPair>("cuEventRecord");
  b->stream_wait=b->lib.symbol<Wait>("cuStreamWaitEvent");
  b->context_sync=b->lib.symbol<ContextSync>("cuCtxSynchronize");
  b->module_load=b->lib.symbol<ModuleLoad>("cuModuleLoadData");
  b->module_unload=b->lib.symbol<ObjectCall>("cuModuleUnload");
  b->function_get=b->lib.symbol<FunctionGet>("cuModuleGetFunction");
  b->param_info=b->lib.symbol<ParamInfo>("cuFuncGetParamInfo");
  b->kernel_launch=b->lib.symbol<Launch>("cuLaunchKernel");
  if(!b->stream_create||!b->event_create||!b->stream_destroy||!b->event_destroy||!b->stream_sync||!b->event_sync||!b->event_record||!b->stream_wait||!b->context_sync)return {};
  if(!init||!get||!create||!b->destroy||!b->push||!b->pop||!b->alloc||!b->release||!b->htd||!b->dth||!b->dtd)return {};
  if(ordinal>static_cast<std::uint32_t>(std::numeric_limits<int>::max())){status=MemoryStatus::invalid;return {};}
  status=MemoryStatus::driver_error;int dev=0;
  if(init(0)!=0||get(&dev,static_cast<int>(ordinal))!=0||create(&b->ctx,0,dev)!=0)return {};
  // CU_DEVICE_ATTRIBUTE_MEMORY_POOLS_SUPPORTED = 115, CUDA 11.2+.
  auto pool_attribute=b->lib.symbol<DeviceAttribute>("cuDeviceGetAttribute");int pools=0;
  b->memory_pools_supported=b->alloc_from_pool&&b->free_async&&b->pool_create&&b->pool_destroy&&pool_attribute&&pool_attribute(&pools,115,dev)==0&&pools==1;
#ifdef __linux__
  // A driver exposing VMM symbols does not imply support on this GPU.
  // Probe while the new context is current, before admitting any peer IPC.
  if(b->ipc.available())
    b->ipc_device_supported=cuda_detail::vmm_ipc_device_supported(
      b->lib.symbol<cuda_detail::IpcAttribute>("cuDeviceGetAttribute"),b->ipc.granularity,dev);
  auto attribute=b->lib.symbol<cuda_detail::IpcAttribute>("cuDeviceGetAttribute");
  int gdr=0,dma=0,flush=0;
  b->gdr_device_supported=attribute&&attribute(&gdr,116,dev)==0&&gdr==1&&
    attribute(&dma,124,dev)==0&&dma==1&&attribute(&flush,117,dev)==0&&(flush&1);
#endif
  Context popped=nullptr;if(b->pop(&popped)!=0||popped!=b->ctx)return {};
  b->device=dev;status=MemoryStatus::ok;return b;
}
}
