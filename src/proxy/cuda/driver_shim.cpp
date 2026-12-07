// SPDX-License-Identifier: Apache-2.0
// Experimental remote-only ABI subset. No vendor driver forwarding.
#include <rinfabric/remote_pointer.hpp>
#include <rinfabric/endpoints.hpp>
#include <rinfabric/device_registry.hpp>
#include <rinfabric/native_va.hpp>
#include <rinfabric/va_config.hpp>
#include <rinfabric/native_ranges.hpp>
#include <rinfabric/native_launch.hpp>
#include <rinfabric/stream_tokens.hpp>
#include <rinfabric/group_stream_plan.hpp>
#include <rinfabric/group_phase_plan.hpp>
#include <rinfabric/thread_streams.hpp>
#include <rinfabric/staged_copy.hpp>
#include <rinfabric/context_gate.hpp>
#include <rinfabric/idle_progress.hpp>
#include <rinfabric/host_submission_queue.hpp>
#include <rinfabric/optimization_policy.hpp>
#include <rinfabric/queued_upload.hpp>
#include <rinfabric/queued_download.hpp>
#include <rinfabric/queued_kernel.hpp>
#include <rinfabric/queued_event.hpp>
#include <rinfabric/host_allocations.hpp>
#include <rinfabric/locked_host.hpp>
#include <rinfabric/device_leases.hpp>
#include <rinfabric/transfer_completion.hpp>
#include <rinfabric/native_completion_events.hpp>
#include <rinfabric/async_upload_chunks.hpp>
#include <thread>
#include <future>
#include <chrono>
#include "native_context.hpp"
#include <cuda.h>
#include <rinfabric/proxy_collective.h>
#include <rinfabric/collective_rendezvous.hpp>
#include <rinfabric/distributed_collective.hpp>
#include <rinfabric/connect_jobs.hpp>
#include <openssl/ssl.h>
#include <openssl/crypto.h>
#include <rinfabric/async_collective.hpp>
#include <rinfabric/proxy_launch.hpp>
#include <fstream>
#include <cstdio>
#include <rinfabric/module_format.hpp>
#include <rinfabric/ptx_schema.hpp>
#include <cstdlib>
#include <mutex>
#include <charconv>
#include <limits>
#include <utility>
#include <unordered_map>
#include <cstring>
#include <algorithm>
#undef cuDeviceGetUuid
#undef cuDeviceTotalMem
#undef cuCtxCreate
#undef cuCtxDestroy
#undef cuDevicePrimaryCtxRelease
#undef cuDevicePrimaryCtxSetFlags
#undef cuDevicePrimaryCtxReset
#undef cuCtxPushCurrent
#undef cuCtxPopCurrent
#undef cuMemGetInfo
#undef cuMemAlloc
#undef cuMemAllocHost
#undef cuMemFree
#undef cuMemcpyHtoD
#undef cuMemcpyDtoH
#undef cuMemcpyDtoD
#undef cuMemcpyHtoDAsync
#undef cuMemcpyDtoHAsync
#undef cuMemcpyDtoDAsync
#undef cuStreamDestroy
#undef cuEventDestroy
#undef cuGetProcAddress
#ifdef _WIN32
#define RF_EXPORT extern "C" // Windows exports are declared in the module-definition file.
#else
#define RF_EXPORT extern "C" __attribute__((visibility("default")))
#endif
namespace {
using namespace rinfabric;
using namespace std::chrono_literals;
struct Context {
  std::mutex operation_mutex;
  DeviceLeases device_leases;
  DeviceRegistrations registrations;
  // Failed distributed GPU RPCs may have submitted work. Keep leases
  // alive independently of the network job until a positive full fence.
  DeviceLeaseBatch<distributed_batch_limit> distributed_quarantine;
  // Destroy completion resources before their context-owned device ledger.
  TransferCompletion transfers;
  NativeCompletionEvents native_events;
  bool native_private_events=false;
  std::unique_ptr<RemotePointers> pointers;
  ThreadStreams thread_streams;
  std::unique_ptr<NativeContext> native;
  std::uintptr_t id=0;
  CUdevice device=0;
  bool primary=false;
  bool writeback_order_uncertain=false;
  struct Object {SyncKind kind;std::uint64_t remote;std::optional<TransferCompletion::EventFence> fence{};TransferCompletion::TicketSet dependencies{};bool record_uncertain=false;};
  std::unordered_map<std::uintptr_t,Object> objects;
  struct Function {std::uint64_t remote;std::uintptr_t module;std::vector<ArgKind> schema;bool registered=false;std::vector<ParameterInfo> layout;};
  std::unordered_map<std::uintptr_t,std::uint64_t> modules;
  std::unordered_map<std::uintptr_t,std::string> ptx_sources;
  std::unordered_map<std::uintptr_t,Function> functions;
  std::uint32_t features=0,frame_limit=0;
  struct PendingCopy {
    TransferCompletion::Ticket ticket;
    CompletionStream stream;
    std::size_t dependency_index;
    std::span<std::uint64_t> receipts;
    std::shared_ptr<MemoryReply> reply;
    std::shared_ptr<QueuedUpload> upload;
    std::shared_ptr<QueuedDownload> download;
    bool kernel=false;
    std::future<HostSubmissionQueue::Outcome> outcome;
    QueuedEventKind event_kind=QueuedEventKind::none;
    std::uintptr_t event_token=0;
  };
  static constexpr std::size_t copy_pipeline_capacity=16;
  std::array<std::optional<PendingCopy>,copy_pipeline_capacity> pending_copies{};
  static constexpr std::size_t upload_snapshot_limit=16u*1024u*1024u;
  bool queued_upload_enabled=false,queued_download_enabled=false,queued_kernel_enabled=false,queued_event_enabled=false;
  std::size_t copy_head=0,copy_count=0,pending_upload_bytes=0,peak_pending_upload_bytes=0;
  bool pending_copy()const noexcept{return copy_count!=0;}
  PendingCopy& first_copy()noexcept{return *pending_copies[copy_head];}
  CUresult pending_copy_error=CUDA_SUCCESS;
  // Last member: join before destroying the pending reply, connection or leases.
  std::unique_ptr<HostSubmissionQueue> submission_lane;
  ~Context(){
    // Join the lane before sampling shared scratch usage or destroying leases.
    submission_lane.reset();
    const auto* report=std::getenv("RINFABRIC_RPC_METRICS");
    if(!native&&report&&std::strcmp(report,"1")==0)
      std::fprintf(stderr,"RINFABRIC_TRANSFER_MEMORY_METRICS {\"schema\":1,\"upload_snapshot_peak_bytes\":%zu,\"upload_snapshot_current_bytes\":%zu,\"upload_snapshot_limit_bytes\":%zu,\"process_download_peak_bytes\":%zu,\"process_download_current_bytes\":%zu,\"process_download_limit_bytes\":%zu}\n",
        peak_pending_upload_bytes,pending_upload_bytes,upload_snapshot_limit,DeferredDownload::peak_bytes(),DeferredDownload::used_bytes(),DeferredDownload::configured_limit());
  }
};
struct RemoteDevice {
  Endpoint endpoint;
  TlsConfig tls_config{};
  std::unique_ptr<TlsStream> pending;
  Capabilities pending_caps{};
  std::optional<DeviceInfo> info;
  std::uintptr_t primary_id=0;
  unsigned int retains=0;
};
struct State {
  ContextGate gate;
  // Declaration order: release contexts and registry before native VA owner.
  std::unique_ptr<NativeVaReservation> native_va;
  VirtualAddressSpace addresses;
  NativeRanges native_ranges;
  HostAllocations host_allocations;
  // Lock order: process gate, context operation lock, host lease mutex.
  // Never hold this mutex during backend calls.
  std::mutex host_lease_mutex;
  std::mutex native_allocation_mutex;
  std::unique_ptr<NativeDriver> native_driver;
  std::unordered_map<std::uintptr_t,std::unique_ptr<Context>> contexts;
  DeviceRegistry registry;
  std::vector<RemoteDevice> devices;
  struct PrimarySlot {std::uintptr_t id=0;unsigned int retains=0;};
  std::vector<PrimarySlot> native_primary;
  std::uint32_t requested_features=0;
  std::mutex token_mutex;
  std::uintptr_t next_object=first_object_token;
  std::uint64_t next_thread=1;
  bool remote_locked_host=false;
  bool initialized=false;
  // Last member: stop and join before destroying contexts or their ledgers.
  IdleProgress idle_progress;
};
const RoutedDevice* route_device(const State& s,CUdevice d){
  return d>=0?s.registry.get(static_cast<std::uint32_t>(d)):nullptr;
}
RemoteDevice* get_device(State& s,CUdevice d){
  const auto* route=route_device(s,d);
  if(!route||route->route!=DeviceRoute::remote||route->endpoint>=s.devices.size())return nullptr;
  auto& slot=s.devices[route->endpoint];
  if(!slot.info||slot.info->uuid!=route->info.uuid||slot.info->ordinal!=route->info.ordinal)return nullptr;
  return &slot;
}
State& state(){static State s;return s;}
// Each calling thread has an independent current-context stack.
// Context and resource tokens share one process-wide monotonic namespace.
thread_local std::vector<CUcontext> context_stack;
thread_local std::uint64_t client_thread=0;
CUcontext current_context() noexcept{return context_stack.empty()?nullptr:context_stack.back();}
void clear_current() noexcept{context_stack.clear();}
CUcontext token(std::uintptr_t id){return reinterpret_cast<CUcontext>(id);}
Context* find_context(State& s,CUcontext ctx){auto i=s.contexts.find(reinterpret_cast<std::uintptr_t>(ctx));return i==s.contexts.end()?nullptr:i->second.get();}
bool live(const Context* c){return c&&(c->native?c->native->active():c->pointers&&c->pointers->active());}
Context* bound(State& s){return find_context(s,current_context());}
const Context* bound(const State& s){auto i=s.contexts.find(reinterpret_cast<std::uintptr_t>(current_context()));return i==s.contexts.end()?nullptr:i->second.get();}
TcpDeadline deadline(){return std::chrono::steady_clock::now()+60s;}
CUresult status(IoStatus io,MemoryStatus s){
  if(io!=IoStatus::ok)return CUDA_ERROR_UNKNOWN;
  switch(s){
    case MemoryStatus::ok:return CUDA_SUCCESS;
    case MemoryStatus::invalid:return CUDA_ERROR_INVALID_VALUE;
    case MemoryStatus::limit:return CUDA_ERROR_OUT_OF_MEMORY;
    case MemoryStatus::unavailable:return CUDA_ERROR_NOT_SUPPORTED;
    case MemoryStatus::not_ready:case MemoryStatus::staging_busy:return CUDA_ERROR_NOT_READY;
    default:return CUDA_ERROR_UNKNOWN;
  }
}
// The pending FIFO is the exclusive handoff of the connection to the lane.
// Finalize only the acknowledged prefix, in admission order. The worker never
// acquires the process gate, operation lock or host ledger lock.
void finish_queued_copy(State& s,Context& c,bool wait){
  while(c.pending_copy()){
  auto& p=c.first_copy();
  if(!wait&&p.outcome.wait_for(0ms)!=std::future_status::ready)return;
  auto outcome=HostSubmissionQueue::Outcome::uncertain;
  try{outcome=p.outcome.get();}catch(...){}
  using Outcome=HostSubmissionQueue::Outcome;
  CUresult rc=CUDA_ERROR_UNKNOWN;
  {
    std::lock_guard lock(s.host_lease_mutex);
    if(p.event_kind!=QueuedEventKind::none){
      auto i=c.objects.find(p.event_token);
      const bool positive=outcome==Outcome::submitted&&p.reply->io==IoStatus::ok&&p.reply->status==MemoryStatus::ok;
      auto evidence=positive?Outcome::submitted:(outcome==Outcome::submitted?Outcome::uncertain:outcome);
      if(i!=c.objects.end()&&i->second.kind==SyncKind::event&&
         finalize_queued_event(c.transfers,i->second,p.event_kind,p.stream,p.dependency_index,evidence)){
        rc=CUDA_SUCCESS;
      }else if(evidence==Outcome::cancelled||evidence==Outcome::expired){
        rc=CUDA_ERROR_NOT_READY;
      }else{
        c.writeback_order_uncertain=true;
        rc=status(p.reply->io,p.reply->status);if(rc==CUDA_SUCCESS)rc=CUDA_ERROR_UNKNOWN;
      }
    }else if(p.kernel){
      // Kernels have no transfer ticket or receipt. The server fences before
      // memory free/module unload, and every such client operation drains.
      if(outcome==Outcome::submitted&&p.reply->io==IoStatus::ok&&p.reply->status==MemoryStatus::ok){
        auto plan=c.transfers.prepare_queued_command(p.dependency_index,p.stream);
        if(plan){c.transfers.publish_command(p.stream,*plan);rc=CUDA_SUCCESS;}
        else c.writeback_order_uncertain=true;
      }else if(outcome==Outcome::cancelled||outcome==Outcome::expired){
        rc=CUDA_ERROR_NOT_READY;
      }else{
        c.writeback_order_uncertain=true;
        rc=status(p.reply->io,p.reply->status);if(rc==CUDA_SUCCESS)rc=CUDA_ERROR_UNKNOWN;
      }
    }else if(outcome==Outcome::submitted&&p.reply->io==IoStatus::ok&&p.reply->status==MemoryStatus::ok){
      if(!p.upload&&!p.download&&!p.receipts.empty()&&!p.reply->handle){
        // RemoteMemory accepts a zero receipt only for a true no-op copy.
        c.transfers.cancel_unsubmitted(p.ticket);rc=CUDA_SUCCESS;
      }else{
        if(p.upload){
          if(p.reply->handle&&p.upload->receipts.size()==1)p.upload->receipts[0]=p.reply->handle;
          std::copy(p.upload->receipts.begin(),p.upload->receipts.end(),p.receipts.begin());
        }
        else if(!p.receipts.empty())p.receipts[0]=p.reply->handle;
        const bool imported=!p.download||((!p.reply->handle||p.download->accept_batch(p.reply->handle))&&p.download->import(c.transfers,p.ticket));
        auto plan=c.transfers.prepare_queued_command(p.dependency_index,p.stream);
        if(imported&&plan&&c.transfers.submitted(p.ticket)){
          c.transfers.publish_command(p.stream,*plan);rc=CUDA_SUCCESS;
        }else{
          if(p.download)c.transfers.block_writeback(p.ticket);
          c.transfers.uncertain(p.ticket);c.writeback_order_uncertain=true;
        }
      }
    }else if(outcome==Outcome::cancelled||outcome==Outcome::expired||outcome==Outcome::rejected){
      c.transfers.cancel_unsubmitted(p.ticket);
      rc=outcome==Outcome::rejected?status(p.reply->io,p.reply->status):CUDA_ERROR_NOT_READY;
      if(rc==CUDA_SUCCESS)rc=CUDA_ERROR_UNKNOWN;
    }else{
      if(p.download&&!p.download->import(c.transfers,p.ticket))c.transfers.block_writeback(p.ticket);
      c.transfers.uncertain(p.ticket);c.writeback_order_uncertain=true;
      rc=status(p.reply->io,p.reply->status);if(rc==CUDA_SUCCESS)rc=CUDA_ERROR_UNKNOWN;
    }
  }
  c.transfers.release_queued_command(p.dependency_index,p.stream);
  if(p.upload)c.pending_upload_bytes-=p.upload->data.size();
  c.pending_copies[c.copy_head].reset();
  c.copy_head=(c.copy_head+1)%Context::copy_pipeline_capacity;--c.copy_count;
  if(rc!=CUDA_SUCCESS&&c.pending_copy_error==CUDA_SUCCESS)c.pending_copy_error=rc;
  }
  // The queue stops on the first unsuccessful dispatch (including expiry).
  // Disable this experimental lane after all futures are consumed; later
  // calls may use the existing synchronous submission path, never replay.
  if(c.pending_copy_error!=CUDA_SUCCESS)c.submission_lane.reset();
}
CUresult take_copy_error(Context& c)noexcept{return std::exchange(c.pending_copy_error,CUDA_SUCCESS);}
// Exclusive process gate, drained lane, no distributed context owner.
// Remote staging never DMA-writes client OS host allocations directly.
void discard_disconnected_remote(State& s,Context& c)noexcept{
  if(c.native||!c.pointers||c.pointers->active()||c.pending_copy())return;
  std::lock_guard lock(s.host_lease_mutex);
  c.transfers.discard_disconnected_remote();
  c.distributed_quarantine.clear();
  c.registrations.clear();
}
template<class F> CUresult guarded(F&& f) noexcept{
  try {auto& s=state();auto lock=s.gate.exclusive();
    // Exclusive lifecycle operations may inspect any context. Drain all lanes
    // before inspecting activity, and surface one delayed error per call.
    CUresult delayed=CUDA_SUCCESS;
    for(auto& [id,c]:s.contexts){
      finish_queued_copy(s,*c,true);
      discard_disconnected_remote(s,*c);
      if(delayed==CUDA_SUCCESS)delayed=take_copy_error(*c);
    }
    if(delayed!=CUDA_SUCCESS)return delayed;
    std::erase_if(context_stack,[&](CUcontext c){return !live(find_context(s,c));});
    return f(s);}
  catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
// Shared process ownership pins the context map; each operation owns exactly
// one context lock. Exclusive lifecycle operations cannot overlap.
template<class F> CUresult guarded_context(F&& f,bool copy_pipeline=false,bool nonblocking=false) noexcept{
  try{
    auto& s=state();
    auto gate=nonblocking?s.gate.try_shared():s.gate.shared();
    if(!gate.owns_lock())return CUDA_ERROR_NOT_READY;
    // Only the calling thread's stack is modified. Never inspect another
    // context's mutable activity without its own operation lock.
    while(!context_stack.empty()){
      auto c=bound(s);
      if(c){
        std::unique_lock operation(c->operation_mutex,std::defer_lock);
        if(nonblocking){if(!operation.try_lock())return CUDA_ERROR_NOT_READY;}
        else operation.lock();
        finish_queued_copy(s,*c,!copy_pipeline&&!nonblocking);
        if(nonblocking&&c->pending_copy())return CUDA_ERROR_NOT_READY;
        if(c->pending_copy_error!=CUDA_SUCCESS)finish_queued_copy(s,*c,true);
        if(auto rc=take_copy_error(*c);rc!=CUDA_SUCCESS)return rc;
        // While the lane owns the connection, do not read RemotePointers::active.
        // Only bounded transfer/kernel admission may use the local registry.
        if(c->pending_copy()||live(c))return f(s);
      }
      context_stack.pop_back();
    }
    return CUDA_ERROR_INVALID_CONTEXT;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
// Explicit-context operations pin the context map and acquire both context
// mutexes before inspecting mutable activity or resource ownership.
template<class F> CUresult guarded_pair(CUcontext dst,CUcontext src,F&& f) noexcept{
  try{
    auto& s=state();
    auto gate=s.gate.shared();
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    auto a=find_context(s,dst),b=find_context(s,src);
    if(!a||!b)return CUDA_ERROR_INVALID_CONTEXT;
    ContextPairLock operation(a->operation_mutex,b->operation_mutex);
    finish_queued_copy(s,*a,true);if(a!=b)finish_queued_copy(s,*b,true);
    if(auto rc=take_copy_error(*a);rc!=CUDA_SUCCESS)return rc;
    if(a!=b)if(auto rc=take_copy_error(*b);rc!=CUDA_SUCCESS)return rc;
    if(!live(a)||!live(b))return CUDA_ERROR_INVALID_CONTEXT;
    return f(s,*a,*b);
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
const char* env(const char* key){auto p=std::getenv(key);return p&&*p?p:nullptr;}
 // Read once per process; invalid or overflowing settings fail closed.
 std::size_t transfer_byte_limit(const char* key,std::size_t maximum){
    return rinfabric::parse_async_byte_limit(env(key),maximum);
 }
 std::size_t upload_byte_limit(){
    static const auto limit=transfer_byte_limit("RINFABRIC_ASYNC_UPLOAD_MAX_BYTES",rinfabric::async_stream_upload_max_bytes);
    return limit;
 }
 std::size_t download_byte_limit(){
    static const auto limit=transfer_byte_limit("RINFABRIC_ASYNC_DOWNLOAD_MAX_BYTES",rinfabric::async_stream_download_max_bytes);
    return limit;
 }

// Remote enqueue budget in milliseconds; keep the existing 60s default.
std::size_t async_timeout_ms(){
  static const auto value=[]{
    const auto p=env("RINFABRIC_ASYNC_TIMEOUT_MS");
    return p?rinfabric::parse_async_byte_limit(p,600000):std::size_t{60000};
  }();
  return value;
}
bool number(const char* p,std::uint16_t& out){
  if(!p)return false;
  std::string_view v(p);auto [end,ec]=std::from_chars(v.data(),v.data()+v.size(),out);
  return ec==std::errc{}&&end==v.data()+v.size()&&out!=0;
}
bool owns(State& s){return live(bound(s));}
}
namespace {
CUresult connect_discover(State& s,RemoteDevice& slot,TcpDeadline d){
  const auto required=feature_memory|feature_device_list|feature_device_uuid|feature_uuid_open;
  auto tcp=connect_tcp(slot.endpoint.host,slot.endpoint.port,d);
  if(tcp.status!=IoStatus::ok)return CUDA_ERROR_UNKNOWN;
  IoStatus io;auto tls=TlsStream::authenticate(std::move(tcp.stream),slot.tls_config,d,io);
  if(!tls)return CUDA_ERROR_UNKNOWN;
  const bool stream_worker=optimization_enabled("RINFABRIC_RPC_READ_STREAM_WORKER");
  auto n=negotiate_client(*tls,{1,s.requested_features,1024*1024,memory_extensions(stream_worker,true)},required,d);
  if(n.status!=IoStatus::ok||n.agreed.frame_limit<memory_min_frame)return CUDA_ERROR_UNKNOWN;
  auto info=query_devices(*tls,n.agreed,2,d);
  if(info.io!=IoStatus::ok||info.list.status!=DeviceStatus::ok)return CUDA_ERROR_UNKNOWN;
  if(info.list.devices.empty())return CUDA_ERROR_NO_DEVICE;
  if(info.list.devices.size()!=1)return CUDA_ERROR_NOT_SUPPORTED;
  const auto& found=info.list.devices.front();
  if(!valid_uuid(found.uuid))return CUDA_ERROR_INVALID_DEVICE;
  if(slot.info&&(slot.info->uuid!=found.uuid||slot.info->ordinal!=found.ordinal||slot.info->name!=found.name||
     slot.info->major!=found.major||slot.info->minor!=found.minor||
     slot.info->total_bytes!=found.total_bytes))return CUDA_ERROR_INVALID_DEVICE;
  if(!slot.info)slot.info=found;
  slot.pending=std::move(tls);slot.pending_caps=n.agreed;return CUDA_SUCCESS;
}
}
RF_EXPORT CUresult CUDAAPI cuInit(unsigned int flags){
  return guarded([&](State& s){
    if(flags)return CUDA_ERROR_INVALID_VALUE;
    if(s.initialized)return CUDA_SUCCESS;
    auto ca=env("RINFABRIC_CA"),cert=env("RINFABRIC_CERT"),key=env("RINFABRIC_KEY");
    if(!ca||!cert||!key)return CUDA_ERROR_NOT_INITIALIZED;
    std::optional<std::vector<Endpoint>> endpoints;
    if(auto list=env("RINFABRIC_ENDPOINTS"))endpoints=parse_endpoints(list);
    else{
      auto host=env("RINFABRIC_HOST"),port=env("RINFABRIC_PORT"),peer=env("RINFABRIC_PEER");
      if(!host||!port||!peer)return CUDA_ERROR_NOT_INITIALIZED;
      endpoints=parse_endpoints(std::string(host)+":"+port+"@"+peer);
    }
    if(!endpoints)return CUDA_ERROR_INVALID_VALUE;
    auto va_text=env("RINFABRIC_NATIVE_VA_BYTES");
    auto va_bytes=parse_va_bytes(va_text?std::string_view(va_text):std::string_view{});
    if(!va_bytes)return CUDA_ERROR_INVALID_VALUE;
    auto locked_host=env("RINFABRIC_REMOTE_LOCKED_HOST");
    if(locked_host&&std::strcmp(locked_host,"1")!=0)return CUDA_ERROR_INVALID_VALUE;
    auto hybrid_text=env("RINFABRIC_EXPERIMENTAL_HYBRID");
    if(hybrid_text&&std::strcmp(hybrid_text,"1")!=0)return CUDA_ERROR_INVALID_VALUE;
    const bool hybrid=hybrid_text!=nullptr;
    if(hybrid&&!*va_bytes)return CUDA_ERROR_INVALID_VALUE;
    std::unique_ptr<NativeDriver> native_driver;
    std::vector<DeviceInfo> local_records;
    if(hybrid){
      native_driver=NativeDriver::load();if(!native_driver)return CUDA_ERROR_NOT_SUPPORTED;
      auto local=enumerate_cuda();if(local.status!=DeviceStatus::ok||local.devices.empty())return CUDA_ERROR_NO_DEVICE;
      local_records=std::move(local.devices);
    }
    std::unique_ptr<NativeVaReservation> reservation;
    if(*va_bytes){
      reservation=NativeVaReservation::reserve(*va_bytes);
      if(!reservation)return CUDA_ERROR_NOT_SUPPORTED;
    }
    s.requested_features=feature_memory|feature_device_list|feature_device_uuid|feature_uuid_open|feature_memory_info|feature_context_reset|feature_sync|feature_legacy_stream|feature_thread_streams|feature_sync_query|feature_async_d2d|feature_async_h2d|feature_async_d2h|feature_dependency_retire|feature_transfer_credits|feature_staging_reserve|feature_staging_control|feature_transfer_receipts|feature_transfer_query_batch|feature_submission_batch|feature_submission_batch_v2|feature_submission_batch_staging|feature_download_collect_batch|feature_staging_wave|feature_query_pipeline|feature_read_pipeline|feature_write_pipeline|feature_capability_extensions|
      (env("RINFABRIC_TRUSTED_KERNEL")&&std::strcmp(env("RINFABRIC_TRUSTED_KERNEL"),"1")==0?(feature_kernel|feature_small_scalar|feature_param_info|feature_binary_module):0u);
    std::vector<RemoteDevice> candidates;candidates.reserve(endpoints->size());
    auto d=deadline();
    for(auto& endpoint:*endpoints){
      RemoteDevice slot;
      slot.endpoint=std::move(endpoint);slot.tls_config={TlsRole::client,ca,cert,key,slot.endpoint.peer};
      auto rc=connect_discover(s,slot,d);if(rc!=CUDA_SUCCESS)return rc;
      candidates.push_back(std::move(slot));
    }
    std::vector<DeviceInfo> remote_records;remote_records.reserve(candidates.size());
    for(const auto& slot:candidates)remote_records.push_back(*slot.info);
    DeviceRegistry registry;
    auto registry_status=registry.build(local_records,remote_records);
    if(registry_status!=RegistryError::ok)return registry_status==RegistryError::limit?CUDA_ERROR_OUT_OF_MEMORY:CUDA_ERROR_INVALID_DEVICE;
    std::vector<State::PrimarySlot> primary_slots(local_records.size());
    // Commit the namespace only after all endpoints authenticated successfully.
    if(reservation&&!reservation->configure(s.addresses))return CUDA_ERROR_UNKNOWN;
    s.native_va=std::move(reservation);
    s.native_driver=std::move(native_driver);
    s.registry=std::move(registry);
    s.native_primary=std::move(primary_slots);
    s.devices=std::move(candidates);s.remote_locked_host=locked_host!=nullptr;s.initialized=true;return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuDeviceGetCount(int* count){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;if(!count)return CUDA_ERROR_INVALID_VALUE;*count=static_cast<int>(s.registry.devices().size());return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuDeviceGet(CUdevice* device,int ordinal){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;if(!device)return CUDA_ERROR_INVALID_VALUE;
    if(!route_device(s,ordinal))return CUDA_ERROR_INVALID_DEVICE;*device=ordinal;return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuDeviceGetName(char* name,int len,CUdevice dev){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;auto device=route_device(s,dev);if(!device)return CUDA_ERROR_INVALID_DEVICE;
    if(!name||len<=0)return CUDA_ERROR_INVALID_VALUE;
    auto n=std::min<std::size_t>(device->info.name.size(),static_cast<std::size_t>(len-1));
    std::memcpy(name,device->info.name.data(),n);name[n]=0;return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuDeviceTotalMem_v2(std::size_t* bytes,CUdevice dev){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;auto device=route_device(s,dev);if(!device)return CUDA_ERROR_INVALID_DEVICE;
    if(!bytes||device->info.total_bytes>std::numeric_limits<std::size_t>::max())return CUDA_ERROR_INVALID_VALUE;
    *bytes=static_cast<std::size_t>(device->info.total_bytes);return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuDeviceGetUuid(CUuuid* out,CUdevice dev){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    auto d=route_device(s,dev);if(!d)return CUDA_ERROR_INVALID_DEVICE;
    if(!out)return CUDA_ERROR_INVALID_VALUE;
    if(!valid_uuid(d->info.uuid))return CUDA_ERROR_NOT_SUPPORTED;
    std::memcpy(out->bytes,d->info.uuid.data(),16);return CUDA_SUCCESS;
  });
}
#if CUDA_VERSION >= 11040
RF_EXPORT CUresult CUDAAPI cuDeviceGetUuid_v2(CUuuid* out,CUdevice dev){return cuDeviceGetUuid(out,dev);}
#endif
// Staged copies are not direct peer memory access. Even native pairs are
// deliberately reported as unavailable until cross-context pointer ownership
// and native peer enable/disable lifetime are supported.
RF_EXPORT CUresult CUDAAPI cuDeviceCanAccessPeer(int* out,CUdevice dev,CUdevice peer){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(!route_device(s,dev)||!route_device(s,peer))return CUDA_ERROR_INVALID_DEVICE;
    if(!out)return CUDA_ERROR_INVALID_VALUE;
    *out=0;return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuDeviceGetP2PAttribute(int* out,CUdevice_P2PAttribute attr,CUdevice src,CUdevice dst){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(src==dst||!route_device(s,src)||!route_device(s,dst))return CUDA_ERROR_INVALID_DEVICE;
    if(!out)return CUDA_ERROR_INVALID_VALUE;
    switch(attr){
      case CU_DEVICE_P2P_ATTRIBUTE_ACCESS_SUPPORTED:
      case CU_DEVICE_P2P_ATTRIBUTE_NATIVE_ATOMIC_SUPPORTED:
      case CU_DEVICE_P2P_ATTRIBUTE_CUDA_ARRAY_ACCESS_SUPPORTED:
        *out=0;return CUDA_SUCCESS;
      case CU_DEVICE_P2P_ATTRIBUTE_PERFORMANCE_RANK:
        return CUDA_ERROR_NOT_SUPPORTED;
      default:return CUDA_ERROR_INVALID_VALUE;
    }
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxEnablePeerAccess(CUcontext peer,unsigned int flags){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(flags)return CUDA_ERROR_INVALID_VALUE;
    auto current=bound(s),target=find_context(s,peer);
    if(!live(current)||!live(target)||current==target)return CUDA_ERROR_INVALID_CONTEXT;
    return CUDA_ERROR_PEER_ACCESS_UNSUPPORTED;
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxDisablePeerAccess(CUcontext peer){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    auto current=bound(s),target=find_context(s,peer);
    if(!live(current)||!live(target)||current==target)return CUDA_ERROR_INVALID_CONTEXT;
    return CUDA_ERROR_PEER_ACCESS_NOT_ENABLED;
  });
}
RF_EXPORT CUresult CUDAAPI cuDeviceGetAttribute(int* value,CUdevice_attribute attr,CUdevice dev){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;auto device=route_device(s,dev);if(!device)return CUDA_ERROR_INVALID_DEVICE;if(!value)return CUDA_ERROR_INVALID_VALUE;
    std::uint32_t v=0;
    if(attr==CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MAJOR)v=device->info.major;
    else if(attr==CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MINOR)v=device->info.minor;
    else return CUDA_ERROR_NOT_SUPPORTED;
    if(v>static_cast<std::uint32_t>(std::numeric_limits<int>::max()))return CUDA_ERROR_UNKNOWN;
    *value=static_cast<int>(v);return CUDA_SUCCESS;});
}
namespace {
void poll_idle_contexts(State& s,std::uintptr_t& cursor);
void start_idle_progress(State& s){
#if defined(__linux__)
  // Opt-in until latency, disconnect and process lifecycle are validated.
  if(optimization_enabled("RINFABRIC_IDLE_PROGRESS",false)){
    s.idle_progress.start(20ms,[&s,cursor=std::uintptr_t{0}]()mutable{poll_idle_contexts(s,cursor);});
  }
#else
  // No DLL worker join under the Windows loader lock.
  (void)s;
#endif
}
CUresult open_context(State& s,CUdevice dev,std::uintptr_t& id,bool primary=false){
  if(s.contexts.size()>=64||s.next_object>=std::numeric_limits<std::uintptr_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
  auto d=deadline();
  auto route=route_device(s,dev);if(!route)return CUDA_ERROR_INVALID_DEVICE;
  if(route->route==DeviceRoute::native){
    if(!s.native_driver||!s.native_va)return CUDA_ERROR_NOT_SUPPORTED;
    CUdevice actual=0;auto rc=s.native_driver->get(&actual,static_cast<int>(route->info.ordinal));if(rc!=CUDA_SUCCESS)return rc;
    auto candidate=std::make_unique<Context>();candidate->native=std::make_unique<NativeContext>(*s.native_driver);
    rc=primary?candidate->native->retain_primary(actual):candidate->native->open(actual);if(rc!=CUDA_SUCCESS)return rc;
    CUuuid uuid{};rc=candidate->native->invoke([&](NativeDriver& d){CUdevice current=0;auto result=d.device(&current);return result==CUDA_SUCCESS?d.uuid(&uuid,current):result;});
    if(rc!=CUDA_SUCCESS)return rc;
    if(std::memcmp(uuid.bytes,route->info.uuid.data(),16)!=0)return CUDA_ERROR_INVALID_DEVICE;
    auto next=s.next_object++;candidate->id=next;candidate->device=dev;candidate->primary=primary;
    const auto* private_events=env("RINFABRIC_NATIVE_PRIVATE_EVENTS");
    candidate->native_private_events=private_events&&std::strcmp(private_events,"1")==0&&s.native_driver->event_query;
    if(s.native_driver->stream_query||candidate->native_private_events)start_idle_progress(s);
    s.contexts.emplace(next,std::move(candidate));id=next;return CUDA_SUCCESS;
  }
  auto slot=get_device(s,dev);if(!slot)return CUDA_ERROR_INVALID_DEVICE;
  if(!slot->pending){auto rc=connect_discover(s,*slot,d);if(rc!=CUDA_SUCCESS)return rc;}
  auto candidate=std::make_unique<Context>();
  auto next=s.next_object++;
  auto remote=std::make_unique<RemoteMemory>(std::move(slot->pending),slot->pending_caps,3);
  const auto& identity=route_device(s,dev)->info;
  auto reply=remote->open(identity.ordinal,identity.uuid,d);auto rc=status(reply.io,reply.status);
  if(rc!=CUDA_SUCCESS)return rc;
  candidate->id=next;candidate->device=dev;candidate->features=slot->pending_caps.features;candidate->frame_limit=slot->pending_caps.frame_limit;
  candidate->pointers=std::make_unique<RemotePointers>(std::move(remote),s.addresses,next);
  constexpr auto batch=feature_transfer_receipts|feature_transfer_query_batch;
#if defined(__linux__)
  constexpr auto async_features=feature_async_d2d|feature_sync_query|feature_transfer_receipts|feature_dependency_retire;
  const bool queued=optimization_enabled("RINFABRIC_HOST_ASYNC_D2D");
  if(queued&&(candidate->features&async_features)==async_features){
    const bool upload=optimization_enabled("RINFABRIC_HOST_ASYNC_H2D");
    candidate->queued_upload_enabled=upload&&(candidate->features&feature_async_h2d);
    const bool download=optimization_enabled("RINFABRIC_HOST_ASYNC_D2H");
    candidate->queued_download_enabled=download&&(candidate->features&feature_async_d2h);
    const bool kernel=optimization_enabled("RINFABRIC_HOST_ASYNC_KERNEL");
    candidate->queued_kernel_enabled=kernel&&
      (candidate->features&(feature_kernel|feature_sync))==(feature_kernel|feature_sync);
    const bool events=optimization_enabled("RINFABRIC_HOST_ASYNC_EVENTS");
    candidate->queued_event_enabled=events&&(candidate->features&feature_sync);
    const bool batch_env=optimization_enabled("RINFABRIC_HOST_ASYNC_BATCH");
    const bool batch_v2=(candidate->features&feature_submission_batch_v2)!=0;
    const auto batch_count=batch_env&&
      (candidate->features&submission_batch_features)==submission_batch_features?
      std::min<std::size_t>({submission_batch_limit,candidate->frame_limit/(batch_v2?56:submission_command_bytes),
                            (candidate->frame_limit-4)/submission_result_bytes}):0;
    auto* pointers=candidate->pointers.get();
    candidate->submission_lane=std::make_unique<HostSubmissionQueue>(
        candidate->queued_upload_enabled?Context::upload_snapshot_limit:0,true,batch_count,
        [pointers](auto commands,auto results,auto d){return pointers->submit_batch(commands,results,d);},candidate->frame_limit,batch_v2);
  }
#endif
  if((candidate->features&batch)==batch)start_idle_progress(s);
  s.contexts.emplace(next,std::move(candidate));id=next;return CUDA_SUCCESS;
}
// Called with exclusive lifecycle ownership or the context operation lock.
// An event whose destroy result is ambiguous is never reused or destroyed twice.
CUresult reclaim_native_events(Context& c,std::size_t budget){
  for(std::size_t i=0;i<budget;++i){
    auto* e=c.native_events.retired(c.transfers);if(!e)break;
    if(!e->handle){c.native_events.finish_destroy(*e,true);continue;}
    auto event=reinterpret_cast<CUevent>(e->handle);
    auto rc=c.native->invoke([&](NativeDriver& d){return d.event_destroy(event);});
    c.native_events.finish_destroy(*e,rc==CUDA_SUCCESS);
    if(rc!=CUDA_SUCCESS)return rc;
  }
  return CUDA_SUCCESS;
}
CUresult close_context(State& s,std::uintptr_t id){
  auto i=s.contexts.find(id);if(i==s.contexts.end())return CUDA_ERROR_INVALID_CONTEXT;
  if(!i->second->transfers.empty()||!i->second->device_leases.empty())return CUDA_ERROR_NOT_READY;
  if(s.host_allocations.has_owner(id))return CUDA_ERROR_NOT_SUPPORTED;
  if(i->second->native){
    if(i->second->primary&&(!i->second->objects.empty()||!i->second->modules.empty()||s.native_ranges.has_owner(id)))return CUDA_ERROR_NOT_SUPPORTED;
    auto& c=*i->second;
    auto cleanup=reclaim_native_events(c,NativeCompletionEvents::capacity);
    if(cleanup!=CUDA_SUCCESS)return cleanup;
    // A dedicated native context owns its remaining quarantined handles.
    // A shared primary context is not ours to destroy: refuse ambiguous cleanup.
    if(c.primary&&!c.native_events.empty())return CUDA_ERROR_UNKNOWN;
    auto rc=c.native->close();if(rc!=CUDA_SUCCESS)return rc;
    s.native_ranges.invalidate(id);s.contexts.erase(i);
    if(s.contexts.empty())s.idle_progress.stop();
    std::erase(context_stack,token(id));return CUDA_SUCCESS;
  }
  if(!i->second->pointers->active()){
    // Local tokens are permanently invalid; server session teardown
    // owns device cleanup. No positive remote completion is implied.
    s.contexts.erase(i);
    if(s.contexts.empty())s.idle_progress.stop();
    std::erase(context_stack,token(id));return CUDA_SUCCESS;
  }
  auto reply=i->second->pointers->close(deadline());
  s.contexts.erase(i);
  if(s.contexts.empty())s.idle_progress.stop();
  std::erase(context_stack,token(id));
  return status(reply.io,reply.status);
}
CUresult native_primary_device(State& s,CUdevice dev,CUdevice& actual){
  auto route=route_device(s,dev);
  if(!route||route->route!=DeviceRoute::native||!s.native_driver)return CUDA_ERROR_INVALID_DEVICE;
  auto rc=s.native_driver->get(&actual,static_cast<int>(route->info.ordinal));if(rc!=CUDA_SUCCESS)return rc;
  CUuuid uuid{};rc=s.native_driver->uuid(&uuid,actual);if(rc!=CUDA_SUCCESS)return rc;
  return std::memcmp(uuid.bytes,route->info.uuid.data(),16)==0?CUDA_SUCCESS:CUDA_ERROR_INVALID_DEVICE;
}
CUresult check_device(State& s,CUdevice device){
  if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
  auto route=route_device(s,device);
  if(!route)return CUDA_ERROR_INVALID_DEVICE;
  return route->route==DeviceRoute::remote&&get_device(s,device)?CUDA_SUCCESS:CUDA_ERROR_NOT_SUPPORTED;
}
}
RF_EXPORT CUresult CUDAAPI cuCtxCreate_v2(CUcontext* out,unsigned int flags,CUdevice device){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(!route_device(s,device))return CUDA_ERROR_INVALID_DEVICE;
    if(!out||flags)return CUDA_ERROR_INVALID_VALUE;
    *out=nullptr;
    if(context_stack.size()>=1024)return CUDA_ERROR_OUT_OF_MEMORY;
    context_stack.reserve(context_stack.size()+1);
    std::uintptr_t id=0;auto rc=open_context(s,device,id);if(rc!=CUDA_SUCCESS)return rc;
    context_stack.push_back(token(id));*out=token(id);return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxDestroy_v2(CUcontext ctx){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    auto id=reinterpret_cast<std::uintptr_t>(ctx);
    if(!id||std::any_of(s.devices.begin(),s.devices.end(),[&](const RemoteDevice& d){return d.primary_id==id;})||std::any_of(s.native_primary.begin(),s.native_primary.end(),[&](const State::PrimarySlot& d){return d.id==id;}))return CUDA_ERROR_INVALID_CONTEXT;
    return close_context(s,id);
  });
}
RF_EXPORT CUresult CUDAAPI cuDevicePrimaryCtxRetain(CUcontext* out,CUdevice dev){
  return guarded([&](State& s){
    if(s.initialized&&dev>=0&&static_cast<std::size_t>(dev)<s.native_primary.size()){
      if(!out)return CUDA_ERROR_INVALID_VALUE;*out=nullptr;
      auto& slot=s.native_primary[static_cast<std::size_t>(dev)];
      if(slot.retains==std::numeric_limits<unsigned int>::max())return CUDA_ERROR_OUT_OF_MEMORY;
      if(slot.id){if(!live(find_context(s,token(slot.id))))return CUDA_ERROR_INVALID_CONTEXT;}
      else{auto rc=open_context(s,dev,slot.id,true);if(rc!=CUDA_SUCCESS)return rc;}
      ++slot.retains;*out=token(slot.id);return CUDA_SUCCESS;
    }
    auto rc=check_device(s,dev);if(rc!=CUDA_SUCCESS)return rc;
    auto& slot=*get_device(s,dev);
    if(!out)return CUDA_ERROR_INVALID_VALUE;*out=nullptr;
    if(slot.primary_id){
      if(!live(find_context(s,token(slot.primary_id))))return CUDA_ERROR_INVALID_CONTEXT;
    }else{rc=open_context(s,dev,slot.primary_id);if(rc!=CUDA_SUCCESS)return rc;}
    if(slot.retains==std::numeric_limits<unsigned int>::max())return CUDA_ERROR_OUT_OF_MEMORY;
    ++slot.retains;*out=token(slot.primary_id);return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuDevicePrimaryCtxRelease_v2(CUdevice dev){
  return guarded([&](State& s){
    if(s.initialized&&dev>=0&&static_cast<std::size_t>(dev)<s.native_primary.size()){
      auto& slot=s.native_primary[static_cast<std::size_t>(dev)];
      if(!slot.id||!slot.retains)return CUDA_ERROR_INVALID_CONTEXT;
      if(slot.retains>1){--slot.retains;return CUDA_SUCCESS;}
      auto rc=close_context(s,slot.id);
      if(rc==CUDA_SUCCESS){slot.id=0;slot.retains=0;}
      return rc;
    }
    auto rc=check_device(s,dev);if(rc!=CUDA_SUCCESS)return rc;
    auto& slot=*get_device(s,dev);
    if(!slot.primary_id||!slot.retains)return CUDA_ERROR_INVALID_CONTEXT;
    if(slot.retains>1){--slot.retains;return CUDA_SUCCESS;}
    auto id=slot.primary_id;
    auto result=close_context(s,id);
    // A rejected close must preserve the primary retain and context token.
    if(!s.contexts.contains(id)){slot.primary_id=0;slot.retains=0;}
    return result;
  });
}
RF_EXPORT CUresult CUDAAPI cuDevicePrimaryCtxGetState(CUdevice dev,unsigned int* flags,int* active){
  return guarded([&](State& s){
    if(s.initialized&&dev>=0&&static_cast<std::size_t>(dev)<s.native_primary.size()){
      if(!flags||!active)return CUDA_ERROR_INVALID_VALUE;
      CUdevice actual=0;auto rc=native_primary_device(s,dev,actual);if(rc!=CUDA_SUCCESS)return rc;
      return s.native_driver->primary_state(actual,flags,active);
    }
    auto rc=check_device(s,dev);if(rc!=CUDA_SUCCESS)return rc;
    auto& slot=*get_device(s,dev);
    if(!flags||!active)return CUDA_ERROR_INVALID_VALUE;
    *flags=0;*active=slot.retains&&live(find_context(s,token(slot.primary_id)))?1:0;return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuDevicePrimaryCtxSetFlags_v2(CUdevice dev,unsigned int flags){
  return guarded([&](State& s){
    if(s.initialized&&dev>=0&&static_cast<std::size_t>(dev)<s.native_primary.size()){
      CUdevice actual=0;auto rc=native_primary_device(s,dev,actual);if(rc!=CUDA_SUCCESS)return rc;
      return s.native_driver->primary_flags(actual,flags);
    }
    auto rc=check_device(s,dev);if(rc!=CUDA_SUCCESS)return rc;
    auto& slot=*get_device(s,dev);
    if(flags)return CUDA_ERROR_NOT_SUPPORTED;
    if(slot.primary_id&&slot.retains)return CUDA_ERROR_PRIMARY_CONTEXT_ACTIVE;
    return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuDevicePrimaryCtxReset_v2(CUdevice dev){
  return guarded([&](State& s){
    if(s.initialized&&dev>=0&&static_cast<std::size_t>(dev)<s.native_primary.size()){
      // Native primary contexts are shared with other CUDA users in this process.
      // Reset is deliberately unsupported until exclusive ownership can be established.
      return CUDA_ERROR_NOT_SUPPORTED;
    }
    auto rc=check_device(s,dev);if(rc!=CUDA_SUCCESS)return rc;
    auto& slot=*get_device(s,dev);
    if(!slot.primary_id)return CUDA_SUCCESS;
    auto ctx=find_context(s,token(slot.primary_id));
    if(!live(ctx))return CUDA_ERROR_INVALID_CONTEXT;
    if(!ctx->transfers.empty()||!ctx->device_leases.empty())return CUDA_ERROR_NOT_READY;
    if(s.host_allocations.has_owner(ctx->id))return CUDA_ERROR_NOT_SUPPORTED;
    if(!(ctx->features&feature_context_reset))return CUDA_ERROR_NOT_SUPPORTED;
    auto reply=ctx->pointers->reset_context(deadline());rc=status(reply.io,reply.status);
    if(rc==CUDA_SUCCESS||!ctx->pointers->active()){
      ctx->thread_streams.clear();ctx->objects.clear();ctx->modules.clear();ctx->ptx_sources.clear();ctx->functions.clear();
    }
    // Retain count and logical context ID survive successful reset.
    return rc;
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxGetCurrent(CUcontext* out){
  return guarded([&](State& s){if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;if(!out)return CUDA_ERROR_INVALID_VALUE;*out=owns(s)?current_context():nullptr;return CUDA_SUCCESS;});
}
RF_EXPORT CUresult CUDAAPI cuCtxSetCurrent(CUcontext ctx){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(ctx&&!live(find_context(s,ctx)))return CUDA_ERROR_INVALID_CONTEXT;
    if(ctx){if(context_stack.empty())context_stack.push_back(ctx);else context_stack.back()=ctx;}
    else if(!context_stack.empty())context_stack.pop_back();
    return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxPushCurrent_v2(CUcontext ctx){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(!live(find_context(s,ctx)))return CUDA_ERROR_INVALID_CONTEXT;
    if(context_stack.size()>=1024)return CUDA_ERROR_OUT_OF_MEMORY;
    context_stack.push_back(ctx);return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxPopCurrent_v2(CUcontext* out){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(!out)return CUDA_ERROR_INVALID_VALUE;
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    *out=context_stack.back();context_stack.pop_back();return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuCtxGetDevice(CUdevice* out){
  return guarded([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;if(!out)return CUDA_ERROR_INVALID_VALUE;*out=bound(s)->device;return CUDA_SUCCESS;});
}
// Native CUDA page-locked host allocations only. Do not substitute malloc
// or OS page locking for CUDA DMA registration in remote-only mode.
RF_EXPORT CUresult CUDAAPI cuMemHostAlloc(void** out,std::size_t bytes,unsigned int flags){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    if(!out||!bytes)return CUDA_ERROR_INVALID_VALUE;
    *out=nullptr;
    if(flags)return CUDA_ERROR_NOT_SUPPORTED;
    auto c=bound(s);if(!live(c))return CUDA_ERROR_INVALID_CONTEXT;
    if(!c->native){
      if(!s.remote_locked_host)return CUDA_ERROR_NOT_SUPPORTED;
      auto extent=locked_host_extent(bytes);if(!extent)return CUDA_ERROR_INVALID_VALUE;
      auto entry=s.host_allocations.reserve(c->id,bytes,HostAllocations::Kind::os_locked,extent);
      if(!entry)return CUDA_ERROR_OUT_OF_MEMORY;
      entry->pointer=allocate_locked_host(extent);
      if(!entry->pointer){s.host_allocations.release(*entry);return CUDA_ERROR_OUT_OF_MEMORY;}
      *out=entry->pointer;return CUDA_SUCCESS;
    }
    if(!s.native_driver->host_alloc||!s.native_driver->host_free)return CUDA_ERROR_NOT_SUPPORTED;
    auto entry=s.host_allocations.reserve(c->id,bytes);if(!entry)return CUDA_ERROR_OUT_OF_MEMORY;
    auto rc=c->native->invoke([&](NativeDriver& d){return d.host_alloc(&entry->pointer,bytes,0);});
    if(rc!=CUDA_SUCCESS){
      // An allocation may have succeeded before native context restoration failed.
      // Retain accounting and refuse context close rather than lose ownership.
      if(!entry->pointer)s.host_allocations.release(*entry);
      return rc;
    }
    if(!entry->pointer){s.host_allocations.release(*entry);return CUDA_ERROR_UNKNOWN;}
    *out=entry->pointer;return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuMemAllocHost_v2(void** out,std::size_t bytes){
  return cuMemHostAlloc(out,bytes,0);
}
RF_EXPORT CUresult CUDAAPI cuMemFreeHost(void* pointer){
  return guarded([&](State& s){
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    auto entry=s.host_allocations.find(pointer);if(!entry)return CUDA_ERROR_INVALID_VALUE;
    if(entry->leases)return CUDA_ERROR_NOT_READY;
    // OS mappings do not depend on a live remote session; allow cleanup after
    // transport failure. No device can DMA directly to these pages yet.
    if(entry->kind==HostAllocations::Kind::os_locked){
      if(!free_locked_host(pointer,entry->charged))return CUDA_ERROR_UNKNOWN;
      s.host_allocations.release(*entry);return CUDA_SUCCESS;
    }
    auto c=bound(s);if(!live(c)||c->id!=entry->owner||!c->native)return CUDA_ERROR_INVALID_CONTEXT;
    return c->native->invoke([&](NativeDriver& d){
      auto rc=d.host_free(pointer);
      if(rc==CUDA_SUCCESS)s.host_allocations.release(*entry);
      return rc;
    });
  });
}
RF_EXPORT CUresult CUDAAPI cuMemGetInfo_v2(std::size_t* free,std::size_t* total){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    if(!free||!total)return CUDA_ERROR_INVALID_VALUE;
    if(auto c=bound(s);c->native)return c->native->invoke([&](NativeDriver& d){return d.mem_info(free,total);});
    auto r=bound(s)->pointers->memory_info(deadline());auto rc=status(r.io,r.status);
    if(rc!=CUDA_SUCCESS)return rc;
    if(r.data.size()!=16)return CUDA_ERROR_UNKNOWN;
    auto read=[&](std::size_t pos){std::uint64_t v=0;for(unsigned j=0;j<8;++j)v=(v<<8)|r.data[pos+j];return v;};
    auto a=read(0),b=read(8);
    if(a>b||b>std::numeric_limits<std::size_t>::max())return CUDA_ERROR_UNKNOWN;
    *free=static_cast<std::size_t>(a);*total=static_cast<std::size_t>(b);return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuMemAlloc_v2(CUdeviceptr* out,std::size_t bytes){
  return guarded_context([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;if(!out||!bytes)return CUDA_ERROR_INVALID_VALUE;
    *out=0;
    if(auto c=bound(s);c->native){
      std::lock_guard allocation(s.native_allocation_mutex);
      CUdeviceptr p=0;
      bool registered=false;
      auto rc=c->native->invoke([&](NativeDriver& d){
        auto result=d.alloc(&p,bytes);if(result!=CUDA_SUCCESS)return result;
        try{if(s.native_ranges.insert(c->id,p,bytes,s.addresses)){registered=true;return CUDA_SUCCESS;}}
        catch(...){d.release(p);throw;}
        return d.release(p)==CUDA_SUCCESS?CUDA_ERROR_OUT_OF_MEMORY:CUDA_ERROR_UNKNOWN;
      });
      if(rc==CUDA_SUCCESS)*out=p;
      // If context restoration failed after allocation, preserve the entry
      // until context teardown; do not publish the pointer to the caller.
      else if(!registered&&p&&!c->native->active())return CUDA_ERROR_UNKNOWN;
      return rc;
    }
    auto r=bound(s)->pointers->allocate(bytes,deadline());auto rc=status(r.io,r.status);if(rc==CUDA_SUCCESS)*out=static_cast<CUdeviceptr>(r.pointer);return rc;});
}
RF_EXPORT CUresult CUDAAPI cuMemFree_v2(CUdeviceptr ptr){
  return guarded_context([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    if(bound(s)->device_leases.busy(ptr))return CUDA_ERROR_NOT_READY;
    if(auto c=bound(s);c->native){
      std::lock_guard allocation(s.native_allocation_mutex);
      if(!s.native_ranges.owns_base(c->id,ptr))return CUDA_ERROR_INVALID_VALUE;
      return c->native->invoke([&](NativeDriver& d){auto rc=d.release(ptr);if(rc==CUDA_SUCCESS)s.native_ranges.erase(c->id,ptr);return rc;});
    }
    auto r=bound(s)->pointers->free(ptr,deadline());return status(r.io,r.status);});
}
namespace { CUresult sync_context(Context&,TcpDeadline); }
RF_EXPORT CUresult CUDAAPI cuMemcpyHtoD_v2(CUdeviceptr dst,const void* src,std::size_t bytes){
  return guarded_context([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;if(!src&&bytes)return CUDA_ERROR_INVALID_VALUE;
    if(auto c=bound(s);c->native){if(!s.native_ranges.contains(c->id,dst,bytes))return CUDA_ERROR_INVALID_VALUE;return c->native->invoke([&](NativeDriver& d){return d.upload(dst,src,bytes);});}
    auto c=bound(s);if(!s.addresses.resolve(c->id,dst,bytes))return CUDA_ERROR_INVALID_VALUE;
    if(!bytes)return CUDA_SUCCESS;
    auto d=deadline();
    // Resolve all deferred host writes before reading or overwriting host data.
    if(!c->transfers.empty()||c->writeback_order_uncertain){
      auto rc=sync_context(*c,d);if(rc!=CUDA_SUCCESS)return rc;
    }
    auto r=c->pointers->upload(dst,{static_cast<const std::uint8_t*>(src),bytes},d);auto rc=status(r.io,r.status);
    if(rc!=CUDA_SUCCESS){c->writeback_order_uncertain=true;return rc;}
    return (c->features&feature_dependency_retire)?CUDA_SUCCESS:sync_context(*c,d);});
}
RF_EXPORT CUresult CUDAAPI cuMemcpyDtoH_v2(void* dst,CUdeviceptr src,std::size_t bytes){
  return guarded_context([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;if(!dst&&bytes)return CUDA_ERROR_INVALID_VALUE;
    if(auto c=bound(s);c->native){if(!s.native_ranges.contains(c->id,src,bytes))return CUDA_ERROR_INVALID_VALUE;return c->native->invoke([&](NativeDriver& d){return d.download(dst,src,bytes);});}
    auto c=bound(s);if(!s.addresses.resolve(c->id,src,bytes))return CUDA_ERROR_INVALID_VALUE;
    if(!bytes)return CUDA_SUCCESS;
    auto d=deadline();
    // Resolve all deferred host writes before reading or overwriting host data.
    if(!c->transfers.empty()||c->writeback_order_uncertain){
      auto rc=sync_context(*c,d);if(rc!=CUDA_SUCCESS)return rc;
    }
    auto r=c->pointers->download(src,{static_cast<std::uint8_t*>(dst),bytes},d);auto rc=status(r.io,r.status);
    if(rc!=CUDA_SUCCESS){c->writeback_order_uncertain=true;return rc;}
    return (c->features&feature_dependency_retire)?CUDA_SUCCESS:sync_context(*c,d);});
}
namespace {
// For future queued transfers. The caller holds the context operation lock
// and keeps the lease until confirmed completion, not merely RPC submission.
DeviceLeases::Lease acquire_device_lease(State& s,Context& c,CUdeviceptr p,std::uint64_t bytes){
  return c.device_leases.acquire(p,bytes,[&](std::uint64_t address,std::uint64_t length)->std::optional<std::uint64_t>{
    if(c.native)return s.native_ranges.resolve_base(c.id,address,length);
    auto range=s.addresses.resolve(c.id,address,length);
    if(!range)return {};
    return range->base;
  });
}
bool valid_range(State& s,Context& c,CUdeviceptr p,std::size_t bytes){
  return c.native?s.native_ranges.contains(c.id,p,bytes):s.addresses.resolve(c.id,p,bytes).has_value();
}
// Called only after a positive public fence, under the context lock.
// The transport validates the entire response before touching destination.
template<class Parts>
std::optional<TransferCompletion::WritebackBatchResult> collect_fence_batch(Context& c,Parts parts,
    unsigned char* destination,TcpDeadline d,CUresult& rc){
  using Result=TransferCompletion::WritebackBatchResult;
  const bool enabled=optimization_enabled("RINFABRIC_HOST_ASYNC_BATCH_COLLECT");
  if(!enabled||
     (c.features&download_collect_batch_features)!=download_collect_batch_features)return {};
  std::array<DownloadRequest,download_collect_batch_limit> requests{};
  std::size_t count=0,bytes=0;
  for(auto part:parts){
    if(count==requests.size())break;
    requests[count]={part.remote,part.bytes};
    if(!download_collect_reply_size(std::span(requests).first(count+1),c.frame_limit))break;
    ++count;bytes+=part.bytes;
  }
  if(count<2)return {}; // singleton or frame limit: existing collection path
  auto result=c.pointers->collect_download_batch(std::span(requests).first(count),
    std::span<std::uint8_t>(destination,bytes),d);
  rc=status(result.io,result.status);
  if(result.io!=IoStatus::ok||result.completed>bytes||
     (result.status==MemoryStatus::ok&&result.completed!=bytes)||
     (result.status!=MemoryStatus::ok&&result.completed==bytes)){
    if(rc==CUDA_SUCCESS)rc=CUDA_ERROR_UNKNOWN;
    return Result{Result::State::uncertain,0};
  }
  return Result{result.status==MemoryStatus::ok?Result::State::complete:
    result.status==MemoryStatus::not_ready?Result::State::not_ready:Result::State::uncertain,
    static_cast<std::size_t>(result.completed)};
}
CUresult collect_writebacks(Context& c,std::optional<TransferCompletion::EventFence> fence,TcpDeadline d){
  if(c.native)return CUDA_SUCCESS;
  CUresult rc=CUDA_SUCCESS;
  auto ok=c.transfers.collect_writebacks(fence,[&](std::uint64_t ticket,void* dst,std::size_t bytes){
    auto reply=c.pointers->collect_download(ticket,bytes,d);
    rc=status(reply.io,reply.status);
    if(rc!=CUDA_SUCCESS)return false;
    if(reply.data.size()!=bytes){rc=CUDA_ERROR_UNKNOWN;return false;}
    std::memcpy(dst,reply.data.data(),bytes);return true;
  },[&](auto parts,auto* dst){return collect_fence_batch(c,parts,dst,d,rc);});
  return ok?CUDA_SUCCESS:rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;
}
CUresult collect_dependencies(Context& c,const TransferCompletion::TicketSet& tickets,TcpDeadline d){
  if(c.native)return CUDA_SUCCESS;
  CUresult rc=CUDA_SUCCESS;
  auto ok=c.transfers.collect_dependencies(tickets,[&](std::uint64_t ticket,void* dst,std::size_t bytes){
    auto reply=c.pointers->collect_download(ticket,bytes,d);
    rc=status(reply.io,reply.status);
    if(rc!=CUDA_SUCCESS)return false;
    if(reply.data.size()!=bytes){rc=CUDA_ERROR_UNKNOWN;return false;}
    std::memcpy(dst,reply.data.data(),bytes);return true;
  },[&](auto parts,auto* dst){return collect_fence_batch(c,parts,dst,d,rc);});
  return ok?CUDA_SUCCESS:rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;
}
CUresult sync_context(Context& c,TcpDeadline d){
  CUresult rc;
  if(c.native)rc=c.native->invoke([](NativeDriver& driver){return driver.sync();});
  else{auto r=c.pointers->context_sync(d);rc=status(r.io,r.status);}
  if(rc==CUDA_SUCCESS)rc=collect_writebacks(c,std::nullopt,d);
  // Only a successful backend fence may release transfer leases.
  auto& s=state();
  std::lock_guard lock(s.host_lease_mutex);
  if(rc==CUDA_SUCCESS){c.transfers.confirm_context();c.distributed_quarantine.clear();c.writeback_order_uncertain=false;}
  else c.transfers.mark_uncertain();
  return rc;
}
// The caller owns this context's operation lock (or exclusively lends
// the already-locked context to a rank worker). Collect/retire only the
// dependency set captured for this fence; unrelated DtoH stays pending.
CUresult sync_stream_context(State& s,Context& c,std::uint64_t h,CompletionStream identity,TcpDeadline d){
  auto covered=c.transfers.snapshot_dependencies(identity);
  if(!c.native&&c.writeback_order_uncertain&&(c.transfers.has_writebacks()||((c.features&feature_dependency_retire)&&!c.transfers.empty())))return CUDA_ERROR_NOT_SUPPORTED;
  if(!c.native&&c.transfers.untracked_legacy_writeback(identity,covered))return CUDA_ERROR_NOT_SUPPORTED;
  CUresult rc;
  if(c.native)rc=c.native->invoke([&](NativeDriver& driver){return driver.stream_sync(reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(h)));});
  else{auto r=c.pointers->stream_sync(h,d);rc=status(r.io,r.status);}
  if(rc==CUDA_SUCCESS)rc=collect_dependencies(c,covered,d);
  std::lock_guard lock(s.host_lease_mutex);
  if(rc==CUDA_SUCCESS){
    if(!c.native&&(c.features&feature_dependency_retire))c.transfers.confirm_dependencies(covered);
    else c.transfers.confirm_stream(identity);
  }else c.transfers.mark_uncertain();
  return rc;
}
}
RF_EXPORT CUresult CUDAAPI cuMemcpyPeer(CUdeviceptr dst,CUcontext dst_ctx,CUdeviceptr src,CUcontext src_ctx,std::size_t bytes){
  return guarded_pair(dst_ctx,src_ctx,[&](State& s,Context& destination,Context& source){
    auto a=&destination,b=&source;
    if(!valid_range(s,*a,dst,bytes)||!valid_range(s,*b,src,bytes))return CUDA_ERROR_INVALID_VALUE;
    if(!bytes)return CUDA_SUCCESS;
    if(a==b&&dst!=src&&(dst>src?dst-src:src-dst)<bytes)return CUDA_ERROR_INVALID_VALUE;
    auto d=deadline();
    auto rc=sync_context(*b,d);if(rc!=CUDA_SUCCESS)return rc;
    if(a!=b){rc=sync_context(*a,d);if(rc!=CUDA_SUCCESS)return rc;}
    if(a==b){
      if(dst==src)return CUDA_SUCCESS;
      if(a->native)return a->native->invoke([&](NativeDriver& driver){return driver.copy(dst,src,bytes);});
      auto reply=a->pointers->copy(dst,src,bytes,d);return status(reply.io,reply.status);
    }
    if(a->native&&b->native&&optimization_enabled("RINFABRIC_NATIVE_PEER_COPY")){
      auto native=a->native->try_peer_copy_from(*b->native,dst,src,bytes);
      if(native){
        if(*native!=CUDA_SUCCESS){a->writeback_order_uncertain=true;b->writeback_order_uncertain=true;return *native;}
        rc=sync_context(*a,d);
        if(rc==CUDA_SUCCESS)rc=sync_context(*b,d);
        if(rc!=CUDA_SUCCESS){a->writeback_order_uncertain=true;b->writeback_order_uncertain=true;}
        return rc;
      }
    }
    if(!a->native&&!b->native){
      auto reply=a->pointers->copy_from(*b->pointers,dst,src,bytes,d);
      rc=status(reply.io,reply.status);
      if(rc!=CUDA_SUCCESS||reply.completed!=bytes){a->writeback_order_uncertain=true;b->writeback_order_uncertain=true;return rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;}
      return sync_context(*a,d);
    }
    auto result=staged_copy(dst,src,bytes,
      [&](std::uint64_t address,std::span<std::uint8_t> chunk){
        if(std::chrono::steady_clock::now()>=d){rc=CUDA_ERROR_UNKNOWN;return false;}
        if(b->native)rc=b->native->invoke([&](NativeDriver& driver){return driver.download(chunk.data(),address,chunk.size());});
        else{auto reply=b->pointers->download(address,chunk,d);rc=status(reply.io,reply.status);if(rc==CUDA_SUCCESS&&reply.completed!=chunk.size())rc=CUDA_ERROR_UNKNOWN;}
        return rc==CUDA_SUCCESS;
      },
      [&](std::uint64_t address,std::span<const std::uint8_t> chunk){
        if(std::chrono::steady_clock::now()>=d){rc=CUDA_ERROR_UNKNOWN;return false;}
        if(a->native)rc=a->native->invoke([&](NativeDriver& driver){return driver.upload(address,chunk.data(),chunk.size());});
        else{auto reply=a->pointers->upload(address,chunk,d);rc=status(reply.io,reply.status);if(rc==CUDA_SUCCESS&&reply.completed!=chunk.size())rc=CUDA_ERROR_UNKNOWN;}
        return rc==CUDA_SUCCESS;
      });
    if(result.status==StagedStatus::invalid)return CUDA_ERROR_INVALID_VALUE;
    if(result.status!=StagedStatus::ok)return rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;
    return sync_context(*a,d);
  });
}
namespace {
CUresult execute_collective(RinFabricCollectiveOpV1 op,const RinFabricCollectiveRankV1* ranks,std::size_t count,std::uint64_t bytes,std::size_t root,TcpDeadline d,std::span<const CUstream> streams={},const std::function<void()>& admitted={},
    std::span<Context* const> owned={},bool validate_only=false){
  // Nonempty owned means the calling thread already holds the shared
  // lifecycle gate and every listed context mutex for the entire batch.
  try{
    if(!ranks||!count||count>collective_rank_limit||!bytes||root>=count||bytes>std::numeric_limits<std::uint64_t>::max()/count)return CUDA_ERROR_INVALID_VALUE;
    RemotePointers::CollectiveOp operation;
    switch(op){
      case RINFABRIC_BROADCAST_V1:operation=RemotePointers::CollectiveOp::broadcast;break;
      case RINFABRIC_ALLGATHER_V1:operation=RemotePointers::CollectiveOp::allgather;break;
      case RINFABRIC_ALLREDUCE_SUM_F32_V1:operation=RemotePointers::CollectiveOp::allreduce_f32;break;
      case RINFABRIC_REDUCE_SCATTER_SUM_F32_V1:operation=RemotePointers::CollectiveOp::reduce_scatter_f32;break;
      default:return CUDA_ERROR_INVALID_VALUE;
    }
    if(op!=RINFABRIC_BROADCAST_V1&&root)return CUDA_ERROR_INVALID_VALUE;
    if((!streams.empty()&&streams.size()!=count)||(admitted&&streams.empty()))return CUDA_ERROR_INVALID_VALUE;
    const bool fp32=op==RINFABRIC_ALLREDUCE_SUM_F32_V1||op==RINFABRIC_REDUCE_SCATTER_SUM_F32_V1;
    if(fp32&&bytes%4)return CUDA_ERROR_INVALID_VALUE;
    auto& s=state();ContextGate::Shared gate;
    if(owned.empty())gate=s.gate.shared();
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    std::array<Context*,collective_rank_limit> contexts{},order{};
    std::array<RemotePointers::CollectiveRank,collective_rank_limit> args{};
    std::array<std::uint64_t,collective_rank_limit> stream_handles{};
    std::array<bool,collective_rank_limit> scoped_fence{};
    bool host_writebacks=false;
    for(std::size_t i=0;i<count;++i){
      auto* c=find_context(s,ranks[i].context);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
      if(!owned.empty()&&std::find(owned.begin(),owned.end(),c)==owned.end())return CUDA_ERROR_INVALID_CONTEXT;
      for(std::size_t j=0;j<i;++j)if(contexts[j]==c)return CUDA_ERROR_INVALID_VALUE;
      contexts[i]=order[i]=c;
    }
    // Stable order among group operations; two-context calls use std::lock
    // with rollback on contention. Process gate pins context lifetime.
    std::sort(order.begin(),order.begin()+count,[](Context* a,Context* b){return std::less<std::mutex*>{}(&a->operation_mutex,&b->operation_mutex);});
    std::array<std::unique_lock<std::mutex>,collective_rank_limit> locks{};
    if(owned.empty())for(std::size_t i=0;i<count;++i)locks[i]=std::unique_lock(order[i]->operation_mutex);
    for(std::size_t i=0;i<count;++i){
      auto& c=*contexts[i];
      finish_queued_copy(s,c,true);
      if(auto rc=take_copy_error(c);rc!=CUDA_SUCCESS)return rc;
      if(!live(&c))return CUDA_ERROR_INVALID_CONTEXT;
      if(c.native)return CUDA_ERROR_NOT_SUPPORTED;
      if(!streams.empty()){
        auto stream=c.objects.find(reinterpret_cast<std::uintptr_t>(streams[i]));
        if(stream==c.objects.end()||stream->second.kind!=SyncKind::stream||!stream->second.remote)return CUDA_ERROR_INVALID_HANDLE;
        stream_handles[i]=stream->second.remote;
        const auto identity=CompletionStream::object(reinterpret_cast<std::uintptr_t>(streams[i]));
        scoped_fence[i]=(c.features&feature_dependency_retire)&&!c.writeback_order_uncertain&&
          !c.transfers.untracked_legacy_writeback(identity,c.transfers.snapshot_dependencies(identity));
      }
      host_writebacks|=c.transfers.has_writebacks();
      const auto send_bytes=op==RINFABRIC_REDUCE_SCATTER_SUM_F32_V1?bytes*count:bytes;
      const auto recv_bytes=op==RINFABRIC_ALLGATHER_V1?bytes*count:bytes;
      if(!s.addresses.resolve(c.id,ranks[i].recv,recv_bytes))return CUDA_ERROR_INVALID_VALUE;
      if(op==RINFABRIC_BROADCAST_V1){
        if(i==root&&ranks[i].send!=ranks[i].recv)return CUDA_ERROR_NOT_SUPPORTED;
      }else{
        if(!s.addresses.resolve(c.id,ranks[i].send,send_bytes))return CUDA_ERROR_INVALID_VALUE;
        if(fp32&&(ranks[i].send%4||ranks[i].recv%4))return CUDA_ERROR_INVALID_VALUE;
        const auto send=ranks[i].send,recv=ranks[i].recv;
        const bool overlap=send<=recv?recv-send<send_bytes:send-recv<recv_bytes;
        if(overlap&&(op==RINFABRIC_ALLGATHER_V1||
           (op==RINFABRIC_ALLREDUCE_SUM_F32_V1&&send!=recv)||
           (op==RINFABRIC_REDUCE_SCATTER_SUM_F32_V1&&(recv<send||recv-send!=i*bytes))))
          return CUDA_ERROR_INVALID_VALUE;
      }
      args[i]={c.pointers.get(),ranks[i].send,ranks[i].recv};
    }
    if(std::chrono::steady_clock::now()>=d)return CUDA_ERROR_NOT_READY;
    if(validate_only)return CUDA_SUCCESS;
    // All context locks and the shared lifecycle gate remain held by
    // this worker from admission until positive completion or failure.
    // Publish delayed errors before releasing them, including exceptions.
    CUresult terminal=CUDA_ERROR_UNKNOWN;
    struct PublishError {
      std::span<Context*> contexts;CUresult& result;bool active=false;
      ~PublishError(){
        if(active&&result!=CUDA_SUCCESS)for(auto* c:contexts){
          if(c->pending_copy_error==CUDA_SUCCESS)c->pending_copy_error=result;
          c->writeback_order_uncertain=true;
        }
      }
    } publish{std::span(contexts).first(count),terminal};
    if(admitted){publish.active=true;admitted();}
    // A rank's fence is independent of other remote connections. Keep
    // host writeback publication serial (different contexts may refer
    // to overlapping host memory). Otherwise join bounded rank waves.
    auto fence=[&](std::size_t i)noexcept -> CUresult{
      try{
        if(std::chrono::steady_clock::now()>=d)return CUDA_ERROR_NOT_READY;
        if(!scoped_fence[i])return sync_context(*contexts[i],d);
        return sync_stream_context(s,*contexts[i],stream_handles[i],
          CompletionStream::object(reinterpret_cast<std::uintptr_t>(streams[i])),d);
      }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
      catch(...){return CUDA_ERROR_UNKNOWN;}
    };
    const std::size_t width=host_writebacks?1:collective_parallel_limit;
    for(std::size_t at=0;at<count;at+=width){
      const auto n=std::min(width,count-at);
      std::array<std::future<CUresult>,collective_parallel_limit> futures{};
      // If launching a worker throws, already-launched std::async
      // futures join during unwind before any context lock is released.
      for(std::size_t j=1;j<n;++j)futures[j]=std::async(std::launch::async,fence,at+j);
      auto first=fence(at);
      for(std::size_t j=1;j<n;++j){auto rc=futures[j].get();if(first==CUDA_SUCCESS)first=rc;}
      if(first!=CUDA_SUCCESS){terminal=first;return first;}
    }
    auto result=RemotePointers::collective(operation,std::span(args).first(count),bytes,root,d);
    auto rc=status(result.io,result.status);terminal=rc;
    if(rc!=CUDA_SUCCESS){
      for(std::size_t i=0;i<count;++i)if(!contexts[i]->pointers->active())contexts[i]->writeback_order_uncertain=true;
    }
    return rc;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
struct ProxyCommunicator {
  std::array<CUcontext,collective_rank_limit> contexts{};
  const std::size_t ranks;
  CollectiveRendezvous rendezvous;
  ProxyCommunicator(const CUcontext* c,std::size_t n):ranks(n),rendezvous(n){std::copy_n(c,n,contexts.begin());}
};
struct DistributedCommunicator {
  std::mutex mutex;
  CUcontext context;
  std::size_t rank,ranks;
  std::unique_ptr<DistributedRank> connection;
  const std::shared_ptr<IoCancellation> cancel;
  bool registered=false; // protected by the communicator mutex
  std::uint64_t id=0; // immutable after registry publication
  DistributedCommunicator(CUcontext c,std::size_t r,std::size_t n,std::shared_ptr<IoCancellation> token=std::make_shared<IoCancellation>()):context(c),rank(r),ranks(n),cancel(std::move(token)){}
};
struct DistributedCommunicators {
  std::mutex mutex;
  std::uint64_t next=1;
  std::unordered_map<std::uint64_t,std::shared_ptr<DistributedCommunicator>> groups;
};
DistributedCommunicators& distributed_communicators(){static DistributedCommunicators registry;return registry;}
std::shared_ptr<DistributedCommunicator> find_distributed(std::uint64_t id){
  auto& registry=distributed_communicators();std::lock_guard lock(registry.mutex);
  auto it=registry.groups.find(id);return it==registry.groups.end()?nullptr:it->second;
}
void erase_distributed(std::uint64_t id){
  auto& registry=distributed_communicators();std::lock_guard lock(registry.mutex);registry.groups.erase(id);
}
CUresult distributed_status(IoStatus io){
  switch(io){
    case IoStatus::ok:return CUDA_SUCCESS;
    case IoStatus::invalid_frame:return CUDA_ERROR_INVALID_VALUE;
    case IoStatus::timeout:return CUDA_ERROR_NOT_READY;
    case IoStatus::closed:return CUDA_ERROR_INVALID_HANDLE;
    default:return CUDA_ERROR_UNKNOWN;
  }
}
struct Communicators {
  std::mutex mutex;
  std::uint64_t next=1;
  std::unordered_map<std::uint64_t,std::shared_ptr<ProxyCommunicator>> groups;
};
Communicators& communicators(){static Communicators c;return c;}
std::shared_ptr<ProxyCommunicator> find_communicator(std::uint64_t id){
  auto& registry=communicators();std::lock_guard lock(registry.mutex);
  auto i=registry.groups.find(id);return i==registry.groups.end()?nullptr:i->second;
}
int execute_communicator(const ProxyCommunicator& group,const RendezvousRequest& req,std::span<const RendezvousBuffers> buffers,TcpDeadline end,std::span<const CUstream> streams={},const std::function<void()>& admitted={},
    std::span<Context* const> owned={},bool validate_only=false){
  std::array<RinFabricCollectiveRankV1,collective_rank_limit> args{};
  std::array<CUstream,collective_rank_limit> staged_streams{};
  const bool explicit_staged=!buffers.empty()&&buffers.front().stream!=0;
  for(std::size_t i=0;i<buffers.size();++i){
    args[i]={group.contexts[i],buffers[i].send,buffers[i].recv};
    if((buffers[i].stream!=0)!=explicit_staged)return CUDA_ERROR_INVALID_VALUE;
    if(explicit_staged)staged_streams[i]=reinterpret_cast<CUstream>(buffers[i].stream);
  }
  if(explicit_staged){
    if(!streams.empty())return CUDA_ERROR_INVALID_VALUE;
    streams=std::span(staged_streams).first(buffers.size());
  }
  return static_cast<int>(execute_collective(static_cast<RinFabricCollectiveOpV1>(req.op),args.data(),buffers.size(),req.bytes,req.root,end,streams,admitted,owned,validate_only));
}
// Registry owns futures until explicit release. A std::async future
// joins at destruction; this registry is constructed after State and
// Communicators, so outstanding workers join before either is destroyed.
struct CollectiveJobResult {
  CUresult status=CUDA_ERROR_UNKNOWN;
  std::size_t completed=0;
  RinFabricDistributedProgressV1 distributed_progress{};
  bool distributed=false;
};
struct CollectiveJobs {
  std::mutex mutex;
  std::uint64_t next=1;
  std::unordered_map<std::uint64_t,std::shared_future<CollectiveJobResult>> jobs;
};
CollectiveJobs& collective_jobs(){static CollectiveJobs j;return j;}
std::shared_future<CollectiveJobResult> find_collective_job(std::uint64_t id){
  auto& j=collective_jobs();std::lock_guard lock(j.mutex);
  auto i=j.jobs.find(id);return i==j.jobs.end()?std::shared_future<CollectiveJobResult>{}:i->second;
}
struct StagedCommunicatorBatch {
  std::uint64_t comm;
  CollectiveMultiBatch batch;
  CollectiveGroupScopes scopes;
  TcpDeadline deadline;
  struct ContextOrder {CUcontext context=nullptr;std::size_t sequence=0;};
  std::array<ContextOrder,collective_multi_limit*collective_rank_limit> order{};
  std::size_t used=0;
  StagedCommunicatorBatch(std::uint64_t id,TcpDeadline end):comm(id),scopes(id),deadline(end){}
  bool record(CUcontext context,std::size_t sequence)noexcept{
    for(std::size_t i=0;i<used;++i)if(order[i].context==context){
      if(sequence<=order[i].sequence){batch.reject();return false;}
      order[i].sequence=sequence;return true;
    }
    if(used==order.size()){batch.reject();return false;}
    order[used++]={context,sequence};return true;
  }
};
thread_local std::optional<StagedCommunicatorBatch> staged_comm;
CUresult start_staged_group(std::uint64_t comm,std::uint32_t timeout_ms,bool single){
  auto reject=[](CUresult rc){
    if(staged_comm)staged_comm->batch.reject();
    return rc;
  };
  try{
    if(!timeout_ms||timeout_ms>600000)return reject(CUDA_ERROR_INVALID_VALUE);
    if(single&&(!comm||!find_communicator(comm)))return reject(CUDA_ERROR_INVALID_HANDLE);
    auto end=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    if(!staged_comm){staged_comm.emplace(comm,end);return CUDA_SUCCESS;}
    auto& stage=*staged_comm;
    if(!stage.batch.valid())return CUDA_ERROR_INVALID_VALUE;
    if(!stage.scopes.push(comm))return reject(CUDA_ERROR_INVALID_VALUE);
    stage.deadline=std::min(stage.deadline,end);
    // A successful Start always requires a matching End. On a failed
    // deadline check, roll back only this newly added nesting level.
    if(std::chrono::steady_clock::now()>=stage.deadline){
      stage.scopes.pop_inner();return reject(CUDA_ERROR_NOT_READY);
    }
    return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return reject(CUDA_ERROR_OUT_OF_MEMORY);}
  catch(...){return reject(CUDA_ERROR_UNKNOWN);}
}
CUresult close_inner_group(){
  auto& stage=*staged_comm;
  if(!stage.batch.valid())return CUDA_ERROR_INVALID_VALUE;
  if(std::chrono::steady_clock::now()>=stage.deadline){
    stage.batch.reject();return CUDA_ERROR_NOT_READY;
  }
  return CUDA_SUCCESS;
}
CUresult stage_rank(std::uint64_t comm,std::size_t rank,RinFabricCollectiveOpV1 op,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,
    std::uint32_t timeout_ms,std::uintptr_t stream=0){
  if(!staged_comm)return CUDA_ERROR_INVALID_VALUE;
  auto& stage=*staged_comm;
  if(!stage.scopes.permits(comm)||!timeout_ms||timeout_ms>600000){stage.batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  stage.deadline=std::min(stage.deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms));
  if(std::chrono::steady_clock::now()>=stage.deadline){stage.batch.reject();return CUDA_ERROR_NOT_READY;}
  auto group=find_communicator(comm);
  if(!group){stage.batch.reject();return CUDA_ERROR_INVALID_HANDLE;}
  std::size_t sequence=0;
  if(!stage.batch.add(comm,group->ranks,rank,{static_cast<std::uint32_t>(op),bytes,root},{send,recv,stream},&sequence)||
     !stage.record(group->contexts[rank],sequence))return CUDA_ERROR_INVALID_VALUE;
  return CUDA_SUCCESS;
}
CUresult communicator_status(RendezvousResult result){
  switch(result.code){
    case RendezvousCode::executed:return static_cast<CUresult>(result.backend_status);
    case RendezvousCode::invalid:case RendezvousCode::mismatch:return CUDA_ERROR_INVALID_VALUE;
    case RendezvousCode::timeout:case RendezvousCode::busy:return CUDA_ERROR_NOT_READY;
    case RendezvousCode::closed:return CUDA_ERROR_INVALID_HANDLE;
    default:return CUDA_ERROR_UNKNOWN;
  }
}
CollectiveJobResult execute_staged_group(const StagedCommunicatorBatch& stage,const std::function<void()>& admitted={}){
  CollectiveJobResult result{};
  try{
    if(!stage.batch.complete()){result.status=CUDA_ERROR_INVALID_VALUE;return result;}
    if(stage.comm&&!find_communicator(stage.comm)){result.status=CUDA_ERROR_INVALID_HANDLE;return result;}
    std::array<std::shared_ptr<ProxyCommunicator>,collective_multi_limit> owners{};
    std::array<CollectiveRendezvous*,collective_multi_limit> groups{};
    for(std::size_t i=0;i<stage.batch.groups();++i){
      owners[i]=find_communicator(stage.batch.id(i));
      if(!owners[i]){result.status=CUDA_ERROR_INVALID_HANDLE;return result;}
      groups[i]=&owners[i]->rendezvous;
    }
    auto& s=state();auto gate=s.gate.shared();
    if(stage.batch.size()&&!s.initialized){result.status=CUDA_ERROR_NOT_INITIALIZED;return result;}
    constexpr auto capacity=collective_multi_limit*collective_rank_limit;
    std::array<Context*,capacity> contexts{};
    std::size_t count=0;
    for(std::size_t i=0;i<stage.batch.groups();++i)for(std::size_t j=0;j<owners[i]->ranks;++j){
      auto* c=find_context(s,owners[i]->contexts[j]);
      if(!c){result.status=CUDA_ERROR_INVALID_CONTEXT;return result;}
      if(std::find(contexts.begin(),contexts.begin()+count,c)==contexts.begin()+count)contexts[count++]=c;
    }
    auto owned=std::span(contexts).first(count);
    std::sort(owned.begin(),owned.end(),[](Context* a,Context* b){return std::less<std::mutex*>{}(&a->operation_mutex,&b->operation_mutex);});
    std::array<std::unique_lock<std::mutex>,capacity> locks{};
    for(std::size_t i=0;i<count;++i)locks[i]=std::unique_lock(owned[i]->operation_mutex);
    // Preflight every operation before exposing admission or performing
    // collective writes. Drain earlier host queues under union ownership.
    for(std::size_t i=0;i<stage.batch.size();++i){
      auto step=stage.batch.step(i);const auto& b=stage.batch.batch(step.slot);const auto& op=b.operation(step.ordinal);
      auto rc=static_cast<CUresult>(execute_communicator(*owners[step.slot],op.request,
        std::span(op.buffers).first(b.ranks()),stage.deadline,{},{},owned,true));
      if(rc!=CUDA_SUCCESS){result.status=rc;return result;}
    }
    bool accepted=false;
    // Publish delayed failures while every affected context is still
    // pinned. Synchronous callers instead receive the direct status.
    struct BatchError {
      std::span<Context*> contexts;CollectiveJobResult& result;bool& accepted;
      ~BatchError(){if(accepted&&result.status!=CUDA_SUCCESS)for(auto* c:contexts){
        if(c->pending_copy_error==CUDA_SUCCESS)c->pending_copy_error=result.status;
        c->writeback_order_uncertain=true;
      }}
    } publish{owned,result,accepted};
    result.status=communicator_status(CollectiveRendezvous::submit_multi(stage.batch,
      std::span(groups).first(stage.batch.groups()),stage.deadline,result.completed,
      [&](std::size_t slot,const RendezvousRequest& req,std::span<const RendezvousBuffers> buffers,TcpDeadline end){
        if(admitted&&!accepted){admitted();accepted=true;}
        return execute_communicator(*owners[slot],req,buffers,end,{},{},owned);
      }));
    return result;
  }catch(const std::bad_alloc&){result.status=CUDA_ERROR_OUT_OF_MEMORY;return result;}
  catch(...){result.status=CUDA_ERROR_UNKNOWN;return result;}
}
}
RF_EXPORT CUresult CUDAAPI rinfabricCollectiveV1(RinFabricCollectiveOpV1 op,const RinFabricCollectiveRankV1* ranks,std::size_t count,std::uint64_t bytes,std::size_t root){
  return execute_collective(op,ranks,count,bytes,root,deadline());
}
RF_EXPORT CUresult CUDAAPI rinfabricCommCreateV1(const CUcontext* contexts,std::size_t count,std::uint64_t* comm){
  if(!comm)return CUDA_ERROR_INVALID_VALUE;
  *comm=0;
  try{
    if(!contexts||!count||count>collective_rank_limit)return CUDA_ERROR_INVALID_VALUE;
    auto& s=state();auto gate=s.gate.shared();
    if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
    for(std::size_t i=0;i<count;++i){
      auto* c=find_context(s,contexts[i]);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
      for(std::size_t j=0;j<i;++j)if(contexts[j]==contexts[i])return CUDA_ERROR_INVALID_VALUE;
      std::lock_guard lock(c->operation_mutex);
      // Drain outstanding lane ownership before inspecting remote state.
      finish_queued_copy(s,*c,true);
      if(auto rc=take_copy_error(*c);rc!=CUDA_SUCCESS)return rc;
      if(!live(c))return CUDA_ERROR_INVALID_CONTEXT;
      if(c->native)return CUDA_ERROR_NOT_SUPPORTED;
    }
    auto group=std::make_shared<ProxyCommunicator>(contexts,count);
    auto& registry=communicators();std::lock_guard lock(registry.mutex);
    if(registry.groups.size()>=64||registry.next==std::numeric_limits<std::uint64_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
    const auto id=registry.next++;
    registry.groups.emplace(id,std::move(group));*comm=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricGroupStartV1(std::uint64_t comm,std::uint32_t timeout_ms){
  return start_staged_group(comm,timeout_ms,true);
}
RF_EXPORT CUresult CUDAAPI rinfabricGroupStartMultiV1(std::uint32_t timeout_ms){
  return start_staged_group(0,timeout_ms,false);
}
RF_EXPORT CUresult CUDAAPI rinfabricGroupAbortV1(){
  if(!staged_comm)return CUDA_ERROR_INVALID_VALUE;
  staged_comm.reset();return CUDA_SUCCESS;
}
RF_EXPORT CUresult CUDAAPI rinfabricGroupEndV1(std::size_t* completed){
  if(!staged_comm)return CUDA_ERROR_INVALID_VALUE;
  if(!completed){staged_comm.reset();return CUDA_ERROR_INVALID_VALUE;}
  *completed=0;
  if(staged_comm->scopes.pop_inner())return close_inner_group();
  auto stage=std::move(*staged_comm);staged_comm.reset();
  const auto result=execute_staged_group(stage);
  *completed=result.completed;return result.status;
}
RF_EXPORT CUresult CUDAAPI rinfabricGroupEndAsyncV1(std::uint64_t* job){
  if(job)*job=0;
  if(!staged_comm)return CUDA_ERROR_INVALID_VALUE;
  if(!job){staged_comm.reset();return CUDA_ERROR_INVALID_VALUE;}
  if(staged_comm->scopes.pop_inner())return close_inner_group();
  auto stage=std::move(*staged_comm);staged_comm.reset();
  if(!stage.batch.complete()||!stage.batch.size())return CUDA_ERROR_INVALID_VALUE;
  // The caller may not continue issuing commands on any participating
  // context until the worker has acquired the entire union.
  try{
    auto admission=std::make_shared<std::promise<CUresult>>();
    auto ready=admission->get_future();
    auto& registry=collective_jobs();
    std::uint64_t id=0;
    {
      std::lock_guard lock(registry.mutex);
      if(registry.jobs.size()>=async_collective_limit||registry.next==std::numeric_limits<std::uint64_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
      id=registry.next++;
      auto slot=registry.jobs.try_emplace(id).first;
      try{
        slot->second=std::async(std::launch::async,[stage=std::move(stage),admission]{
          bool accepted=false;
          const auto result=execute_staged_group(stage,[&]{admission->set_value(CUDA_SUCCESS);accepted=true;});
          if(!accepted)admission->set_value(result.status);
          return result;
        }).share();
      }catch(...){registry.jobs.erase(slot);throw;}
    }
    const auto rc=ready.get();
    if(rc!=CUDA_SUCCESS){
      auto f=find_collective_job(id);if(f.valid())f.wait();
      std::lock_guard lock(registry.mutex);registry.jobs.erase(id);return rc;
    }
    *job=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCommSubmitV1(std::uint64_t comm,std::size_t rank,RinFabricCollectiveOpV1 op,CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,std::uint32_t timeout_ms){
  try{
    if(staged_comm)return stage_rank(comm,rank,op,send,recv,bytes,root,timeout_ms);
    if(!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
    auto group=find_communicator(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    auto d=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    // No process/context/registry lock is held while ranks rendezvous.
    auto result=group->rendezvous.submit(rank,{static_cast<std::uint32_t>(op),bytes,root},{send,recv},d,
      [&](const RendezvousRequest& req,std::span<const RendezvousBuffers> buffers,TcpDeadline end){
        return execute_communicator(*group,req,buffers,end);
      });
    return communicator_status(result);
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCommStageStreamV1(std::uint64_t comm,std::size_t rank,RinFabricCollectiveOpV1 op,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,CUstream stream,std::uint32_t timeout_ms){
  if(!staged_comm)return CUDA_ERROR_INVALID_VALUE;
  const auto token=reinterpret_cast<std::uintptr_t>(stream);
  // CUDA's reserved legacy and per-thread stream sentinels are not
  // explicit proxy objects. Reject at staging, not after a prefix.
  if(token<=2){staged_comm->batch.reject();return CUDA_ERROR_INVALID_HANDLE;}
  try{return stage_rank(comm,rank,op,send,recv,bytes,root,timeout_ms,token);}
  catch(const std::bad_alloc&){staged_comm->batch.reject();return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){staged_comm->batch.reject();return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCommSubmitGroupV1(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    const RinFabricCommBuffersV1* buffers,std::size_t count,std::uint64_t bytes,std::size_t root,std::uint32_t timeout_ms){
  try{
    if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
    if(!buffers||!count||count>collective_rank_limit||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
    auto group=find_communicator(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    if(count!=group->ranks)return CUDA_ERROR_INVALID_VALUE;
    auto d=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    std::array<RendezvousBuffers,collective_rank_limit> args{};
    for(std::size_t i=0;i<count;++i)args[i]={buffers[i].send,buffers[i].recv};
    return communicator_status(group->rendezvous.submit_group({static_cast<std::uint32_t>(op),bytes,root},std::span(args).first(count),d,
      [&](const RendezvousRequest& req,std::span<const RendezvousBuffers> b,TcpDeadline end){
        return execute_communicator(*group,req,b,end);
      }));
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCommEnqueueGroupV1(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    const RinFabricCommStreamBuffersV1* buffers,std::size_t count,std::uint64_t bytes,std::size_t root,std::uint32_t timeout_ms,std::uint64_t* job){
  if(!job)return CUDA_ERROR_INVALID_VALUE;
  *job=0;
  try{
    if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
    if(!buffers||!count||count>collective_rank_limit||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
    auto group=find_communicator(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    if(count!=group->ranks)return CUDA_ERROR_INVALID_VALUE;
    const auto d=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    std::array<RendezvousBuffers,collective_rank_limit> args{};
    std::array<CUstream,collective_rank_limit> streams{};
    for(std::size_t i=0;i<count;++i){args[i]={buffers[i].send,buffers[i].recv};streams[i]=buffers[i].stream;}
    const RendezvousRequest req{static_cast<std::uint32_t>(op),bytes,root};
    auto admission=std::make_shared<std::promise<CUresult>>();
    auto ready=admission->get_future();
    auto& registry=collective_jobs();
    std::uint64_t id=0;
    {
      std::lock_guard lock(registry.mutex);
      if(registry.jobs.size()>=async_collective_limit||registry.next==std::numeric_limits<std::uint64_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
      id=registry.next++;
      // Reserve registry storage before launching: no untracked job on
      // allocation failure. Worker never accesses the registry.
      auto slot=registry.jobs.try_emplace(id).first;
      try{
        slot->second=std::async(std::launch::async,[group,args,streams,count,req,d,admission]{
          bool accepted=false;CUresult rc=CUDA_ERROR_UNKNOWN;
          try{
            rc=communicator_status(group->rendezvous.submit_group(req,std::span(args).first(count),d,
              [&](const RendezvousRequest& request,std::span<const RendezvousBuffers> b,TcpDeadline end){
                return execute_communicator(*group,request,b,end,std::span(streams).first(count),[&]{
                  admission->set_value(CUDA_SUCCESS);accepted=true;
                });
              }));
          }catch(...){}
          if(!accepted)admission->set_value(rc);
          return CollectiveJobResult{rc,rc==CUDA_SUCCESS?std::size_t{1}:std::size_t{0}};
        }).share();
      }catch(...){registry.jobs.erase(slot);throw;}
    }
    // No context or registry lock held here. Admission only returns
    // after the worker has validated pointers and acquired ownership.
    const auto rc=ready.get();
    if(rc!=CUDA_SUCCESS){
      auto f=find_collective_job(id);if(f.valid())f.wait();
      std::lock_guard lock(registry.mutex);registry.jobs.erase(id);return rc;
    }
    *job=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCollectiveJobQueryV1(std::uint64_t job,CUresult* completion){
  if(!completion)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto f=find_collective_job(job);if(!f.valid())return CUDA_ERROR_INVALID_HANDLE;
    if(f.wait_for(0ms)!=std::future_status::ready)return CUDA_ERROR_NOT_READY;
    *completion=f.get().status;return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCollectiveJobWaitV1(std::uint64_t job,std::uint32_t timeout_ms,CUresult* completion){
  if(!completion||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto f=find_collective_job(job);if(!f.valid())return CUDA_ERROR_INVALID_HANDLE;
    if(f.wait_for(std::chrono::milliseconds(timeout_ms))!=std::future_status::ready)return CUDA_ERROR_NOT_READY;
    *completion=f.get().status;return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCollectiveJobResultV1(std::uint64_t job,CUresult* completion,std::size_t* completed){
  if(!completion||!completed)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto f=find_collective_job(job);if(!f.valid())return CUDA_ERROR_INVALID_HANDLE;
    if(f.wait_for(0ms)!=std::future_status::ready)return CUDA_ERROR_NOT_READY;
    const auto r=f.get();*completion=r.status;*completed=r.completed;return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCollectiveJobReleaseV1(std::uint64_t job){
  try{
    auto& registry=collective_jobs();std::lock_guard lock(registry.mutex);
    auto i=registry.jobs.find(job);if(i==registry.jobs.end())return CUDA_ERROR_INVALID_HANDLE;
    if(i->second.wait_for(0ms)!=std::future_status::ready)return CUDA_ERROR_NOT_READY;
    registry.jobs.erase(i);return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricCommDestroyV1(std::uint64_t comm){
  try{
    auto& registry=communicators();std::lock_guard lock(registry.mutex);
    auto i=registry.groups.find(comm);if(i==registry.groups.end())return CUDA_ERROR_INVALID_HANDLE;
    if(!i->second->rendezvous.close())return CUDA_ERROR_NOT_READY;
    registry.groups.erase(i);return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
namespace {
CUresult connect_distributed(CUcontext context,std::size_t rank,std::size_t ranks,
    const RinFabricDistributedConfigV1* cfg,std::uint32_t timeout_ms,std::uint64_t* comm,
    std::shared_ptr<IoCancellation> cancel){
  if(!comm)return CUDA_ERROR_INVALID_VALUE;
  *comm=0;
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!cfg||!cfg->address||!cfg->port||!cfg->ca_file||!cfg->certificate_file||!cfg->key_file||
     !cfg->server_dns_name||!cfg->ticket||!ranks||ranks>collective_rank_limit||rank>=ranks||
     !timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    // Validate before network admission, but never hold a context or
    // lifecycle lock while other ranks may need to initialize.
    auto& s=state();
    {
      auto gate=s.gate.shared();if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
      auto* c=find_context(s,context);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
      std::lock_guard lock(c->operation_mutex);
      finish_queued_copy(s,*c,true);
      if(auto rc=take_copy_error(*c);rc!=CUDA_SUCCESS)return rc;
      if(!live(c))return CUDA_ERROR_INVALID_CONTEXT;
      if(c->native)return CUDA_ERROR_NOT_SUPPORTED;
    }
    TlsConfig tls{TlsRole::client,cfg->ca_file,cfg->certificate_file,cfg->key_file,cfg->server_dns_name};
    DistributedTicket ticket{};std::copy_n(cfg->ticket,ticket.size(),ticket.begin());
    if(cancel->requested())return CUDA_ERROR_UNKNOWN;
    auto group=std::make_shared<DistributedCommunicator>(context,rank,ranks,std::move(cancel));
    std::unique_lock operation(group->mutex);
    auto& registry=distributed_communicators();
    std::uint64_t id=0;
    {
      std::lock_guard lock(registry.mutex);
      if(registry.groups.size()>=64||registry.next==std::numeric_limits<std::uint64_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
      id=registry.next++;
      group->id=id;registry.groups.emplace(id,group);
    }
    struct Reservation {
      std::uint64_t id;bool committed=false;
      ~Reservation(){if(!committed)erase_distributed(id);}
    } reservation{id};
    IoStatus io;
    const auto end=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    group->connection=DistributedRank::connect(cfg->address,cfg->port,tls,rank,ranks,ticket,end,io,group->cancel);
    if(!group->connection)return distributed_status(io);
    if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
    reservation.committed=true;*comm=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedConnectV1(CUcontext context,std::size_t rank,std::size_t ranks,
    const RinFabricDistributedConfigV1* cfg,std::uint32_t timeout_ms,std::uint64_t* comm){
  if(comm)*comm=0;
  try{return connect_distributed(context,rank,ranks,cfg,timeout_ms,comm,std::make_shared<IoCancellation>());}
  catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
namespace {
struct ConnectResult {CUresult status=CUDA_ERROR_UNKNOWN;std::uint64_t comm=0;};
using DistributedConnectJobs=ConnectJobs<ConnectResult,64>;
DistributedConnectJobs& connect_jobs(){
  (void)state();
  (void)OPENSSL_init_ssl(0,nullptr);
  (void)distributed_communicators();
  static DistributedConnectJobs jobs;return jobs;
}
struct OwnedConnectConfig {
  std::string address,ca,cert,key,dns;
  std::uint16_t port=0;
  DistributedTicket ticket{};
  ~OwnedConnectConfig(){OPENSSL_cleanse(ticket.data(),ticket.size());}
  RinFabricDistributedConfigV1 view()const{
    return {address.c_str(),port,ca.c_str(),cert.c_str(),key.c_str(),dns.c_str(),ticket.data()};
  }
};
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedConnectEnqueueV1(CUcontext context,std::size_t rank,std::size_t ranks,
    const RinFabricDistributedConfigV1* cfg,std::uint32_t timeout_ms,std::uint64_t* job){
  if(!job)return CUDA_ERROR_INVALID_VALUE;
  *job=0;
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!cfg||!cfg->address||!cfg->port||!cfg->ca_file||!cfg->certificate_file||!cfg->key_file||
     !cfg->server_dns_name||!cfg->ticket||!ranks||ranks>collective_rank_limit||rank>=ranks||
     !timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto& s=state();
    {
      auto gate=s.gate.shared();
      if(!s.initialized)return CUDA_ERROR_NOT_INITIALIZED;
      if(!find_context(s,context))return CUDA_ERROR_INVALID_CONTEXT;
    }
    // Construct dependencies before the job registry so shutdown
    // joins workers before destroying driver/group/TLS state.
    if(OPENSSL_init_ssl(0,nullptr)!=1)return CUDA_ERROR_UNKNOWN;
    (void)distributed_communicators();
    auto config=std::make_shared<OwnedConnectConfig>();
    config->address=cfg->address;config->port=cfg->port;config->ca=cfg->ca_file;
    config->cert=cfg->certificate_file;config->key=cfg->key_file;config->dns=cfg->server_dns_name;
    std::copy_n(cfg->ticket,config->ticket.size(),config->ticket.begin());
    auto cancel=std::make_shared<IoCancellation>();
    auto id=connect_jobs().start([context,rank,ranks,config,timeout_ms,cancel]{
      ConnectResult result{};
      auto view=config->view();
      result.status=connect_distributed(context,rank,ranks,&view,timeout_ms,&result.comm,cancel);
      return result;
    },[cancel]{cancel->request();});
    if(!id)return CUDA_ERROR_OUT_OF_MEMORY;
    *job=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedConnectCancelV1(std::uint64_t job){
  try{return connect_jobs().cancel(job)?CUDA_SUCCESS:CUDA_ERROR_INVALID_HANDLE;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedConnectPollV1(std::uint64_t job,CUresult* completion,std::uint64_t* comm){
  if(!completion||!comm)return CUDA_ERROR_INVALID_VALUE;
  try{
    ConnectResult result{};
    switch(connect_jobs().poll(job,result)){
      case DistributedConnectJobs::Poll::missing:return CUDA_ERROR_INVALID_HANDLE;
      case DistributedConnectJobs::Poll::pending:return CUDA_ERROR_NOT_READY;
      case DistributedConnectJobs::Poll::ready:
        *completion=result.status;*comm=result.comm;return CUDA_SUCCESS;
    }
    return CUDA_ERROR_UNKNOWN;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
namespace {
// Scope the cancellation to GPU memory RPCs of this phase. The
// adapter remains alive under the context lock even if its session dies.
struct DistributedRpcCancellation {
  RemotePointers& pointers;
  DistributedRpcCancellation(RemotePointers& p,std::shared_ptr<const IoCancellation> token):pointers(p){
    pointers.set_cancellation(std::move(token));
  }
  ~DistributedRpcCancellation(){pointers.set_cancellation({});}
};
CUresult execute_distributed_rank(const std::shared_ptr<DistributedCommunicator>& group,RinFabricCollectiveOpV1 op,
    DistributedType type,DistributedReduction reduction,CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,std::size_t source,TcpDeadline end,
    RinFabricDistributedProgressV1* progress,CUstream stream={},const std::function<void()>& admitted={},
    Context* owned=nullptr,bool validate_only=false,bool allow_special=false){
  if(progress)*progress={};
  try{
    if(!owned){
      std::unique_lock operation(group->mutex,std::try_to_lock);
      if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
      auto& s=state();auto gate=s.gate.shared();
      auto* c=find_context(s,group->context);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
      std::lock_guard lock(c->operation_mutex);
      return execute_distributed_rank(group,op,type,reduction,send,recv,bytes,root,source,end,progress,stream,admitted,c,validate_only,allow_special);
    }
    if(!group->connection)return CUDA_ERROR_INVALID_HANDLE;
    if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
    // On every failure after exclusive admission, disconnect so the
    // other ranks cannot accidentally join a later mismatched round.
    struct RetireOnFailure {
      DistributedCommunicator& group;bool success=false;
      ~RetireOnFailure(){if(!success)group.connection.reset();}
    } retire{*group};
    const auto n=group->ranks,i=group->rank;
    const auto code=static_cast<std::uint32_t>(op);
    const auto element=distributed_width(type,code);
    const bool peer=distributed_peer_op(code);
    if(!progress||!bytes||root>=n||(peer?root==i:(code&&root))||
       (code==distributed_cycle_op?(source>=n||source==i||source==root):source!=0)||
       !distributed_request_supported(type,code,reduction)||
       bytes%element||((code==1||code==3)&&bytes>std::numeric_limits<std::uint64_t>::max()/n))
      return CUDA_ERROR_INVALID_VALUE;
    const auto in_bytes=code==distributed_recv_op?0:code==0?(i==root?bytes:0):code==3?bytes*n:bytes;
    const auto out_bytes=code==distributed_send_op?0:code==1?bytes*n:bytes;
    auto& s=state();auto* c=owned;
    finish_queued_copy(s,*c,true);
    if(auto rc=take_copy_error(*c);rc!=CUDA_SUCCESS)return rc;
    if(!live(c))return CUDA_ERROR_INVALID_CONTEXT;
    if(c->native)return CUDA_ERROR_NOT_SUPPORTED;
    auto resolve_phase=[&](CUdeviceptr ptr,std::uint64_t extent)->std::optional<RemoteRange>{
      if(!extent)return {};
      if(group->registered)if(auto cached=c->registrations.resolve(group->id,c->id,ptr,extent))return cached;
      return s.addresses.resolve(c->id,ptr,extent);
    };
    const auto input=resolve_phase(send,in_bytes),output=resolve_phase(recv,out_bytes);
    if((out_bytes&&(!output||recv%element))||(in_bytes&&(!input||send%element)))return CUDA_ERROR_INVALID_VALUE;
    const bool overlap=in_bytes&&out_bytes&&(send<=recv?recv-send<in_bytes:send-recv<out_bytes);
    if(overlap&&((code==0||code==2||code==distributed_exchange_op||code==distributed_cycle_op)?send!=recv:
       code==1?(send<recv||send-recv!=i*bytes):(recv<send||recv-send!=i*bytes)))
      return CUDA_ERROR_INVALID_VALUE;
    std::uint64_t remote_stream=0;
    CompletionStream identity=CompletionStream::object(0);
    bool scoped=false;
    if(admitted){
      const auto token=reinterpret_cast<std::uintptr_t>(stream);
      if(stream_token_kind(token)==StreamTokenKind::explicit_object){
        auto it=c->objects.find(token);
        if(it==c->objects.end()||it->second.kind!=SyncKind::stream||!it->second.remote)
          return CUDA_ERROR_INVALID_HANDLE;
        remote_stream=it->second.remote;identity=CompletionStream::object(token);
        scoped=(c->features&feature_dependency_retire)&&!c->writeback_order_uncertain&&
          !c->transfers.untracked_legacy_writeback(identity,c->transfers.snapshot_dependencies(identity));
      }else if(!allow_special)return CUDA_ERROR_INVALID_HANDLE;
      // Special streams use a full context fence, including every
      // pending per-thread stream. Never resolve PTDS against the
      // worker's thread identity or create a synthetic worker stream.
    }
    if(std::chrono::steady_clock::now()>=end)return CUDA_ERROR_NOT_READY;
    if(!c->distributed_quarantine.empty())return CUDA_ERROR_NOT_READY;
    if(validate_only){retire.success=true;return CUDA_SUCCESS;}
    DevicePhaseLeases<distributed_batch_limit> leases(c->distributed_quarantine);
    if((in_bytes&&!leases.add(c->device_leases.acquire(send,in_bytes,[&](auto,auto){return std::optional<std::uint64_t>(input->base);})))||
       (out_bytes&&!leases.add(c->device_leases.acquire(recv,out_bytes,[&](auto,auto){return std::optional<std::uint64_t>(output->base);}))))return CUDA_ERROR_OUT_OF_MEMORY;
    // Admission is signaled only under both exclusive owners. Publish
    // delayed failures before unlocking either context or communicator.
    CUresult terminal=CUDA_ERROR_UNKNOWN;
    struct PublishDistributedError {
      Context& context;CUresult& status;bool active=false;
      ~PublishDistributedError(){if(active&&status!=CUDA_SUCCESS){
        if(context.pending_copy_error==CUDA_SUCCESS)context.pending_copy_error=status;
        context.writeback_order_uncertain=true;
      }}
    } publish{*c,terminal};
    if(admitted){admitted();publish.active=true;}
    // Scoped retirement is safe only for known dependencies. The
    // synchronous memory RPCs can themselves fence other device work,
    // and every output tile still requires a positive full device fence.
    auto run=[&]() -> CUresult {
    if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
    DistributedRpcCancellation rpc_cancel(*c->pointers,group->cancel);
    if(auto rc=scoped?sync_stream_context(s,*c,remote_stream,identity,end):sync_context(*c,end);rc!=CUDA_SUCCESS)return rc;
    if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
    CUresult backend=CUDA_SUCCESS;
    auto check=[&](TransferResult r,std::size_t expected){
      backend=status(r.io,r.status);
      if(backend==CUDA_SUCCESS&&r.completed!=expected)backend=CUDA_ERROR_UNKNOWN;
      return backend==CUDA_SUCCESS;
    };
    DistributedDirectPeer direct;
    bool prepared=false,reuse=false,scratch=false;
    struct RetireScratch {
      RemotePointers& p;bool& reserved;TcpDeadline end;
      ~RetireScratch(){if(reserved)p.release_cycle_scratch(end,false);}
    } retire_scratch{*c->pointers,scratch,end};
    struct CancelPrepared {
      RemotePointers& p;bool& prepared;TcpDeadline end;
      ~CancelPrepared(){if(prepared){try{p.direct_cancel(end);}catch(...){}}}
    } cancel_prepared{*c->pointers,prepared,end};
    direct.cycle_disjoint=code==distributed_cycle_op&&!overlap&&group->connection->supports_direct_cycle();
    const bool stage_candidate=code==distributed_cycle_op&&overlap&&send==recv&&group->connection->supports_cycle_stage();
    if(group->connection->supports_direct_peer()&&(code==distributed_send_op||code==distributed_recv_op||direct.cycle_disjoint||stage_candidate)){
      auto reply=c->pointers->direct_directory(direct.directory,direct.routes,end);
      if(reply.io!=IoStatus::ok)return status(reply.io,reply.status);
      if(reply.status!=MemoryStatus::ok&&reply.status!=MemoryStatus::unavailable)return status(reply.io,reply.status);
      if(reply.status==MemoryStatus::ok&&direct.directory.id&&direct.directory.allowed){
        if(stage_candidate){
          auto r=c->pointers->reserve_cycle_scratch(static_cast<std::size_t>(std::min<std::uint64_t>(bytes,peer_transfer_limit)),end);
          if(r.io!=IoStatus::ok)return status(r.io,r.status);
          if(r.status==MemoryStatus::ok){
            scratch=true;
            direct.cycle_stage=[&](auto off,auto len){
              if(group->cancel->requested())return false;
              const bool prior=leases.begin_io();
              auto r=c->pointers->stage_cycle_scratch(*input,in_bytes,off,len,end);
              backend=status(r.io,r.status);
              if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
              return backend==CUDA_SUCCESS;
            };
          }else if(r.status!=MemoryStatus::limit&&r.status!=MemoryStatus::unavailable)return status(r.io,r.status);
        }
        direct.probe=[&](auto peer,bool outgoing){
          if(group->cancel->requested())return -1;
          auto r=c->pointers->direct_channel(peer,outgoing,false,end);
          if(r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable)return 0;
          backend=status(r.io,r.status);return backend==CUDA_SUCCESS?1:-1;
        };
        direct.reset=[&](auto peer,bool outgoing){
          if(group->cancel->requested())return false;
          auto r=c->pointers->direct_channel(peer,outgoing,true,end);
          backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
        };
        direct.enable_reuse=[&]{reuse=true;};
        direct.prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& ticket){
          if(!output||group->cancel->requested())return false;
          auto r=c->pointers->direct_prepare(*output,out_bytes,off,len,peer,routes,ticket,end,reuse);
          backend=status(r.io,r.status);prepared=backend==CUDA_SUCCESS;return prepared;
        };
        direct.send=[&](auto off,auto len,auto peer,const PeerTicket& ticket){
          if(!input||group->cancel->requested())return false;
          const bool prior=leases.begin_io();
          auto r=scratch?c->pointers->send_cycle_scratch(len,peer,ticket,end,reuse):
            c->pointers->direct_send(*input,in_bytes,off,len,peer,ticket,end,reuse);
          backend=status(r.io,r.status);if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
          return backend==CUDA_SUCCESS;
        };
        direct.receive=[&]{
          if(!prepared||group->cancel->requested())return false;
          leases.begin_io();
          auto r=c->pointers->direct_receive(end);prepared=false;
          backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
        };
      }
    }
    DistributedGpuReduce gpu_reduce;
    bool reduction_scratch=false;
    struct RetireReductionScratch {
      RemotePointers& p;bool& reserved;TcpDeadline end;
      ~RetireReductionScratch(){if(reserved)p.release_gpu_reduce(end,false);}
    } retire_reduction{*c->pointers,reduction_scratch,end};
    const unsigned narrow_format=type==DistributedType::f16?1:type==DistributedType::bf16?2:type==DistributedType::e4m3?3:type==DistributedType::e5m2?4:0;
    const bool fp8=narrow_format>=3;
    const bool fp64=type==DistributedType::f64;
    const auto type_id=static_cast<unsigned>(type);
    const bool integer_average=type_id>=1&&type_id<=6&&reduction==DistributedReduction::avg&&group->connection->supports_integer_average();
    const bool integer=integer_average||(type_id>=1&&type_id<=6&&static_cast<unsigned>(reduction)<=3&&group->connection->supports_integer_reduce());
    const unsigned reduce_format=integer?type_id+5:fp64?5:narrow_format;
    const auto integer_width=integer?distributed_width(type,code):1u;
    const bool fp64_group=fp64&&group->connection->supports_fp64_reduce();
    const bool extrema=(reduction==DistributedReduction::max||reduction==DistributedReduction::min)&&(narrow_format?group->connection->supports_narrow_extrema():((fp64||type==DistributedType::f32||type==DistributedType::legacy)&&group->connection->supports_extrema()));
    const bool arithmetic=(reduction==DistributedReduction::prod||reduction==DistributedReduction::avg)&&(narrow_format?group->connection->supports_narrow_arithmetic():((fp64||type==DistributedType::f32||type==DistributedType::legacy)&&group->connection->supports_arithmetic()));
    const bool gpu_reduction=reduction==DistributedReduction::sum||extrema||arithmetic||integer;
    const unsigned reduce_operation=extrema||arithmetic||integer?static_cast<unsigned>(reduction):0;
    const unsigned divisor=reduction==DistributedReduction::avg&&(arithmetic||integer_average)?static_cast<unsigned>(n):0;
    const auto* reduce_order=env("RINFABRIC_ALLREDUCE_ORDER");
    const bool float_topology=(extrema||arithmetic)&&group->connection->supports_float_topology();
    const bool narrow_partial=((narrow_format&&((!extrema&&!arithmetic&&(fp8?group->connection->supports_fp8_partial():group->connection->supports_narrow_partial()))||float_topology))||(integer_average&&group->connection->supports_integer_topology()))&&code==2&&(!reduce_order||std::string_view(reduce_order)!="rank");
    if(i==0&&n>1&&code==2&&gpu_reduction&&
       (type==DistributedType::f32||type==DistributedType::legacy||(integer&&input&&input->offset%integer_width==0)||(fp64_group&&input&&input->offset%8==0)||(narrow_format&&!fp8&&group->connection->supports_narrow_reduce()&&input->offset%2==0)||(fp8&&group->connection->supports_fp8_reduce()))&&group->connection->supports_gpu_reduce()){
      const auto cap=static_cast<std::size_t>(std::min<std::uint64_t>(bytes,integer_average?std::size_t(integer_average_max_elements)*integer_width:fp8?distributed_fp8_reduce_tile:distributed_gpu_reduce_tile));
      auto r=c->pointers->reserve_gpu_reduce(cap,end,reduce_format,narrow_partial,reduce_operation,divisor);
      if(r.io!=IoStatus::ok)return status(r.io,r.status);
      if(r.status==MemoryStatus::ok){
        reduction_scratch=true;
        gpu_reduce.begin=[&](auto off,auto len){
          if(group->cancel->requested())return false;
          const bool prior=leases.begin_io();
          auto reply=c->pointers->begin_gpu_reduce(*input,in_bytes,off,len,end);
          backend=status(reply.io,reply.status);
          if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
          return backend==CUDA_SUCCESS;
        };
        gpu_reduce.add=[&](std::span<const std::uint8_t> data){
          if(group->cancel->requested())return false;
          auto reply=c->pointers->add_gpu_reduce(data,end);
          backend=status(reply.io,reply.status);return backend==CUDA_SUCCESS;
        };
        gpu_reduce.read=[&](std::span<std::uint8_t> data){
          if(group->cancel->requested())return false;
          auto reply=c->pointers->read_gpu_reduce(data,end);
          backend=status(reply.io,reply.status);return backend==CUDA_SUCCESS;
        };
      }else if(r.status!=MemoryStatus::limit&&r.status!=MemoryStatus::unavailable)return status(r.io,r.status);
    }
    DistributedDirectScatter scatter;
    bool scatter_reuse=false;
    const bool direct_allreduce=code==2&&group->connection->supports_direct_allreduce();
    const bool narrow_direct=narrow_format&&input&&output&&(fp8?group->connection->supports_fp8_direct():(group->connection->supports_narrow_direct()&&input->offset%2==0&&output->offset%2==0));
    if(n>1&&(code==3||direct_allreduce)&&gpu_reduction&&
       (type==DistributedType::f32||type==DistributedType::legacy||(integer&&input&&output&&input->offset%integer_width==0&&output->offset%integer_width==0)||narrow_direct||(fp64_group&&input&&output&&input->offset%8==0&&output->offset%8==0))&&group->connection->supports_direct_scatter()){
      auto dir=c->pointers->direct_directory(scatter.directory,scatter.routes,end);
      if(dir.io!=IoStatus::ok)return status(dir.io,dir.status);
      if(dir.status!=MemoryStatus::ok&&dir.status!=MemoryStatus::unavailable)return status(dir.io,dir.status);
      if(dir.status==MemoryStatus::ok&&scatter.directory.id&&scatter.directory.allowed){
        auto r=reduction_scratch?MemoryReply{IoStatus::ok,MemoryStatus::ok}:
          c->pointers->reserve_gpu_reduce(static_cast<std::size_t>(std::min<std::uint64_t>(bytes,integer_average?std::size_t(integer_average_max_elements)*integer_width:fp8?distributed_fp8_reduce_tile:distributed_gpu_reduce_tile)),end,reduce_format,narrow_partial,reduce_operation,divisor);
        if(r.io!=IoStatus::ok)return status(r.io,r.status);
        if(r.status==MemoryStatus::ok){
          reduction_scratch=true;
          scatter.probe=[&](auto peer,bool outgoing){
            if(group->cancel->requested())return -1;
            auto r=c->pointers->direct_channel(peer,outgoing,false,end);
            if(r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable)return 0;
            backend=status(r.io,r.status);return backend==CUDA_SUCCESS?1:-1;
          };
          scatter.reset=[&](auto peer,bool outgoing){
            if(group->cancel->requested())return false;
            auto r=c->pointers->direct_channel(peer,outgoing,true,end);
            backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
          };
          scatter.select_reuse=[&](bool enabled){scatter_reuse=enabled;};
          scatter.local=[&](auto off,auto len,bool first){
            if(group->cancel->requested())return false;
            const bool prior=leases.begin_io();
            auto r=c->pointers->local_gpu_scatter(*input,in_bytes,off,len,first,end);
            backend=status(r.io,r.status);if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
            return backend==CUDA_SUCCESS;
          };
          scatter.send=[&](auto off,auto len,auto peer,const PeerTicket& ticket){
            if(group->cancel->requested())return false;
            const bool prior=leases.begin_io();
            auto r=c->pointers->direct_send(*input,in_bytes,off,len,peer,ticket,end,scatter_reuse);
            backend=status(r.io,r.status);if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
            return backend==CUDA_SUCCESS;
          };
          scatter.prepare=[&](auto len,auto peer,auto routes,PeerTicket& ticket){
            if(group->cancel->requested())return false;
            auto r=c->pointers->prepare_gpu_scatter(len,peer,routes,ticket,end,scatter_reuse);
            backend=status(r.io,r.status);prepared=backend==CUDA_SUCCESS;return prepared;
          };
          scatter.receive=[&](auto len,bool first){
            if(!prepared||group->cancel->requested())return false;
            auto r=c->pointers->receive_gpu_scatter(len,first,end);prepared=false;
            backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
          };
          if(direct_allreduce){
            // Rank-order mode retains V28/V24 semantics. Otherwise the
            // negotiated ring is enabled by default for FP32 SUM.
            const auto* order=env("RINFABRIC_ALLREDUCE_ORDER");
            if((integer?(group->connection->supports_integer_topology()&&(!integer_average||c->pointers->supports_narrow_partial())):((!extrema&&!arithmetic)||float_topology)&&(!narrow_format||(narrow_partial&&c->pointers->supports_narrow_partial())))&&group->connection->supports_ring_allreduce()&&(!order||std::string_view(order)!="rank")){
              if(narrow_format||integer_average){
                scatter.partial_prepare=[&](auto len,auto peer,auto routes,PeerTicket& ticket){
                  if(group->cancel->requested())return false;
                  auto r=c->pointers->prepare_gpu_partial(len,peer,routes,ticket,end,scatter_reuse);
                  backend=status(r.io,r.status);prepared=backend==CUDA_SUCCESS;return prepared;
                };
                scatter.partial_receive=[&](auto len){
                  if(!prepared||group->cancel->requested())return false;
                  auto r=c->pointers->receive_gpu_partial(len,end);prepared=false;
                  backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
                };
              }
              scatter.ring_send=[&](auto len,auto peer,const PeerTicket& ticket){
                if(group->cancel->requested())return false;
                auto r=c->pointers->send_gpu_ring(len,peer,ticket,end,scatter_reuse);
                backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
              };
              scatter.ring_receive=[&](auto off,auto len){
                if(!prepared||group->cancel->requested())return false;
                const bool prior=leases.begin_io();
                auto r=c->pointers->receive_gpu_ring(*input,in_bytes,off,len,end);prepared=false;
                backend=status(r.io,r.status);if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
                return backend==CUDA_SUCCESS;
              };
              scatter.ring_advance=[&](auto len){return c->pointers->advance_gpu_ring(len);};
              scatter.tree_enabled=group->connection->supports_tree_allreduce();
            }
            scatter.reduced_send=[&](auto off,auto len,auto peer,const PeerTicket& ticket){
              if(group->cancel->requested())return false;
              const bool prior=leases.begin_io();
              auto r=c->pointers->direct_send(*output,out_bytes,off,len,peer,ticket,end,scatter_reuse);
              backend=status(r.io,r.status);if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
              return backend==CUDA_SUCCESS;
            };
            scatter.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& ticket){
              if(group->cancel->requested())return false;
              auto r=c->pointers->direct_prepare(*output,out_bytes,off,len,peer,routes,ticket,end,scatter_reuse);
              backend=status(r.io,r.status);prepared=backend==CUDA_SUCCESS;return prepared;
            };
            scatter.gather_receive=[&]{
              if(!prepared||group->cancel->requested())return false;
              leases.begin_io();
              auto r=c->pointers->direct_receive(end);prepared=false;
              backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
            };
          }
          scatter.commit=[&](auto off,auto len){
            if(group->cancel->requested())return false;
            leases.begin_io();
            auto r=c->pointers->commit_gpu_scatter(*output,out_bytes,off,len,end);
            backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
          };
        }else if(r.status!=MemoryStatus::limit&&r.status!=MemoryStatus::unavailable)return status(r.io,r.status);
      }
    }
    if(n>1&&code==1&&group->connection->supports_direct_gather()){
      auto dir=c->pointers->direct_directory(scatter.directory,scatter.routes,end);
      if(dir.io!=IoStatus::ok)return status(dir.io,dir.status);
      if(dir.status!=MemoryStatus::ok&&dir.status!=MemoryStatus::unavailable)return status(dir.io,dir.status);
      if(dir.status==MemoryStatus::ok&&scatter.directory.id&&scatter.directory.allowed){
        scatter.probe=[&](auto peer,bool outgoing){
          if(group->cancel->requested())return -1;
          auto r=c->pointers->direct_channel(peer,outgoing,false,end);
          if(r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable)return 0;
          backend=status(r.io,r.status);return backend==CUDA_SUCCESS?1:-1;
        };
        scatter.reset=[&](auto peer,bool outgoing){
          if(group->cancel->requested())return false;
          auto r=c->pointers->direct_channel(peer,outgoing,true,end);
          backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
        };
        scatter.select_reuse=[&](bool enabled){scatter_reuse=enabled;};
        scatter.local=[&](auto off,auto len,bool){
          if(group->cancel->requested()||off<i*bytes||off-i*bytes>bytes||len>bytes-(off-i*bytes))return false;
          leases.begin_io();
          auto r=c->pointers->direct_local_copy(*output,out_bytes,off,*input,in_bytes,off-i*bytes,len,end);
          backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
        };
        scatter.send=[&](auto off,auto len,auto peer,const PeerTicket& ticket){
          if(group->cancel->requested())return false;
          const bool prior=leases.begin_io();
          auto r=c->pointers->direct_send(*input,in_bytes,off,len,peer,ticket,end,scatter_reuse);
          backend=status(r.io,r.status);if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
          return backend==CUDA_SUCCESS;
        };
        scatter.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& ticket){
          if(group->cancel->requested())return false;
          auto r=c->pointers->direct_prepare(*output,out_bytes,off,len,peer,routes,ticket,end,scatter_reuse);
          backend=status(r.io,r.status);prepared=backend==CUDA_SUCCESS;return prepared;
        };
        scatter.receive=[&](auto,bool){
          if(!prepared||group->cancel->requested())return false;
          leases.begin_io();
          auto r=c->pointers->direct_receive(end);prepared=false;
          backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
        };
      }
    }
    const auto result=group->connection->submit_tiles({code,bytes,root,type,reduction,source},
      [&](std::uint64_t off,std::span<std::uint8_t> data){
        if(!input||off>in_bytes||data.size()>in_bytes-off){backend=CUDA_ERROR_INVALID_VALUE;return false;}
        if(group->cancel->requested()){backend=CUDA_ERROR_UNKNOWN;return false;}
        const bool prior=leases.begin_io();
        const bool ok=check(c->pointers->download_resolved(*input,in_bytes,off,data,end),data.size());
        // A positive synchronous download completes its own device read.
        if(ok)leases.restore_prior(prior);
        return ok;
      },
      [&](std::uint64_t off,std::span<const std::uint8_t> data){
        if(!output||off>out_bytes||data.size()>out_bytes-off){backend=CUDA_ERROR_INVALID_VALUE;return false;}
        if(group->cancel->requested()){backend=CUDA_ERROR_UNKNOWN;return false;}
        leases.begin_io();
        return check(c->pointers->upload_resolved(*output,out_bytes,off,data,end),data.size());
      },end,[&]{
        // The final receipt certifies device completion, not merely
        // network upload acceptance. Fence once per complete tile.
        backend=sync_context(*c,end);
        if(backend==CUDA_SUCCESS)leases.confirm_context();
        return backend==CUDA_SUCCESS;
      },[&](std::uint64_t off,std::uint64_t stride,std::size_t shard,std::span<std::uint8_t> packed){
        if(!input||group->cancel->requested()){backend=CUDA_ERROR_UNKNOWN;return false;}
        const bool prior=leases.begin_io();
        const bool ok=check(c->pointers->transfer_strided_resolved(*input,in_bytes,off,stride,shard,{},packed,end),packed.size());
        if(ok)leases.restore_prior(prior);
        return ok;
      },[&](std::uint64_t off,std::uint64_t stride,std::size_t shard,std::span<const std::uint8_t> packed){
        if(!output||group->cancel->requested()){backend=CUDA_ERROR_UNKNOWN;return false;}
        leases.begin_io();
        return check(c->pointers->transfer_strided_resolved(*output,out_bytes,off,stride,shard,packed,{},end),packed.size());
      },[&]{group->cancel->request();},true,&direct,&gpu_reduce,&scatter);
    // submit_tiles joins every speculative read before returning.
    // The context lock covers both owners and their sequential use
    // of the memory adapter; no callback accesses the collective TLS.
    progress->completed_shard_bytes=result.completed;
    progress->write_uncertain=result.write_uncertain?1u:0u;
    if(result.io==IoStatus::ok&&reduction_scratch){
      auto released=c->pointers->release_gpu_reduce(end,true);reduction_scratch=false;
      if(auto rc=status(released.io,released.status);rc!=CUDA_SUCCESS)return rc;
    }
    if(result.io==IoStatus::ok&&scratch){
      auto released=c->pointers->release_cycle_scratch(end,true);scratch=false;
      if(auto rc=status(released.io,released.status);rc!=CUDA_SUCCESS)return rc;
    }
    if(result.io!=IoStatus::ok){
      if(result.write_uncertain||!c->pointers->active())c->writeback_order_uncertain=true;
      return backend==CUDA_SUCCESS?distributed_status(result.io):backend;
    }
    return CUDA_SUCCESS;
    };
    try{terminal=run();}
    catch(const std::bad_alloc&){terminal=CUDA_ERROR_OUT_OF_MEMORY;}
    catch(...){terminal=CUDA_ERROR_UNKNOWN;}
    if(terminal!=CUDA_SUCCESS)c->writeback_order_uncertain=true;
    retire.success=terminal==CUDA_SUCCESS;
    return terminal;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedSubmitV1(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,std::uint32_t timeout_ms,
    RinFabricDistributedProgressV1* progress){
  return rinfabricDistributedSubmitV2(comm,op,RINFABRIC_DIST_LEGACY_V2,send,recv,bytes,root,timeout_ms,progress);
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedSubmitV2(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    RinFabricDistributedTypeV2 type,CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,std::uint32_t timeout_ms,
    RinFabricDistributedProgressV1* progress){
  return rinfabricDistributedSubmitV3(comm,op,type,RINFABRIC_DIST_SUM_V3,send,recv,bytes,root,timeout_ms,progress);
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedSubmitV3(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,std::uint32_t timeout_ms,
    RinFabricDistributedProgressV1* progress){
  return rinfabricDistributedSubmitV4(comm,op,type,reduction,send,recv,bytes,root,0,timeout_ms,progress);
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedSubmitV4(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,std::size_t source,std::uint32_t timeout_ms,
    RinFabricDistributedProgressV1* progress){
  if(progress)*progress={};
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    // Preserve fail-stop behavior for invalid timeout on a live rank.
    if(!timeout_ms||timeout_ms>600000)
      return execute_distributed_rank(group,op,static_cast<DistributedType>(type),static_cast<DistributedReduction>(reduction),send,recv,bytes,root,source,std::chrono::steady_clock::now(),nullptr);
    return execute_distributed_rank(group,op,static_cast<DistributedType>(type),static_cast<DistributedReduction>(reduction),send,recv,bytes,root,source,
      std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms),progress);
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedEnqueueV1(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,CUstream stream,
    std::uint32_t timeout_ms,std::uint64_t* job){
  return rinfabricDistributedEnqueueV2(comm,op,RINFABRIC_DIST_LEGACY_V2,send,recv,bytes,root,stream,timeout_ms,job);
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedEnqueueV2(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    RinFabricDistributedTypeV2 type,CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,CUstream stream,
    std::uint32_t timeout_ms,std::uint64_t* job){
  return rinfabricDistributedEnqueueV3(comm,op,type,RINFABRIC_DIST_SUM_V3,send,recv,bytes,root,stream,timeout_ms,job);
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedEnqueueV3(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,CUstream stream,
    std::uint32_t timeout_ms,std::uint64_t* job){
  return rinfabricDistributedEnqueueV4(comm,op,type,reduction,send,recv,bytes,root,0,stream,timeout_ms,job);
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedEnqueueV4(std::uint64_t comm,RinFabricCollectiveOpV1 op,
    RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
    CUdeviceptr send,CUdeviceptr recv,std::uint64_t bytes,std::size_t root,std::size_t source,CUstream stream,
    std::uint32_t timeout_ms,std::uint64_t* job){
  if(job)*job=0;
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!job||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    // Ensure lifecycle state and communicator registry precede the job
    // registry in static construction/destruction order.
    (void)state();
    const auto end=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    auto admission=std::make_shared<std::promise<CUresult>>();
    auto ready=admission->get_future();
    auto& registry=collective_jobs();
    std::uint64_t id=0;
    {
      std::lock_guard lock(registry.mutex);
      if(registry.jobs.size()>=async_collective_limit||registry.next==std::numeric_limits<std::uint64_t>::max())
        return CUDA_ERROR_OUT_OF_MEMORY;
      id=registry.next++;
      auto slot=registry.jobs.try_emplace(id).first;
      try{
        slot->second=std::async(std::launch::async,[group,op,type,reduction,send,recv,bytes,root,source,stream,end,admission]{
          CollectiveJobResult result{};result.distributed=true;
          bool accepted=false;
          result.status=execute_distributed_rank(group,op,static_cast<DistributedType>(type),static_cast<DistributedReduction>(reduction),send,recv,bytes,root,source,end,&result.distributed_progress,
            stream,[&]{admission->set_value(CUDA_SUCCESS);accepted=true;});
          result.completed=result.status==CUDA_SUCCESS?1:0;
          if(!accepted)admission->set_value(result.status);
          return result;
        }).share();
      }catch(...){registry.jobs.erase(slot);throw;}
    }
    const auto rc=ready.get();
    if(rc!=CUDA_SUCCESS){
      auto f=find_collective_job(id);if(f.valid())f.wait();
      std::lock_guard lock(registry.mutex);registry.jobs.erase(id);return rc;
    }
    *job=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
namespace {
CUresult execute_peer_batch(const std::shared_ptr<DistributedCommunicator>& group,
    std::span<const RinFabricDistributedPeerMessageV1> ops,TcpDeadline end,
    RinFabricDistributedProgressV1& progress,std::span<const CUstream> streams={},
    bool explicit_only=false,const std::function<void()>& admitted={},
    Context* owned=nullptr,bool validate_only=false){
  progress={};
  try{
    if(!owned){
      std::unique_lock operation(group->mutex,std::try_to_lock);
      if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
      auto& s=state();auto gate=s.gate.shared();
      auto* c=find_context(s,group->context);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
      std::lock_guard lock(c->operation_mutex);
      return execute_peer_batch(group,ops,end,progress,streams,explicit_only,admitted,c,validate_only);
    }
    if(!group->connection)return CUDA_ERROR_INVALID_HANDLE;
    if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
    struct Retire {DistributedCommunicator& group;bool success=false;
      ~Retire(){if(!success)group.connection.reset();}} retire{*group};
    if(ops.empty()||ops.size()>distributed_batch_limit||
       (!streams.empty()&&streams.size()!=ops.size())||(explicit_only&&streams.empty()))return CUDA_ERROR_INVALID_VALUE;
    auto& s=state();auto* c=owned;
    finish_queued_copy(s,*c,true);
    if(auto rc=take_copy_error(*c);rc!=CUDA_SUCCESS)return rc;
    if(!live(c))return CUDA_ERROR_INVALID_CONTEXT;
    if(c->native)return CUDA_ERROR_NOT_SUPPORTED;
    std::array<DistributedPeerMessage,distributed_batch_limit> messages{};
    std::array<RemoteRange,distributed_batch_limit> ranges{};
    std::uint64_t total=0;
    for(std::size_t j=0;j<ops.size();++j){
      const auto& op=ops[j];
      const auto type=static_cast<DistributedType>(op.type);
      const auto width=distributed_width(type,distributed_send_op);
      const bool send=op.op==RINFABRIC_SEND_V3;
      if((!send&&op.op!=RINFABRIC_RECV_V3)||type==DistributedType::legacy||!width||
         !op.bytes||op.bytes%width||op.buffer%width||op.peer>=group->ranks||op.peer==group->rank||
         op.bytes>std::numeric_limits<std::uint64_t>::max()-total)return CUDA_ERROR_INVALID_VALUE;
      auto range=group->registered?c->registrations.resolve(group->id,c->id,op.buffer,op.bytes):std::optional<RemoteRange>{};
      if(!range)range=s.addresses.resolve(c->id,op.buffer,op.bytes);
      if(!range)return CUDA_ERROR_INVALID_VALUE;
      ranges[j]=*range;
      total+=op.bytes;
      for(std::size_t k=0;k<j;++k){
        const auto& prior=ops[k];
        if(send&&prior.op==RINFABRIC_SEND_V3)continue;
        if(op.buffer<=prior.buffer?prior.buffer-op.buffer<op.bytes:op.buffer-prior.buffer<prior.bytes)
          return CUDA_ERROR_INVALID_VALUE;
      }
      messages[j]={send,op.peer,type,op.bytes};
    }
    std::array<std::uintptr_t,distributed_batch_limit> tokens{};
    for(std::size_t j=0;j<streams.size();++j)tokens[j]=reinterpret_cast<std::uintptr_t>(streams[j]);
    auto can_scope=[&](std::uintptr_t token){
      auto identity=CompletionStream::object(token);
      return (c->features&feature_dependency_retire)&&!c->writeback_order_uncertain&&
        !c->transfers.untracked_legacy_writeback(identity,c->transfers.snapshot_dependencies(identity));
    };
    auto plan=plan_group_streams<distributed_batch_limit>(std::span(tokens).first(streams.size()),
      [&](std::uintptr_t token)->std::optional<std::uint64_t>{
        auto it=c->objects.find(token);
        if(it==c->objects.end()||it->second.kind!=SyncKind::stream||!it->second.remote)return {};
        return it->second.remote;
      },can_scope,explicit_only);
    if(!plan)return CUDA_ERROR_INVALID_HANDLE;
    if(std::chrono::steady_clock::now()>=end)return CUDA_ERROR_NOT_READY;
    if(!c->distributed_quarantine.empty())return CUDA_ERROR_NOT_READY;
    if(validate_only){retire.success=true;return CUDA_SUCCESS;}
    DevicePhaseLeases<distributed_batch_limit> leases(c->distributed_quarantine);
    for(std::size_t j=0;j<ops.size();++j)
      if(!leases.add(c->device_leases.acquire(ops[j].buffer,ops[j].bytes,
        [&](auto,auto){return std::optional<std::uint64_t>(ranges[j].base);})))return CUDA_ERROR_OUT_OF_MEMORY;
    CUresult terminal=CUDA_ERROR_UNKNOWN;
    struct Publish {Context& c;CUresult& rc;bool active=false;
      ~Publish(){if(active&&rc!=CUDA_SUCCESS){if(c.pending_copy_error==CUDA_SUCCESS)c.pending_copy_error=rc;c.writeback_order_uncertain=true;}}} publish{*c,terminal};
    if(admitted){admitted();publish.active=true;}
    auto run=[&]()->CUresult{
      if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
      DistributedRpcCancellation rpc_cancel(*c->pointers,group->cancel);
      // All participating streams become one conservative admission
      // boundary. The context mutex remains held until the whole batch
      // finishes, including positive fences for every receive tile.
      if(plan->full_context){
        if(auto rc=sync_context(*c,end);rc!=CUDA_SUCCESS)return rc;
      }else{
        for(std::size_t j=0;j<plan->count;++j){
          const auto entry=plan->entries[j];
          // Recheck after earlier retirements have updated dependencies.
          if(!can_scope(entry.token)){
            if(auto rc=sync_context(*c,end);rc!=CUDA_SUCCESS)return rc;
            break;
          }
          if(auto rc=sync_stream_context(s,*c,entry.remote,CompletionStream::object(entry.token),end);rc!=CUDA_SUCCESS)return rc;
        }
      }
      if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
    CUresult backend=CUDA_SUCCESS;
      auto check=[&](TransferResult r,std::size_t size){
        backend=status(r.io,r.status);
        if(backend==CUDA_SUCCESS&&r.completed!=size)backend=CUDA_ERROR_UNKNOWN;
        return backend==CUDA_SUCCESS;
      };
    std::array<DistributedDirectPeer,distributed_batch_limit> directs{};
    bool prepared=false;
    std::array<bool,distributed_batch_limit> reuse{};
    struct CancelPrepared {
      RemotePointers& p;bool& prepared;TcpDeadline end;
      ~CancelPrepared(){if(prepared){try{p.direct_cancel(end);}catch(...){}}}
    } cancel_prepared{*c->pointers,prepared,end};
    if(group->connection->supports_direct_batch()){
      auto& first=directs[0];
      auto reply=c->pointers->direct_directory(first.directory,first.routes,end);
      if(reply.io!=IoStatus::ok)return status(reply.io,reply.status);
      if(reply.status!=MemoryStatus::ok&&reply.status!=MemoryStatus::unavailable)return status(reply.io,reply.status);
      if(reply.status==MemoryStatus::ok&&first.directory.id&&first.directory.allowed){
        for(std::size_t j=0;j<ops.size();++j){
          auto& direct=directs[j];direct.directory=first.directory;direct.routes=first.routes;
            direct.probe=[&](auto peer,bool outgoing){
              if(group->cancel->requested())return -1;
              auto r=c->pointers->direct_channel(peer,outgoing,false,end);
              if(r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable)return 0;
              backend=status(r.io,r.status);return backend==CUDA_SUCCESS?1:-1;
            };
            direct.reset=[&](auto peer,bool outgoing){
              if(group->cancel->requested())return false;
              auto r=c->pointers->direct_channel(peer,outgoing,true,end);
              backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
            };
            direct.enable_reuse=[&,j]{reuse[j]=true;};
            direct.prepare=[&,j](auto off,auto len,auto peer,auto routes,PeerTicket& ticket){
              if(messages[j].send||group->cancel->requested())return false;
              auto r=c->pointers->direct_prepare(ranges[j],ops[j].bytes,off,len,peer,routes,ticket,end,reuse[j]);
              backend=status(r.io,r.status);prepared=backend==CUDA_SUCCESS;return prepared;
            };
            direct.send=[&,j](auto off,auto len,auto peer,const PeerTicket& ticket){
              if(!messages[j].send||group->cancel->requested())return false;
              const bool prior=leases.begin_io();
              auto r=c->pointers->direct_send(ranges[j],ops[j].bytes,off,len,peer,ticket,end,reuse[j]);
              backend=status(r.io,r.status);if(backend==CUDA_SUCCESS)leases.restore_prior(prior);
              return backend==CUDA_SUCCESS;
            };
            direct.receive=[&,j]{
              if(messages[j].send||!prepared||group->cancel->requested())return false;
              leases.begin_io();
              auto r=c->pointers->direct_receive(end);prepared=false;
              backend=status(r.io,r.status);return backend==CUDA_SUCCESS;
            };
        }
      }
    }
      auto result=group->connection->submit_peer_batch(std::span(messages).first(ops.size()),
        [&](std::size_t i,std::uint64_t off,std::span<std::uint8_t> data){
          if(i>=ops.size()){backend=CUDA_ERROR_INVALID_VALUE;return false;}
          if(group->cancel->requested()){backend=CUDA_ERROR_UNKNOWN;return false;}
        const bool prior=leases.begin_io();
        const bool ok=check(c->pointers->download_resolved(ranges[i],ops[i].bytes,off,data,end),data.size());
        if(ok)leases.restore_prior(prior);
        return ok;
        },[&](std::size_t i,std::uint64_t off,std::span<const std::uint8_t> data){
          if(i>=ops.size()){backend=CUDA_ERROR_INVALID_VALUE;return false;}
          if(group->cancel->requested()){backend=CUDA_ERROR_UNKNOWN;return false;}
          leases.begin_io();
          return check(c->pointers->upload_resolved(ranges[i],ops[i].bytes,off,data,end),data.size());
        },end,[&]{backend=sync_context(*c,end);if(backend==CUDA_SUCCESS)leases.confirm_context();return backend==CUDA_SUCCESS;},
        [&]{group->cancel->request();},std::span(directs).first(ops.size()));
      progress.completed_shard_bytes=result.completed;
      progress.write_uncertain=result.write_uncertain?1u:0u;
      if(result.io!=IoStatus::ok){
        if(result.write_uncertain||!c->pointers->active())c->writeback_order_uncertain=true;
        return backend==CUDA_SUCCESS?distributed_status(result.io):backend;
      }
      return CUDA_SUCCESS;
    };
    try{terminal=run();}catch(const std::bad_alloc&){terminal=CUDA_ERROR_OUT_OF_MEMORY;}catch(...){terminal=CUDA_ERROR_UNKNOWN;}
    if(terminal!=CUDA_SUCCESS)c->writeback_order_uncertain=true;
    retire.success=terminal==CUDA_SUCCESS;return terminal;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedPeerBatchV1(std::uint64_t comm,
    const RinFabricDistributedPeerMessageV1* messages,std::size_t count,std::uint32_t timeout_ms,
    RinFabricDistributedProgressV1* progress){
  if(progress)*progress={};
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!messages||!count||count>distributed_batch_limit||!progress||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    return execute_peer_batch(group,{messages,count},std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms),*progress);
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedPeerBatchV2(std::uint64_t comm,
    const RinFabricDistributedPeerMessageV1* messages,std::size_t count,const CUstream* streams,
    std::uint32_t timeout_ms,RinFabricDistributedProgressV1* progress){
  if(progress)*progress={};
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!messages||!streams||!count||count>distributed_batch_limit||!progress||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    return execute_peer_batch(group,{messages,count},std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms),
      *progress,{streams,count});
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
namespace {
CUresult enqueue_peer_batch(std::uint64_t comm,const RinFabricDistributedPeerMessageV1* messages,
    std::size_t count,const CUstream* streams,bool explicit_only,std::uint32_t timeout_ms,std::uint64_t* job){
  if(job)*job=0;
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!messages||!streams||!count||count>distributed_batch_limit||!job||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    (void)state();
    std::array<RinFabricDistributedPeerMessageV1,distributed_batch_limit> copy{};
    std::copy_n(messages,count,copy.begin());
    std::array<CUstream,distributed_batch_limit> stream_copy{};
    std::copy_n(streams,count,stream_copy.begin());
    const auto end=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    auto admission=std::make_shared<std::promise<CUresult>>();
    auto ready=admission->get_future();
    auto& registry=collective_jobs();std::uint64_t id=0;
    {
      std::lock_guard lock(registry.mutex);
      if(registry.jobs.size()>=async_collective_limit||registry.next==std::numeric_limits<std::uint64_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
      id=registry.next++;auto slot=registry.jobs.try_emplace(id).first;
      try{
        slot->second=std::async(std::launch::async,[group,copy,count,stream_copy,explicit_only,end,admission]{
          CollectiveJobResult result{};result.distributed=true;bool accepted=false;
          result.status=execute_peer_batch(group,std::span(copy).first(count),end,result.distributed_progress,std::span(stream_copy).first(count),explicit_only,
            [&]{admission->set_value(CUDA_SUCCESS);accepted=true;});
          result.completed=result.status==CUDA_SUCCESS?1:0;
          if(!accepted)admission->set_value(result.status);
          return result;
        }).share();
      }catch(...){registry.jobs.erase(slot);throw;}
    }
    auto rc=ready.get();
    if(rc!=CUDA_SUCCESS){
      auto f=find_collective_job(id);if(f.valid())f.wait();
      std::lock_guard lock(registry.mutex);registry.jobs.erase(id);return rc;
    }
    *job=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedPeerBatchEnqueueV1(std::uint64_t comm,
    const RinFabricDistributedPeerMessageV1* messages,std::size_t count,CUstream stream,
    std::uint32_t timeout_ms,std::uint64_t* job){
  // Preserve V1's single explicit-stream contract.
  std::array<CUstream,distributed_batch_limit> streams{};
  streams.fill(stream);
  return enqueue_peer_batch(comm,messages,count,streams.data(),true,timeout_ms,job);
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedPeerBatchEnqueueV2(std::uint64_t comm,
    const RinFabricDistributedPeerMessageV1* messages,std::size_t count,const CUstream* streams,
    std::uint32_t timeout_ms,std::uint64_t* job){
  return enqueue_peer_batch(comm,messages,count,streams,false,timeout_ms,job);
}
namespace {
// Hold the same context and communicator owners across validation,
// admission and every ordered phase. No later CUDA call can overtake
// a phase that has not yet reached the network.
CUresult execute_distributed_group(const std::shared_ptr<DistributedCommunicator>& group,
    std::span<const RinFabricDistributedGroupOpV1> ops,TcpDeadline end,
    const std::function<void()>& admitted,CollectiveJobResult& result){
  try{
    std::unique_lock operation(group->mutex,std::try_to_lock);
    if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
    if(!group->connection)return CUDA_ERROR_INVALID_HANDLE;
    if(group->cancel->requested())return CUDA_ERROR_UNKNOWN;
    auto& s=state();auto gate=s.gate.shared();
    auto* c=find_context(s,group->context);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
    std::lock_guard lock(c->operation_mutex);
    struct Retire {
      DistributedCommunicator& group;Context& c;bool admitted=false;CUresult status=CUDA_ERROR_UNKNOWN;
      ~Retire(){if(status!=CUDA_SUCCESS){group.connection.reset();if(admitted){
        if(c.pending_copy_error==CUDA_SUCCESS)c.pending_copy_error=status;
        c.writeback_order_uncertain=true;
      }}}
    } retire{*group,*c};
    auto is_peer=[&](std::size_t i){return ops[i].op==RINFABRIC_SEND_V3||ops[i].op==RINFABRIC_RECV_V3;};
    auto plan=plan_group_phases<distributed_batch_limit>(ops.size(),is_peer);
    if(!plan.valid){retire.status=CUDA_ERROR_INVALID_VALUE;return retire.status;}
    std::array<RinFabricDistributedPeerMessageV1,distributed_batch_limit> messages{};
    std::array<CUstream,distributed_batch_limit> streams{};
    for(std::size_t i=0;i<ops.size();++i){
      const auto& op=ops[i];streams[i]=op.stream;
      if(is_peer(i))messages[i]={op.op,op.type,op.op==RINFABRIC_SEND_V3?op.send:op.recv,op.bytes,op.root};
    }
    const std::function<void()> phase_admission=[]{};
    auto phase_call=[&](const auto& phase,bool validate){
      RinFabricDistributedProgressV1 progress{};
      CUresult rc;
      if(phase.peer)
        rc=execute_peer_batch(group,std::span(messages).subspan(phase.begin,phase.count),end,progress,
          std::span(streams).subspan(phase.begin,phase.count),false,phase_admission,c,validate);
      else{
        const auto& op=ops[phase.begin];
        rc=execute_distributed_rank(group,op.op,static_cast<DistributedType>(op.type),
          static_cast<DistributedReduction>(op.reduction),op.send,op.recv,op.bytes,op.root,op.source,
          end,&progress,op.stream,phase_admission,c,validate,true);
      }
      if(!validate){
        result.distributed_progress=progress;
        if(rc==CUDA_SUCCESS)++result.completed;
      }
      return rc;
    };
    retire.status=run_group_phases(plan,CUDA_SUCCESS,[&](const auto& phase){return phase_call(phase,true);});
    if(retire.status!=CUDA_SUCCESS)return retire.status;
    // Validate the complete local descriptor list before first payload.
    // One absolute deadline covers admission and all phase execution.
    retire.status=CUDA_ERROR_UNKNOWN;
    admitted();retire.admitted=true;
    retire.status=run_group_phases(plan,CUDA_SUCCESS,[&](const auto& phase){return phase_call(phase,false);});
    return retire.status;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}
  catch(...){return CUDA_ERROR_UNKNOWN;}
}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedGroupEnqueueV1(std::uint64_t comm,
    const RinFabricDistributedGroupOpV1* ops,std::size_t count,std::uint32_t timeout_ms,std::uint64_t* job){
  if(job)*job=0;
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!ops||!count||count>distributed_batch_limit||!job||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    (void)state();
    std::array<RinFabricDistributedGroupOpV1,distributed_batch_limit> copy{};
    std::copy_n(ops,count,copy.begin());
    auto end=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    auto admission=std::make_shared<std::promise<CUresult>>();auto ready=admission->get_future();
    auto& registry=collective_jobs();std::uint64_t id=0;
    {
      std::lock_guard lock(registry.mutex);
      if(registry.jobs.size()>=async_collective_limit||registry.next==std::numeric_limits<std::uint64_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
      id=registry.next++;auto slot=registry.jobs.try_emplace(id).first;
      try{
        slot->second=std::async(std::launch::async,[group,copy,count,end,admission]{
          CollectiveJobResult result{};result.distributed=true;bool accepted=false;
          result.status=execute_distributed_group(group,std::span(copy).first(count),end,
            [&]{admission->set_value(CUDA_SUCCESS);accepted=true;},result);
          if(!accepted)admission->set_value(result.status);
          return result;
        }).share();
      }catch(...){registry.jobs.erase(slot);throw;}
    }
    auto rc=ready.get();
    if(rc!=CUDA_SUCCESS){
      auto f=find_collective_job(id);if(f.valid())f.wait();
      std::lock_guard lock(registry.mutex);registry.jobs.erase(id);return rc;
    }
    *job=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedJobResultV1(std::uint64_t job,CUresult* completion,
    RinFabricDistributedProgressV1* progress){
  if(!completion||!progress)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto f=find_collective_job(job);if(!f.valid())return CUDA_ERROR_INVALID_HANDLE;
    if(f.wait_for(0ms)!=std::future_status::ready)return CUDA_ERROR_NOT_READY;
    const auto result=f.get();if(!result.distributed)return CUDA_ERROR_INVALID_VALUE;
    *completion=result.status;*progress=result.distributed_progress;return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
namespace {
// Monotonic process-wide opaque handles, including across contexts.
std::optional<std::uintptr_t> registration_token()noexcept{
  static std::atomic<std::uintptr_t> next{1};
  auto id=next.load();
  while(id!=(std::numeric_limits<std::uintptr_t>::max)()){
    if(next.compare_exchange_weak(id,id+1))return id;
  }
  return {};
}
// Caller owns group mutex. Never wait for an unrelated context's
// execution lock during communicator retirement.
CUresult retire_registrations(DistributedCommunicator& group,std::uint64_t comm){
  if(!group.registered)return CUDA_SUCCESS;
  auto& s=state();auto gate=s.gate.try_shared();
  if(!gate.owns_lock())return CUDA_ERROR_NOT_READY;
  if(auto* c=find_context(s,group.context)){
    std::unique_lock lock(c->operation_mutex,std::try_to_lock);
    if(!lock.owns_lock())return CUDA_ERROR_NOT_READY;
    finish_queued_copy(s,*c,false);
    if(c->pending_copy())return CUDA_ERROR_NOT_READY;
    c->registrations.retire(comm);
  }
  group.registered=false;return CUDA_SUCCESS;
}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedRegisterV1(std::uint64_t comm,CUdeviceptr ptr,
    std::uint64_t bytes,std::uintptr_t* handle){
  if(handle)*handle=0;
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!handle||!ptr||!bytes||bytes>(std::numeric_limits<std::uint64_t>::max)()-ptr)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    std::unique_lock operation(group->mutex,std::try_to_lock);
    if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
    if(!group->connection||group->cancel->requested())return CUDA_ERROR_INVALID_HANDLE;
    auto& s=state();auto gate=s.gate.try_shared();
    if(!gate.owns_lock())return CUDA_ERROR_NOT_READY;
    auto* c=find_context(s,group->context);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
    std::unique_lock lock(c->operation_mutex,std::try_to_lock);
    if(!lock.owns_lock())return CUDA_ERROR_NOT_READY;
    finish_queued_copy(s,*c,false);
    if(c->pending_copy())return CUDA_ERROR_NOT_READY;
    if(!live(c)||c->native)return CUDA_ERROR_INVALID_CONTEXT;
    auto range=s.addresses.resolve(c->id,ptr,bytes);if(!range)return CUDA_ERROR_INVALID_VALUE;
    auto lease=c->device_leases.acquire(ptr,bytes,[&](auto,auto){return std::optional<std::uint64_t>(range->base);});
    if(!lease)return CUDA_ERROR_OUT_OF_MEMORY;
    auto id=registration_token();if(!id||!c->registrations.insert(comm,*id,std::move(lease),*range,bytes))return CUDA_ERROR_OUT_OF_MEMORY;
    group->registered=true;*handle=*id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedDeregisterV1(std::uint64_t comm,std::uintptr_t handle){
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!handle)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    std::unique_lock operation(group->mutex,std::try_to_lock);
    if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
    auto& s=state();auto gate=s.gate.try_shared();
    if(!gate.owns_lock())return CUDA_ERROR_NOT_READY;
    auto* c=find_context(s,group->context);if(!c)return CUDA_ERROR_INVALID_CONTEXT;
    std::unique_lock lock(c->operation_mutex,std::try_to_lock);
    if(!lock.owns_lock())return CUDA_ERROR_NOT_READY;
    finish_queued_copy(s,*c,false);
    if(c->pending_copy())return CUDA_ERROR_NOT_READY;
    return c->registrations.erase(comm,handle)?CUDA_SUCCESS:CUDA_ERROR_INVALID_HANDLE;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
// InitAll releases registrations before releasing its primary retain,
// but leaves the bridge live for collective Close.
RF_EXPORT CUresult CUDAAPI rinfabricDistributedDeregisterAllV1(std::uint64_t comm){
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    std::unique_lock operation(group->mutex,std::try_to_lock);
    if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
    return retire_registrations(*group,comm);
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedSplitControlV1(std::uint64_t comm,const void* input,std::size_t bytes,
    void* output,std::size_t output_bytes,std::uint32_t timeout_ms){
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!input||!output||!valid_split_control(bytes)||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    std::unique_lock operation(group->mutex,std::try_to_lock);
    if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
    if(!group->connection)return CUDA_ERROR_INVALID_HANDLE;
    if(output_bytes!=bytes*group->ranks)return CUDA_ERROR_INVALID_VALUE;
    auto rc=group->connection->split_control({static_cast<const std::uint8_t*>(input),bytes},
      {static_cast<std::uint8_t*>(output),output_bytes},std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms));
    if(rc!=IoStatus::ok)group->connection.reset();
    return distributed_status(rc);
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedCloseV1(std::uint64_t comm,std::uint32_t timeout_ms){
  if(!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    std::unique_lock operation(group->mutex,std::try_to_lock);
    if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
    if(auto rc=retire_registrations(*group,comm);rc!=CUDA_SUCCESS)return rc;
    if(!group->connection){erase_distributed(comm);return CUDA_ERROR_INVALID_HANDLE;}
    const auto io=group->connection->close(std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms));
    group->connection.reset();erase_distributed(comm);return distributed_status(io);
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
// Consume the live bridge after positive close admission, including
// terminal TLS failure. A busy bridge is never consumed on rejection.
RF_EXPORT CUresult CUDAAPI rinfabricDistributedCloseEnqueueV1(std::uint64_t comm,
    std::uint32_t timeout_ms,std::uint64_t* job){
  if(job)*job=0;
  if(staged_comm){staged_comm->batch.reject();return CUDA_ERROR_INVALID_VALUE;}
  if(!job||!timeout_ms||timeout_ms>600000)return CUDA_ERROR_INVALID_VALUE;
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    (void)state();
    const auto end=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    auto admission=std::make_shared<std::promise<CUresult>>();auto ready=admission->get_future();
    auto& registry=collective_jobs();std::uint64_t id=0;
    {
      std::lock_guard lock(registry.mutex);
      if(registry.jobs.size()>=async_collective_limit||registry.next==std::numeric_limits<std::uint64_t>::max())
        return CUDA_ERROR_OUT_OF_MEMORY;
      id=registry.next++;auto slot=registry.jobs.try_emplace(id).first;
      try{
        slot->second=std::async(std::launch::async,[group,comm,end,admission]{
          CollectiveJobResult result{};result.distributed=true;
          std::unique_lock operation(group->mutex,std::try_to_lock);
          if(!operation.owns_lock()){result.status=CUDA_ERROR_NOT_READY;admission->set_value(result.status);return result;}
          if(std::chrono::steady_clock::now()>=end){result.status=CUDA_ERROR_NOT_READY;admission->set_value(result.status);return result;}
          if(auto rc=retire_registrations(*group,comm);rc!=CUDA_SUCCESS){result.status=rc;admission->set_value(rc);return result;}
          if(!group->connection){erase_distributed(comm);result.status=CUDA_ERROR_INVALID_HANDLE;admission->set_value(result.status);return result;}
          // Retain lookup for cancellation until terminal close.
          struct Retire {DistributedCommunicator& group;std::uint64_t id;
            ~Retire(){group.connection.reset();erase_distributed(id);}} retire{*group,comm};
          admission->set_value(CUDA_SUCCESS);
          try{result.status=distributed_status(group->connection->close(end));}
          catch(const std::bad_alloc&){result.status=CUDA_ERROR_OUT_OF_MEMORY;}
          catch(...){result.status=CUDA_ERROR_UNKNOWN;}
          result.completed=result.status==CUDA_SUCCESS?1:0;
          return result;
        }).share();
      }catch(...){registry.jobs.erase(slot);throw;}
    }
    auto rc=ready.get();
    if(rc!=CUDA_SUCCESS){
      auto f=find_collective_job(id);if(f.valid())f.wait();
      std::lock_guard lock(registry.mutex);registry.jobs.erase(id);return rc;
    }
    *job=id;return CUDA_SUCCESS;
  }catch(const std::bad_alloc&){return CUDA_ERROR_OUT_OF_MEMORY;}catch(...){return CUDA_ERROR_UNKNOWN;}
}
// Request only: no SSL access or resource destruction on this thread.
RF_EXPORT CUresult CUDAAPI rinfabricDistributedCancelV1(std::uint64_t comm){
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    group->cancel->request();return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI rinfabricDistributedAbortV1(std::uint64_t comm){
  try{
    auto group=find_distributed(comm);if(!group)return CUDA_ERROR_INVALID_HANDLE;
    std::unique_lock operation(group->mutex,std::try_to_lock);
    if(!operation.owns_lock())return CUDA_ERROR_NOT_READY;
    if(auto rc=retire_registrations(*group,comm);rc!=CUDA_SUCCESS)return rc;
    group->connection.reset();erase_distributed(comm);return CUDA_SUCCESS;
  }catch(...){return CUDA_ERROR_UNKNOWN;}
}
RF_EXPORT CUresult CUDAAPI cuMemcpyDtoD_v2(CUdeviceptr dst,CUdeviceptr src,std::size_t bytes){
  return guarded_context([&](State& s){if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    if(auto c=bound(s);c->native){if(!s.native_ranges.contains(c->id,dst,bytes)||!s.native_ranges.contains(c->id,src,bytes))return CUDA_ERROR_INVALID_VALUE;return c->native->invoke([&](NativeDriver& d){return d.copy(dst,src,bytes);});}
    auto c=bound(s);if(!s.addresses.resolve(c->id,dst,bytes)||!s.addresses.resolve(c->id,src,bytes))return CUDA_ERROR_INVALID_VALUE;
    if(!bytes)return CUDA_SUCCESS;
    if(dst!=src&&(dst>src?dst-src:src-dst)<bytes)return CUDA_ERROR_INVALID_VALUE;
    auto d=deadline();
    // Resolve all deferred host writes before reading or overwriting host data.
    if(!c->transfers.empty()||c->writeback_order_uncertain){
      auto rc=sync_context(*c,d);if(rc!=CUDA_SUCCESS)return rc;
    }
    auto r=c->pointers->copy(dst,src,bytes,d);auto rc=status(r.io,r.status);
    if(rc!=CUDA_SUCCESS){c->writeback_order_uncertain=true;return rc;}
    return (c->features&feature_dependency_retire)?CUDA_SUCCESS:sync_context(*c,d);});
}

namespace {
template<class T> std::optional<std::uint64_t> lookup(State& s,T token,SyncKind kind){
  auto i=bound(s)->objects.find(reinterpret_cast<std::uintptr_t>(token));
  if(i==bound(s)->objects.end()||i->second.kind!=kind)return {};
  return i->second.remote;
}
// Special stream handles are never entered into the resource registry.
// Resolve special streams separately from explicit object tokens.
CUresult ensure_client_thread(State& s){
  if(!client_thread){
    std::lock_guard lock(s.token_mutex);
    if(!s.next_thread)return CUDA_ERROR_OUT_OF_MEMORY;
    client_thread=s.next_thread++;
  }
  return CUDA_SUCCESS;
}
CUresult resolve_stream(State& s,CUstream stream,std::uint64_t& handle,CompletionStream* identity=nullptr){
  auto c=bound(s);const auto value=reinterpret_cast<std::uintptr_t>(stream);
  auto kind=stream_token_kind(value);
  if(identity){
    if(kind==StreamTokenKind::explicit_object)*identity=CompletionStream::object(value);
    else if(kind==StreamTokenKind::per_thread){
      auto rc=ensure_client_thread(s);if(rc!=CUDA_SUCCESS)return rc;
      *identity=CompletionStream::thread(client_thread);
    }else *identity=CompletionStream::legacy();
  }
  if(kind==StreamTokenKind::explicit_object){
    auto h=lookup(s,stream,SyncKind::stream);if(!h)return CUDA_ERROR_INVALID_HANDLE;
    handle=*h;return CUDA_SUCCESS;
  }
  if(c->native){handle=value;return CUDA_SUCCESS;}
  if(kind!=StreamTokenKind::per_thread){
    if(!(c->features&feature_legacy_stream))return CUDA_ERROR_NOT_SUPPORTED;
    handle=0;return CUDA_SUCCESS;
  }
  if((c->features&(feature_thread_streams|feature_legacy_stream))!=(feature_thread_streams|feature_legacy_stream))return CUDA_ERROR_NOT_SUPPORTED;
  auto thread_status=ensure_client_thread(s);if(thread_status!=CUDA_SUCCESS)return thread_status;
  if(auto h=c->thread_streams.find(client_thread)){handle=*h;return CUDA_SUCCESS;}
  if(!c->thread_streams.reserve(client_thread))return CUDA_ERROR_OUT_OF_MEMORY;
  auto r=c->pointers->stream_create(deadline());auto rc=status(r.io,r.status);
  if(rc!=CUDA_SUCCESS){c->thread_streams.cancel(client_thread);return rc;}
  if(!c->thread_streams.publish(client_thread,r.handle))return CUDA_ERROR_UNKNOWN;
  handle=r.handle;return CUDA_SUCCESS;
}
// Cooperative or idle progress; public fences alone publish DtoH host writes.
// Idle calls must never use stream fallback or wait for capacity.
CUresult reap_remote_client_transfers(State& s,Context& c,TcpDeadline d,bool pressure_fallback=true){
  if(c.native||!(c.features&feature_sync_query)||c.writeback_order_uncertain)return CUDA_SUCCESS;
  if(c.features&feature_transfer_receipts){
    constexpr auto max_batch=MemorySession::transfer_query_batch_limit;
    const bool batch=(c.features&feature_transfer_query_batch)!=0;
    const auto budget=batch?std::min<std::size_t>(max_batch,c.frame_limit/8):max_batch;
    auto polls=c.transfers.pollable_receipts(budget);
    std::array<std::uint64_t,max_batch> ids{};
    std::array<MemoryStatus,max_batch> results{};
    std::size_t count=0;
    while(count<budget&&polls[count].local.value){ids[count]=polls[count].remote;++count;}
    auto fail=[&](IoStatus io,MemoryStatus st){
      c.writeback_order_uncertain=true;
      std::lock_guard lock(s.host_lease_mutex);c.transfers.mark_uncertain();
      auto rc=status(io,st);return rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;
    };
    auto apply=[&](std::size_t i,MemoryStatus st){
      if(st==MemoryStatus::not_ready)return true;
      std::lock_guard lock(s.host_lease_mutex);
      if(st==MemoryStatus::invalid)return c.transfers.forget_receipts(polls[i].local);
      return st==MemoryStatus::ok&&c.transfers.confirm_receipt(polls[i].local,polls[i].remote);
    };
    if(count&&batch){
      if(std::chrono::steady_clock::now()>=d)return CUDA_ERROR_NOT_READY;
      auto r=c.pointers->query_transfers(std::span(ids).first(count),std::span(results).first(count),d);
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return fail(r.io,r.status);
      for(std::size_t i=0;i<count;++i)
        if(!apply(i,results[i]))return fail(IoStatus::ok,MemoryStatus::driver_error);
    }else for(std::size_t i=0;i<count;++i){
      if(std::chrono::steady_clock::now()>=d)return CUDA_ERROR_NOT_READY;
      auto r=c.pointers->query_transfer(ids[i],d);
      if(r.io!=IoStatus::ok||!apply(i,r.status))return fail(r.io,r.status);
      if(c.transfers.available())break;
    }
  }
  // Proactive passes never query entire streams while capacity is available.
  if(!pressure_fallback||c.transfers.available())return CUDA_SUCCESS;
  for(auto stream:c.transfers.pollable_streams()){
    if(!stream.valid())break;
    std::optional<std::uint64_t> handle;
    switch(stream.kind){
      case CompletionStream::Kind::legacy:if(c.features&feature_legacy_stream)handle=0;break;
      case CompletionStream::Kind::explicit_object:{
        auto i=c.objects.find(static_cast<std::uintptr_t>(stream.id));
        if(i!=c.objects.end()&&i->second.kind==SyncKind::stream)handle=i->second.remote;
        break;
      }
      case CompletionStream::Kind::per_thread:handle=c.thread_streams.find(stream.id);break;
      default:break;
    }
    if(!handle)continue;
    if(std::chrono::steady_clock::now()>=d)return CUDA_ERROR_NOT_READY;
    auto r=c.pointers->stream_query(*handle,d);
    auto rc=status(r.io,r.status);
    if(rc==CUDA_ERROR_NOT_READY)continue;
    if(rc!=CUDA_SUCCESS){
      c.writeback_order_uncertain=true;
      std::lock_guard lock(s.host_lease_mutex);c.transfers.mark_uncertain();return rc;
    }
    {
      std::lock_guard lock(s.host_lease_mutex);
      c.transfers.confirm_polled_stream(stream);
    }
    // One free slot suffices for the caller. Keep network work bounded.
    if(c.transfers.available())break;
  }
  return CUDA_SUCCESS;
}
// The context operation lock serializes queries with submissions and object
// lifetime. NativeContext::invoke verifies restoration of the caller's stack
// before any successful result is accepted. Never query another thread's PTDS.
CUresult reap_native_client_transfers(State& s,Context& c,std::size_t budget,std::uint64_t owner_thread=0){
  if(!c.native||!c.native->active()||!s.native_driver)return CUDA_SUCCESS;
  if(c.native_private_events){
    auto rc=reclaim_native_events(c,budget);if(rc!=CUDA_SUCCESS)return rc;
    // A recorded private event is independent of the polling thread's PTDS.
    // Retire only this ticket, and only after context restoration succeeds.
    for(std::size_t i=0;i<budget;++i){
      auto* entry=c.native_events.next_poll(c.transfers);if(!entry)break;
      auto event=reinterpret_cast<CUevent>(entry->handle);
      rc=c.native->invoke([&](NativeDriver& d){return d.event_query(event);});
      if(rc==CUDA_ERROR_NOT_READY)continue;
      {
        std::lock_guard lock(s.host_lease_mutex);
        if(rc!=CUDA_SUCCESS){c.transfers.mark_uncertain();return rc;}
        if(!c.transfers.confirm(entry->ticket)){c.transfers.mark_uncertain();return CUDA_ERROR_UNKNOWN;}
      }
      // Cleanup is deliberately separate from completion evidence.
      rc=reclaim_native_events(c,1);if(rc!=CUDA_SUCCESS)return rc;
    }
    // Every private-mode submission has its own event. Uncertain tickets
    // require an explicit positive public fence, never a speculative query.
    return CUDA_SUCCESS;
  }
  if(!s.native_driver->stream_query)return CUDA_SUCCESS;
  for(auto stream:c.transfers.pollable_native_streams(budget,owner_thread)){
    if(!stream.valid())break;
    CUstream native=nullptr;
    switch(stream.kind){
      case CompletionStream::Kind::legacy:native=CU_STREAM_LEGACY;break;
      case CompletionStream::Kind::explicit_object:{
        auto i=c.objects.find(static_cast<std::uintptr_t>(stream.id));
        if(i==c.objects.end()||i->second.kind!=SyncKind::stream||!i->second.remote)continue;
        native=reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(i->second.remote));
        break;
      }
      case CompletionStream::Kind::per_thread:
        if(!owner_thread||stream.id!=owner_thread||owner_thread!=client_thread)continue;
        native=CU_STREAM_PER_THREAD;break;
      default:continue;
    }
    auto rc=c.native->invoke([&](NativeDriver& d){return d.stream_query(native);});
    if(rc==CUDA_ERROR_NOT_READY)continue;
    std::lock_guard lock(s.host_lease_mutex);
    if(rc!=CUDA_SUCCESS){c.transfers.mark_uncertain();return rc;}
    c.transfers.confirm_polled_stream(stream);
  }
  return CUDA_SUCCESS;
}
// Shared process gate and try-acquired context lock; no public context stack
// mutation, foreign PTDS query, remote stream fallback or deferred writeback.
void poll_idle_contexts(State& s,std::uintptr_t& cursor){
  try_idle_context(s.gate,s.contexts,cursor,[&](Context& c){
    finish_queued_copy(s,c,false);
    if(c.pending_copy()||c.pending_copy_error!=CUDA_SUCCESS)return;
    constexpr auto batch=feature_transfer_receipts|feature_transfer_query_batch;
    if(!live(&c)||(c.transfers.empty()&&(!c.native_private_events||c.native_events.empty())))return;
    if(!c.native&&(c.writeback_order_uncertain||(c.features&batch)!=batch))return;
    try{
      if(c.native){
        // One native query per tick; owner_thread=0 excludes all PTDS.
        (void)reap_native_client_transfers(s,c,1);
      }else{
        (void)reap_remote_client_transfers(s,c,std::chrono::steady_clock::now()+1s,false);
      }
    }catch(...){
      if(!c.native)c.writeback_order_uncertain=true;
      std::lock_guard lock(s.host_lease_mutex);c.transfers.mark_uncertain();
    }
  });
}
// Native submission is serialized with the owning context. Reserve all leases
// before invoking the driver. Any error after entering the driver callback is
// conservatively uncertain (CUDA may return a previous asynchronous error).
enum class AsyncCopyKind {upload,download,device};
CUresult submit_native_copy(State& s,AsyncCopyKind kind,CUdeviceptr dst,CUdeviceptr src,void* host_dst,const void* host_src,std::size_t bytes,CUstream stream){
  auto c=bound(s);
  constexpr auto reservation_features=feature_transfer_credits|feature_staging_reserve;
  const bool stream_env=optimization_enabled("RINFABRIC_HOST_ASYNC_STREAM_DOWNLOAD");
  const bool streamed_download=!c->native&&kind==AsyncCopyKind::download&&
    (c->features&reservation_features)==reservation_features&&
    async_chunk_count(bytes,async_download_chunk_limit(c->frame_limit))>async_upload_max_chunks;
  const bool queue_streamed=streamed_download&&stream_env;
  auto can_queue=[&]{
    return !c->native&&c->submission_lane&&
      (kind==AsyncCopyKind::device||
       (kind==AsyncCopyKind::upload&&c->queued_upload_enabled&&bytes<=Context::upload_snapshot_limit)||
       (kind==AsyncCopyKind::download&&c->queued_download_enabled&&(queue_streamed||async_upload_fits(bytes,async_download_chunk_limit(c->frame_limit)))));
  };
  if(c->pending_copy()){
    // Explicit and legacy streams resolve locally. A new PTDS stream
    // needs a create RPC and must drain the lane before touching it.
    const auto stream_kind=stream_token_kind(reinterpret_cast<std::uintptr_t>(stream));
    const bool uncached_ptds=stream_kind==StreamTokenKind::per_thread&&
        (!client_thread||!c->thread_streams.find(client_thread));
    if(!can_queue()||uncached_ptds||
       (kind==AsyncCopyKind::upload&&bytes>Context::upload_snapshot_limit-c->pending_upload_bytes)||
       c->copy_count==Context::copy_pipeline_capacity||!c->transfers.available()){
      finish_queued_copy(s,*c,true);
      if(auto delayed=take_copy_error(*c);delayed!=CUDA_SUCCESS)return delayed;
      if(!live(c))return CUDA_ERROR_INVALID_CONTEXT;
    }
  }
  if(!c->native){
    if((c->features&(feature_async_d2d|feature_sync_query))!=(feature_async_d2d|feature_sync_query)||c->frame_limit<48)return CUDA_ERROR_NOT_SUPPORTED;
    constexpr auto flow=feature_transfer_credits|feature_staging_reserve;
    const bool streaming=(c->features&flow)==flow;
    if(kind==AsyncCopyKind::upload&&bytes>upload_byte_limit())return CUDA_ERROR_NOT_SUPPORTED;
    if(kind==AsyncCopyKind::upload&&(!(c->features&feature_async_h2d)||(bytes&&!(streaming?async_stream_upload_fits(bytes,async_upload_chunk_limit(c->frame_limit)):async_upload_fits(bytes,async_upload_chunk_limit(c->frame_limit))))))return CUDA_ERROR_NOT_SUPPORTED;
    if(kind==AsyncCopyKind::download&&bytes>download_byte_limit())return CUDA_ERROR_NOT_SUPPORTED;
    if(kind==AsyncCopyKind::download&&(!(c->features&feature_async_d2h)||(bytes&&!(streaming?async_stream_download_fits(bytes,async_download_chunk_limit(c->frame_limit)):async_upload_fits(bytes,async_download_chunk_limit(c->frame_limit))))))return CUDA_ERROR_NOT_SUPPORTED;
  }else{
    auto& d=*s.native_driver;
    if((kind==AsyncCopyKind::upload&&!d.upload_async)||(kind==AsyncCopyKind::download&&!d.download_async)||(kind==AsyncCopyKind::device&&!d.copy_async))return CUDA_ERROR_NOT_SUPPORTED;
  }
  if(kind!=AsyncCopyKind::download&&!valid_range(s,*c,dst,bytes))return CUDA_ERROR_INVALID_VALUE;
  if(kind!=AsyncCopyKind::upload&&!valid_range(s,*c,src,bytes))return CUDA_ERROR_INVALID_VALUE;
  if(kind==AsyncCopyKind::device&&bytes&&dst!=src&&(dst>src?dst-src:src-dst)<bytes)return CUDA_ERROR_INVALID_VALUE;
  std::uint64_t handle=0;CompletionStream identity;
  auto rc=resolve_stream(s,stream,handle,&identity);if(rc!=CUDA_SUCCESS)return rc;
  if(!bytes)return CUDA_SUCCESS;
  const auto timeout=c->native?std::size_t{60000}:async_timeout_ms();
  if(!timeout)return CUDA_ERROR_INVALID_VALUE;
  auto transfer_deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout);
  if(c->native_private_events){
    rc=reclaim_native_events(*c,8);if(rc!=CUDA_SUCCESS)return rc;
  }
  const auto free_tickets=c->transfers.available();
  constexpr auto proactive_threshold=32u;
  constexpr auto batch_features=feature_transfer_receipts|feature_transfer_query_batch;
  if(!c->native&&!c->pending_copy()&&(!free_tickets||((c->features&batch_features)==batch_features&&
      TransferCompletion::capacity-free_tickets>=proactive_threshold))){
    rc=reap_remote_client_transfers(s,*c,transfer_deadline);if(rc!=CUDA_SUCCESS)return rc;
  }
  if(c->native&&TransferCompletion::capacity-free_tickets>=proactive_threshold){
    // At most eight native queries at a submission boundary. The calling
    // thread's stable identity permits its own PTDS, never a foreign one.
    rc=reap_native_client_transfers(s,*c,8,client_thread);if(rc!=CUDA_SUCCESS)return rc;
  }
  std::optional<TransferCompletion::CommandPlan> command;
  const bool queued_copy=can_queue();
  if(!c->native&&!queued_copy){command=c->transfers.prepare_command(identity);if(!command)return CUDA_ERROR_OUT_OF_MEMORY;}
  std::optional<TransferCompletion::Ticket> ticket;
  std::span<std::uint64_t> receipts;
  {
    std::lock_guard lock(s.host_lease_mutex);
    TransferCompletion::Resources resources;
    if(kind!=AsyncCopyKind::device){
      const void* p=kind==AsyncCopyKind::upload?host_src:host_dst;
      if(!s.host_allocations.contains(c->id,p,bytes))return CUDA_ERROR_INVALID_VALUE;
      if(!c->native&&c->transfers.overlaps_writeback(p,bytes))return CUDA_ERROR_NOT_READY;
      resources.host=s.host_allocations.acquire(c->id,p,bytes);
      if(!resources.host)return CUDA_ERROR_OUT_OF_MEMORY;
    }
    if(kind!=AsyncCopyKind::upload){
      resources.source=acquire_device_lease(s,*c,src,bytes);
      if(!resources.source)return CUDA_ERROR_OUT_OF_MEMORY;
    }
    if(kind!=AsyncCopyKind::download){
      resources.destination=acquire_device_lease(s,*c,dst,bytes);
      if(!resources.destination)return CUDA_ERROR_OUT_OF_MEMORY;
    }
    ticket=c->transfers.reserve(identity,std::move(resources));
    if(!ticket)return CUDA_ERROR_OUT_OF_MEMORY;
    if(!c->native&&(c->features&feature_transfer_receipts)&&kind!=AsyncCopyKind::download){
      const auto count=kind==AsyncCopyKind::upload?async_chunk_count(bytes,async_upload_chunk_limit(c->frame_limit)):1;
      receipts=c->transfers.prepare_receipts(*ticket,count);
      if(receipts.empty()){c->transfers.cancel_unsubmitted(*ticket);return CUDA_ERROR_OUT_OF_MEMORY;}
    }
    if(!c->native&&kind==AsyncCopyKind::download&&!c->transfers.prepare_writeback(*ticket,host_dst,bytes)){c->transfers.cancel_unsubmitted(*ticket);return CUDA_ERROR_INVALID_VALUE;}
  }
  // Reserve after full range/lease validation and before sending any data.
  // Reservation never enqueues DMA, so even a lost reservation reply can
  // cancel this local ticket. Connection invalidation still happens in RPC.
  if(streamed_download&&!queued_copy&&!c->transfers.prepare_streaming_writeback(*ticket)){
    std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);return CUDA_ERROR_OUT_OF_MEMORY;
  }
  if(!queued_copy&&!streamed_download&&!c->native&&kind==AsyncCopyKind::download&&(c->features&reservation_features)==reservation_features){
    auto chunk=kind==AsyncCopyKind::download?async_download_chunk_limit(c->frame_limit):async_upload_chunk_limit(c->frame_limit);
    auto count=async_chunk_count(bytes,chunk);
    auto reservation=c->pointers->reserve_staging(kind==AsyncCopyKind::download,count,transfer_deadline);
    rc=status(reservation.io,reservation.status);
    if(rc!=CUDA_SUCCESS){
      std::lock_guard lock(s.host_lease_mutex);
      c->transfers.cancel_unsubmitted(*ticket);
      return rc;
    }
  }
  if(queued_copy){
      // All device/host leases are already reserved. HtoD owns a snapshot
      // before admission, and the worker never writes the logical ledger.
      // Cross-stream jobs may follow, but never reserve speculative edges.
      auto dependency=c->transfers.reserve_queued_command(identity);
      if(!dependency){
        std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);
        return CUDA_ERROR_OUT_OF_MEMORY;
      }
      try{
        auto reply=std::make_shared<MemoryReply>();
        std::shared_ptr<QueuedUpload> upload;
        std::shared_ptr<QueuedDownload> download;
        if(kind==AsyncCopyKind::download){
          download=std::make_shared<QueuedDownload>();
          if(streamed_download&&!download->prepare_streaming(bytes)){
            c->transfers.release_queued_command(*dependency,identity);
            std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);
            return CUDA_ERROR_OUT_OF_MEMORY;
          }
        }
        const auto charge=kind==AsyncCopyKind::upload?bytes:std::size_t{0};
        if(charge){
          // The conservative context budget includes ready-but-unfinalized
          // snapshots, so allocation itself cannot exceed the limit.
          if(charge>Context::upload_snapshot_limit-c->pending_upload_bytes){
            c->transfers.release_queued_command(*dependency,identity);
            std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);
            return CUDA_ERROR_OUT_OF_MEMORY;
          }
          upload=std::make_shared<QueuedUpload>(
            std::span<const std::uint8_t>(static_cast<const std::uint8_t*>(host_src),bytes),receipts.size());
        }
        auto* pointers=c->pointers.get();
        auto download_chunk=async_download_chunk_limit(c->frame_limit);
        const bool collect_env=optimization_enabled("RINFABRIC_HOST_ASYNC_BATCH_COLLECT");
        const bool batch_collect=streamed_download&&collect_env&&
          (c->features&download_collect_batch_features)==download_collect_batch_features;
        if(batch_collect&&c->frame_limit>20){
          // A full-sized chunk otherwise fills the response by itself.
          const auto smaller=std::min<std::size_t>(download_chunk,(c->frame_limit-4)/2-4);
          if(async_stream_download_fits(bytes,smaller))download_chunk=smaller;
        }
        const bool reserve_download=(c->features&reservation_features)==reservation_features;
        std::optional<HostSubmissionQueue::BatchItem> batch_item;
        if(kind==AsyncCopyKind::device&&c->submission_lane->batching()){
          // Resolve only through the mutex-protected VA registry, never
          // inspect the connection owned by a preceding worker job.
          auto a=s.addresses.resolve(c->id,dst,bytes),b=s.addresses.resolve(c->id,src,bytes);
          if(!a||!b){
            c->transfers.release_queued_command(*dependency,identity);
            std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);
            return CUDA_ERROR_INVALID_VALUE;
          }
          batch_item=HostSubmissionQueue::BatchItem{
            SubmissionCommand::copy(a->handle,a->offset,b->handle,b->offset,bytes,handle),reply};
        }
        // Only a single chunk maps one logical transfer to one batch result.
        // Alias the immutable upload snapshot, without a second byte allocation.
        const bool staged_batch=optimization_enabled("RINFABRIC_HOST_ASYNC_BATCH_STAGING",(c->features&feature_staging_wave)!=0);
        if(c->submission_lane->batching_kernels()&&staged_batch&&
           (c->features&submission_staging_features)==submission_staging_features){
          if(upload&&receipts.size()==1){
            auto a=s.addresses.resolve(c->id,dst,bytes);
            if(a){
              auto data=std::shared_ptr<const std::vector<std::uint8_t>>(upload,&upload->data);
              auto cmd=SubmissionCommand::upload(a->handle,a->offset,handle,std::move(data));
              if(cmd.valid(c->features)&&cmd.wire_bytes(true)<=c->frame_limit)
                batch_item=HostSubmissionQueue::BatchItem{std::move(cmd),reply};
            }
          }else if(download&&bytes<=download_chunk){
            auto a=s.addresses.resolve(c->id,src,bytes);
            if(a){
              auto cmd=SubmissionCommand::download(a->handle,a->offset,bytes,handle);
              if(cmd.valid(c->features)&&cmd.wire_bytes(true)<=c->frame_limit){
                download->batch_bytes=bytes;
                batch_item=HostSubmissionQueue::BatchItem{std::move(cmd),reply};
              }
            }
          }
        }
        // Multi-chunk jobs remain FIFO barriers: their internal waves
        // have separate results and must finish before the next logical job.
        std::optional<RemoteRange> wave_range;
        const bool wave_env=optimization_enabled("RINFABRIC_HOST_ASYNC_BATCH_WAVES");
        const auto frame=c->frame_limit;
        const auto upload_chunk=async_upload_chunk_limit(frame);
        if(c->submission_lane->batching_kernels()&&staged_batch&&
           wave_env&&
           (c->features&submission_staging_features)==submission_staging_features){
          if(upload&&staged_wave_fits(bytes,upload_chunk,frame,false))
            wave_range=s.addresses.resolve(c->id,dst,bytes);
          else if(download&&staged_wave_fits(bytes,download_chunk,frame,true))
            wave_range=s.addresses.resolve(c->id,src,bytes);
        }
        auto queued=c->submission_lane->enqueue(charge,transfer_deadline,[pointers,reply,upload,download,dst,src,bytes,handle,transfer_deadline,download_chunk,reserve_download,wave_range,frame,upload_chunk,batch_collect]{
          auto send=[&](auto commands,auto results,auto d){return pointers->submit_batch(commands,results,d);};
          if(download&&download->streaming){
            auto outcome=download->dispatch_streaming(bytes,download_chunk,transfer_deadline,
              [&](auto& credits){return pointers->transfer_credits(credits,transfer_deadline);},
              [&](auto count){return pointers->reserve_staging(true,count,transfer_deadline);},
              [&](auto offset,auto n){return pointers->download_async(src+offset,n,handle,transfer_deadline);},
              [&](auto id,auto n,auto deadline){
                const auto stop=std::min(deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(250));
                MemoryReply result{IoStatus::ok,MemoryStatus::not_ready};
                while(std::chrono::steady_clock::now()<stop){
                  result=pointers->collect_download(id,n,stop);
                  if(result.io!=IoStatus::ok||result.status!=MemoryStatus::not_ready)return result;
                  std::this_thread::sleep_until(std::min(stop,std::chrono::steady_clock::now()+std::chrono::milliseconds(1)));
                }
                return result;
              },[&](auto offset,auto wave_bytes,auto ids)->std::optional<TransferResult>{
                // Credit count bounds the wave. Batch v2 reserves each record
                // on the server; do not also reserve the wave separately.
                // Singletons and small frames retain the ordinary path.
                if(!wave_range||!staged_wave_fits(wave_bytes,download_chunk,frame,true))return {};
                return submit_staged_waves(wave_range->handle,wave_range->offset+offset,handle,
                  wave_bytes,download_chunk,frame,{},ids,transfer_deadline,send);
              },[&](auto segments,auto* scratch,auto deadline)->std::optional<TransferResult>{
                if(!batch_collect)return {};
                std::array<DownloadRequest,download_collect_batch_limit> requests{};
                std::size_t count=0,bytes=0;
                for(auto part:segments){
                  if(count==requests.size())break;
                  requests[count]={part.remote,part.bytes};
                  if(!download_collect_reply_size(std::span(requests).first(count+1),frame))break;
                  ++count;bytes+=part.bytes;
                }
                if(count<2)return {};
                return pointers->collect_download_batch(std::span(requests).first(count),
                  std::span<std::uint8_t>(scratch,bytes),deadline);
              });
            reply->io=download->reply.io;reply->status=download->reply.status;
            return outcome;
          }
          if(download){
            auto outcome=wave_range?download->dispatch_waves(wave_range->handle,wave_range->offset,handle,bytes,download_chunk,frame,transfer_deadline,send):download->dispatch(bytes,download_chunk,transfer_deadline,[&](auto count){
              return reserve_download?pointers->reserve_staging(true,count,transfer_deadline):MemoryReply{IoStatus::ok,MemoryStatus::ok};
            },[&](auto offset,auto n){
              return pointers->download_async(src+offset,n,handle,transfer_deadline);
            });
            reply->io=download->reply.io;reply->status=download->reply.status;
            return outcome;
          }
          if(upload){
            auto outcome=upload->dispatch([&](auto data,auto ids){
              if(wave_range){
                auto snapshot=std::shared_ptr<const std::vector<std::uint8_t>>(upload,&upload->data);
                return submit_staged_waves(wave_range->handle,wave_range->offset,handle,bytes,upload_chunk,frame,std::move(snapshot),ids,transfer_deadline,send);
              }
              return pointers->upload_async_all(dst,data,handle,transfer_deadline,ids);
            });
            reply->io=upload->result.io;reply->status=upload->result.status;
            return outcome;
          }
          *reply=pointers->copy_async(dst,src,bytes,handle,transfer_deadline);
          using Dispatch=HostSubmissionQueue::Dispatch;
          if(reply->io!=IoStatus::ok)return Dispatch::uncertain;
          if(reply->status==MemoryStatus::ok)return Dispatch::submitted;
          if(reply->status==MemoryStatus::invalid||reply->status==MemoryStatus::limit||reply->status==MemoryStatus::unavailable)return Dispatch::rejected;
          return Dispatch::uncertain;
        },std::move(batch_item));
        if(queued.admission==HostSubmissionQueue::Admission::accepted){
          // All fields are non-allocating moves/copies after acceptance.
          const auto tail=(c->copy_head+c->copy_count)%Context::copy_pipeline_capacity;
          c->pending_copies[tail].emplace(Context::PendingCopy{*ticket,identity,*dependency,receipts,std::move(reply),std::move(upload),std::move(download),false,std::move(queued.result)});
          c->pending_upload_bytes+=charge;c->peak_pending_upload_bytes=std::max(c->peak_pending_upload_bytes,c->pending_upload_bytes);++c->copy_count;
          return CUDA_SUCCESS;
        }
        c->transfers.release_queued_command(*dependency,identity);
        {
          std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);
        }
        // A concurrent dispatch failure can close admission before its
        // future becomes ready. Report that original failure, not a quota error.
        if(queued.admission==HostSubmissionQueue::Admission::closed){
          finish_queued_copy(s,*c,true);
          if(auto delayed=take_copy_error(*c);delayed!=CUDA_SUCCESS)return delayed;
          return CUDA_ERROR_NOT_READY;
        }
        return queued.admission==HostSubmissionQueue::Admission::expired?CUDA_ERROR_NOT_READY:CUDA_ERROR_OUT_OF_MEMORY;
      }catch(...){
        c->transfers.release_queued_command(*dependency,identity);
        std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);return CUDA_ERROR_OUT_OF_MEMORY;
      }
    }
  if(!c->native&&kind==AsyncCopyKind::upload){
    auto result=c->pointers->upload_async_all(dst,{static_cast<const std::uint8_t*>(host_src),bytes},handle,transfer_deadline,receipts);
    rc=status(result.io,result.status);
    std::lock_guard lock(s.host_lease_mutex);
    if(rc==CUDA_SUCCESS&&result.completed==bytes){
      if(!c->transfers.submitted(*ticket)){c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;return CUDA_ERROR_UNKNOWN;}
      c->transfers.publish_command(identity,*command);return CUDA_SUCCESS;
    }
    // Only cancel if the server definitively rejected the very first chunk.
    // Acknowledged bytes may already be in VRAM; no rollback or replay.
    if(!result.completed&&result.io==IoStatus::ok&&(result.status==MemoryStatus::invalid||result.status==MemoryStatus::limit||result.status==MemoryStatus::unavailable)){
      c->transfers.cancel_unsubmitted(*ticket);
    }else{
      c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;
    }
    return rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;
  }
  if(!c->native&&kind==AsyncCopyKind::download){
    auto d=transfer_deadline;auto chunk=async_download_chunk_limit(c->frame_limit);
    std::size_t acknowledged=0,wave_remaining=0;
    while(acknowledged<bytes){
      if(std::chrono::steady_clock::now()>=d){
        std::lock_guard lock(s.host_lease_mutex);
        if(!acknowledged)c->transfers.cancel_unsubmitted(*ticket);
        else{c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;}
        return CUDA_ERROR_NOT_READY;
      }
      if(streamed_download&&!wave_remaining){
        TransferCredits credits{};auto query=c->pointers->transfer_credits(credits,d);rc=status(query.io,query.status);
        if(rc==CUDA_SUCCESS&&!credits.download)rc=CUDA_ERROR_OUT_OF_MEMORY;
        if(rc==CUDA_SUCCESS){
          wave_remaining=std::min<std::size_t>(credits.download,async_chunk_count(bytes-acknowledged,chunk));
          auto reservation=c->pointers->reserve_staging(true,wave_remaining,d);rc=status(reservation.io,reservation.status);
        }
        if(rc!=CUDA_SUCCESS){
          std::lock_guard lock(s.host_lease_mutex);
          if(!acknowledged)c->transfers.cancel_unsubmitted(*ticket);
          else{c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;}
          return rc;
        }
      }
      if(std::chrono::steady_clock::now()>=d){
        std::lock_guard lock(s.host_lease_mutex);
        if(!acknowledged)c->transfers.cancel_unsubmitted(*ticket);
        else{c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;}
        return CUDA_ERROR_NOT_READY;
      }
      auto n=std::min(chunk,bytes-acknowledged);
      auto result=c->pointers->download_async(src+acknowledged,n,handle,d);
      rc=status(result.io,result.status);
      if(rc==CUDA_SUCCESS&&result.handle){
        if(!c->transfers.append_writeback(*ticket,acknowledged,n,result.handle)){
          c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;return CUDA_ERROR_UNKNOWN;
        }
        acknowledged+=n;
        if(streamed_download&&!--wave_remaining&&acknowledged<bytes){
          // Poll only these private download tickets. Early data stays in
          // scratch until a public fence, preserving deferred host visibility.
          auto staged=c->transfers.stage_writeback_wave(*ticket,[&](std::uint64_t id,void* dst,std::size_t count){
            auto stop=std::min(d,std::chrono::steady_clock::now()+std::chrono::milliseconds(250));
            do{
              auto reply=c->pointers->collect_download(id,count,stop);rc=status(reply.io,reply.status);
              if(rc==CUDA_SUCCESS){if(reply.data.size()!=count){rc=CUDA_ERROR_UNKNOWN;return false;}std::memcpy(dst,reply.data.data(),count);return true;}
              if(rc!=CUDA_ERROR_NOT_READY)return false;
              std::this_thread::sleep_until(std::min(stop,std::chrono::steady_clock::now()+std::chrono::milliseconds(1)));
            }while(std::chrono::steady_clock::now()<stop);
            return false;
          });
          if(!staged){c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;return rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;}
        }
        continue;
      }
      const bool rejected=result.io==IoStatus::ok&&(result.status==MemoryStatus::invalid||result.status==MemoryStatus::limit||result.status==MemoryStatus::unavailable);
      std::lock_guard lock(s.host_lease_mutex);
      if(rejected&&!acknowledged)c->transfers.cancel_unsubmitted(*ticket);
      else{
        if(rejected)c->transfers.finish_writeback_prefix(*ticket,acknowledged);
        else c->transfers.append_writeback(*ticket,acknowledged,n,0);
        c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;
      }
      return rc==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:rc;
    }
    c->transfers.submitted(*ticket);c->transfers.publish_command(identity,*command);return CUDA_SUCCESS;
  }
  if(!c->native){
    auto result=c->pointers->copy_async(dst,src,bytes,handle,transfer_deadline);rc=status(result.io,result.status);
    std::lock_guard lock(s.host_lease_mutex);
    if(rc==CUDA_SUCCESS){
      if(!receipts.empty()){
        // The only zero receipt allowed by RemoteMemory is a no-op copy.
        if(!result.handle){c->transfers.cancel_unsubmitted(*ticket);return CUDA_SUCCESS;}
        receipts[0]=result.handle;
      }
      if(!c->transfers.submitted(*ticket)){c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;return CUDA_ERROR_UNKNOWN;}
      c->transfers.publish_command(identity,*command);
    }
    else if(result.io==IoStatus::ok&&(result.status==MemoryStatus::invalid||result.status==MemoryStatus::limit||result.status==MemoryStatus::unavailable))c->transfers.cancel_unsubmitted(*ticket);
    else{c->transfers.uncertain(*ticket);c->writeback_order_uncertain=true;}
    return rc;
  }
  NativeCompletionEvents::Entry* private_event=nullptr;
  if(c->native_private_events){
    private_event=c->native_events.reserve(*ticket);
    if(!private_event){
      std::lock_guard lock(s.host_lease_mutex);c->transfers.cancel_unsubmitted(*ticket);return CUDA_ERROR_OUT_OF_MEMORY;
    }
  }
  bool entered=false;
  rc=c->native->invoke([&](NativeDriver& driver){
    auto native_stream=reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(handle));
    if(private_event){
      CUevent event=nullptr;
      auto result=driver.event_create(&event,CU_EVENT_DISABLE_TIMING);
      private_event->handle=reinterpret_cast<std::uintptr_t>(event);
      if(result!=CUDA_SUCCESS||!event){
        // A non-null handle on failure is not a known valid object.
        private_event->quarantined=event!=nullptr;
        return result==CUDA_SUCCESS?CUDA_ERROR_UNKNOWN:result;
      }
    }
    entered=true;
    CUresult result=CUDA_ERROR_UNKNOWN;
    switch(kind){
      case AsyncCopyKind::upload:result=driver.upload_async(dst,host_src,bytes,native_stream);break;
      case AsyncCopyKind::download:result=driver.download_async(host_dst,src,bytes,native_stream);break;
      case AsyncCopyKind::device:result=driver.copy_async(dst,src,bytes,native_stream);break;
    }
    if(result!=CUDA_SUCCESS||!private_event)return result;
    // Record on the submitting thread, on exactly the stream used for DMA.
    return driver.event_record(reinterpret_cast<CUevent>(private_event->handle),native_stream);
  });
  {
    std::lock_guard lock(s.host_lease_mutex);
    if(rc==CUDA_SUCCESS){
      if(private_event)private_event->recorded=true;
      c->transfers.submitted(*ticket);
    }else if(entered)c->transfers.uncertain(*ticket);
    else c->transfers.cancel_unsubmitted(*ticket);
  }
  // If create succeeded but context restoration failed, do not issue
  // another driver call on the poisoned context. Keep the handle quarantined.
  if(private_event&&!c->native->active()&&private_event->handle)private_event->quarantined=true;
  return rc;
}
template<class T> CUresult create_object(State& s,T* out,SyncKind kind){
  if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
  if(!out)return CUDA_ERROR_INVALID_VALUE;
  *out=nullptr;
  std::uintptr_t id=0;
  {
    std::lock_guard lock(s.token_mutex);
    if(!s.next_object||s.next_object==std::numeric_limits<std::uintptr_t>::max())return CUDA_ERROR_OUT_OF_MEMORY;
    id=s.next_object++;
  }
  auto [i,inserted]=bound(s)->objects.emplace(id,Context::Object{kind,0});
  if(!inserted)return CUDA_ERROR_UNKNOWN;
  if(auto c=bound(s);c->native){
    auto rc=c->native->invoke([&](NativeDriver& d){
      if(kind==SyncKind::stream){CUstream native=nullptr;auto result=d.stream_create(&native,CU_STREAM_DEFAULT);if(result==CUDA_SUCCESS)i->second.remote=reinterpret_cast<std::uintptr_t>(native);return result;}
      CUevent native=nullptr;auto result=d.event_create(&native,CU_EVENT_DISABLE_TIMING);if(result==CUDA_SUCCESS)i->second.remote=reinterpret_cast<std::uintptr_t>(native);return result;
    });
    if(rc!=CUDA_SUCCESS){if(!i->second.remote)c->objects.erase(i);return rc;}
    *out=reinterpret_cast<T>(id);return CUDA_SUCCESS;
  }
  auto r=kind==SyncKind::stream?bound(s)->pointers->stream_create(deadline()):bound(s)->pointers->event_create(deadline());
  auto rc=status(r.io,r.status);
  if(rc!=CUDA_SUCCESS){bound(s)->objects.erase(i);return rc;}
  i->second.remote=r.handle;*out=reinterpret_cast<T>(id);return CUDA_SUCCESS;
}
template<class T> CUresult destroy_object(State& s,T t,SyncKind kind){
  if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
  auto h=lookup(s,t,kind);if(!h)return CUDA_ERROR_INVALID_HANDLE;
  if(kind==SyncKind::stream&&bound(s)->transfers.pending_stream(CompletionStream::object(reinterpret_cast<std::uintptr_t>(t))))return CUDA_ERROR_NOT_READY;
  if(auto c=bound(s);c->native){
    return c->native->invoke([&](NativeDriver& d){
      auto rc=kind==SyncKind::stream?d.stream_destroy(reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(*h))):d.event_destroy(reinterpret_cast<CUevent>(static_cast<std::uintptr_t>(*h)));
      if(rc==CUDA_SUCCESS)c->objects.erase(reinterpret_cast<std::uintptr_t>(t));return rc;
    });
  }
  auto r=kind==SyncKind::stream?bound(s)->pointers->stream_destroy(*h,deadline()):bound(s)->pointers->event_destroy(*h,deadline());
  auto rc=status(r.io,r.status);
  if(rc==CUDA_SUCCESS)bound(s)->objects.erase(reinterpret_cast<std::uintptr_t>(t));
  return rc;
}
}
RF_EXPORT CUresult CUDAAPI cuMemcpyHtoDAsync_v2(CUdeviceptr dst,const void* src,std::size_t bytes,CUstream stream){
  return guarded_context([&](State& s){return submit_native_copy(s,AsyncCopyKind::upload,dst,0,nullptr,src,bytes,stream);},true);
}
RF_EXPORT CUresult CUDAAPI cuMemcpyDtoHAsync_v2(void* dst,CUdeviceptr src,std::size_t bytes,CUstream stream){
  return guarded_context([&](State& s){return submit_native_copy(s,AsyncCopyKind::download,0,src,dst,nullptr,bytes,stream);},true);
}
RF_EXPORT CUresult CUDAAPI cuMemcpyDtoDAsync_v2(CUdeviceptr dst,CUdeviceptr src,std::size_t bytes,CUstream stream){
  return guarded_context([&](State& s){return submit_native_copy(s,AsyncCopyKind::device,dst,src,nullptr,nullptr,bytes,stream);},true);
}
RF_EXPORT CUresult CUDAAPI cuStreamCreate(CUstream* out,unsigned int flags){
  return guarded_context([&](State& s){if(flags!=CU_STREAM_DEFAULT)return CUDA_ERROR_NOT_SUPPORTED;return create_object(s,out,SyncKind::stream);});
}
RF_EXPORT CUresult CUDAAPI cuStreamDestroy_v2(CUstream stream){return guarded_context([&](State& s){return destroy_object(s,stream,SyncKind::stream);});}
RF_EXPORT CUresult CUDAAPI cuStreamSynchronize(CUstream stream){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    auto c=bound(s);std::uint64_t h=0;CompletionStream identity;
    auto rc=resolve_stream(s,stream,h,&identity);if(rc!=CUDA_SUCCESS)return rc;
    return sync_stream_context(s,*c,h,identity,deadline());
  });
}
RF_EXPORT CUresult CUDAAPI cuStreamQuery(CUstream stream){
  return guarded_context([&](State& s){
    auto c=bound(s);
    if(c->native?!s.native_driver->stream_query:!(c->features&feature_sync_query))return CUDA_ERROR_NOT_SUPPORTED;
    std::uint64_t h=0;CompletionStream identity;
    auto rc=resolve_stream(s,stream,h,&identity);if(rc!=CUDA_SUCCESS)return rc;
    if(!c->native&&c->writeback_order_uncertain&&(c->transfers.has_writebacks()||((c->features&feature_dependency_retire)&&!c->transfers.empty())))return CUDA_ERROR_NOT_SUPPORTED;
    if(!c->native&&c->transfers.untracked_legacy_writeback(identity,c->transfers.snapshot_dependencies(identity)))return CUDA_ERROR_NOT_SUPPORTED;
    if(c->native)rc=c->native->invoke([&](NativeDriver& d){return d.stream_query(reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(h)));});
    else{auto r=c->pointers->stream_query(h,deadline());rc=status(r.io,r.status);}
    if(rc==CUDA_SUCCESS)rc=collect_dependencies(*c,c->transfers.snapshot_dependencies(identity),deadline());
    if(rc!=CUDA_ERROR_NOT_READY){
      std::lock_guard lock(s.host_lease_mutex);
      if(rc==CUDA_SUCCESS){if(!c->native&&(c->features&feature_dependency_retire))c->transfers.confirm_dependencies(c->transfers.snapshot_dependencies(identity));else c->transfers.confirm_stream(identity);}
      else c->transfers.mark_uncertain();
    }
    return rc;
  },false,true);
}
RF_EXPORT CUresult CUDAAPI cuEventCreate(CUevent* out,unsigned int flags){
  return guarded_context([&](State& s){if(flags!=CU_EVENT_DISABLE_TIMING)return CUDA_ERROR_NOT_SUPPORTED;return create_object(s,out,SyncKind::event);});
}
RF_EXPORT CUresult CUDAAPI cuEventDestroy_v2(CUevent event){return guarded_context([&](State& s){return destroy_object(s,event,SyncKind::event);});}
RF_EXPORT CUresult CUDAAPI cuEventSynchronize(CUevent event){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    auto c=bound(s);auto i=c->objects.find(reinterpret_cast<std::uintptr_t>(event));
    if(i==c->objects.end()||i->second.kind!=SyncKind::event)return CUDA_ERROR_INVALID_HANDLE;
    auto h=i->second.remote;CUresult rc;
    if(!c->native&&c->writeback_order_uncertain&&(c->transfers.has_writebacks()||((c->features&feature_dependency_retire)&&!c->transfers.empty())))return CUDA_ERROR_NOT_SUPPORTED;
    if(!c->native&&c->transfers.has_writebacks()&&i->second.record_uncertain)return CUDA_ERROR_NOT_SUPPORTED;
    if(c->native)rc=c->native->invoke([&](NativeDriver& d){return d.event_sync(reinterpret_cast<CUevent>(static_cast<std::uintptr_t>(h)));});
    else{auto r=c->pointers->event_sync(h,deadline());rc=status(r.io,r.status);}
    if(rc==CUDA_SUCCESS&&i->second.fence)rc=collect_dependencies(*c,i->second.dependencies,deadline());
    std::lock_guard lock(s.host_lease_mutex);
    if(rc==CUDA_SUCCESS){if(i->second.fence){if(!c->native&&(c->features&feature_dependency_retire))c->transfers.confirm_dependencies(i->second.dependencies);else c->transfers.confirm_event(*i->second.fence);}}
    else c->transfers.mark_uncertain();
    return rc;
  });
}
RF_EXPORT CUresult CUDAAPI cuEventQuery(CUevent event){
  return guarded_context([&](State& s){
    auto c=bound(s);auto i=c->objects.find(reinterpret_cast<std::uintptr_t>(event));
    if(i==c->objects.end()||i->second.kind!=SyncKind::event)return CUDA_ERROR_INVALID_HANDLE;
    if(c->native?!s.native_driver->event_query:!(c->features&feature_sync_query))return CUDA_ERROR_NOT_SUPPORTED;
    auto h=i->second.remote;
    CUresult rc;
    if(!c->native&&c->writeback_order_uncertain&&(c->transfers.has_writebacks()||((c->features&feature_dependency_retire)&&!c->transfers.empty())))return CUDA_ERROR_NOT_SUPPORTED;
    if(!c->native&&c->transfers.has_writebacks()&&i->second.record_uncertain)return CUDA_ERROR_NOT_SUPPORTED;
    if(c->native)rc=c->native->invoke([&](NativeDriver& d){return d.event_query(reinterpret_cast<CUevent>(static_cast<std::uintptr_t>(h)));});
    else{auto r=c->pointers->event_query(h,deadline());rc=status(r.io,r.status);}
    if(rc==CUDA_SUCCESS&&i->second.fence)rc=collect_dependencies(*c,i->second.dependencies,deadline());
    if(rc!=CUDA_ERROR_NOT_READY){
      std::lock_guard lock(s.host_lease_mutex);
      if(rc==CUDA_SUCCESS){if(i->second.fence){if(!c->native&&(c->features&feature_dependency_retire))c->transfers.confirm_dependencies(i->second.dependencies);else c->transfers.confirm_event(*i->second.fence);}}
      else c->transfers.mark_uncertain();
    }
    return rc;
  });
}
namespace {
CUresult prepare_event_lane(State& s,Context& c,CUstream stream){
  if(c.pending_copy()){
    const bool uncached_ptds=stream_token_kind(reinterpret_cast<std::uintptr_t>(stream))==StreamTokenKind::per_thread&&
        (!client_thread||!c.thread_streams.find(client_thread));
    if(!c.queued_event_enabled||!c.submission_lane||uncached_ptds||c.copy_count==Context::copy_pipeline_capacity){
      finish_queued_copy(s,c,true);
      if(auto delayed=take_copy_error(c);delayed!=CUDA_SUCCESS)return delayed;
    }
  }
  return c.pending_copy()||live(&c)?CUDA_SUCCESS:CUDA_ERROR_INVALID_CONTEXT;
}
CUresult enqueue_event(State& s,Context& c,QueuedEventKind kind,std::uintptr_t token,
                      std::uint64_t event,std::uint64_t stream,CompletionStream identity){
  auto reply=std::make_shared<MemoryReply>();
  auto dependency=c.transfers.reserve_queued_command(identity);
  if(!dependency)return CUDA_ERROR_OUT_OF_MEMORY;
  auto* pointers=c.pointers.get();auto d=deadline();
  HostSubmissionQueue::Receipt queued;
  try{
    std::optional<HostSubmissionQueue::BatchItem> batch_item;
    if(c.submission_lane->batching())batch_item=HostSubmissionQueue::BatchItem{
       kind==QueuedEventKind::record?SubmissionCommand::record(event,stream):SubmissionCommand::wait(stream,event),reply};
    queued=c.submission_lane->enqueue(0,d,[pointers,reply,kind,event,stream,d]{
      *reply=kind==QueuedEventKind::record?pointers->event_record(event,stream,d):
        pointers->stream_wait_event(stream,event,d);
      return reply->io==IoStatus::ok&&reply->status==MemoryStatus::ok?
        HostSubmissionQueue::Dispatch::submitted:HostSubmissionQueue::Dispatch::uncertain;
    },std::move(batch_item));
  }catch(...){c.transfers.release_queued_command(*dependency,identity);throw;}
  if(queued.admission==HostSubmissionQueue::Admission::accepted){
    const auto tail=(c.copy_head+c.copy_count)%Context::copy_pipeline_capacity;
    c.pending_copies[tail].emplace(Context::PendingCopy{{},identity,*dependency,{},std::move(reply),{},{},false,std::move(queued.result),kind,token});
    ++c.copy_count;return CUDA_SUCCESS;
  }
  c.transfers.release_queued_command(*dependency,identity);
  if(queued.admission==HostSubmissionQueue::Admission::closed){
    finish_queued_copy(s,c,true);
    if(auto delayed=take_copy_error(c);delayed!=CUDA_SUCCESS)return delayed;
    return CUDA_ERROR_NOT_READY;
  }
  return queued.admission==HostSubmissionQueue::Admission::expired?CUDA_ERROR_NOT_READY:CUDA_ERROR_OUT_OF_MEMORY;
}
}
RF_EXPORT CUresult CUDAAPI cuEventRecord(CUevent event,CUstream stream){
  return guarded_context([&](State& s){
    auto c=bound(s);auto ready=prepare_event_lane(s,*c,stream);if(ready!=CUDA_SUCCESS)return ready;
    auto i=c->objects.find(reinterpret_cast<std::uintptr_t>(event));
    if(i==c->objects.end()||i->second.kind!=SyncKind::event)return CUDA_ERROR_INVALID_HANDLE;
    auto e=i->second.remote;std::uint64_t t=0;CompletionStream identity;
    auto rc=resolve_stream(s,stream,t,&identity);if(rc!=CUDA_SUCCESS)return rc;
    if(c->queued_event_enabled&&c->submission_lane)
      return enqueue_event(s,*c,QueuedEventKind::record,reinterpret_cast<std::uintptr_t>(event),e,t,identity);
    std::optional<TransferCompletion::CommandPlan> command;
    if(!c->native){command=c->transfers.prepare_command(identity);if(!command)return CUDA_ERROR_OUT_OF_MEMORY;}
    auto fence=c->transfers.snapshot(identity);
    // Once record is attempted, an old snapshot is no longer trustworthy:
    // the backend may have replaced the event before returning an error.
    i->second.fence.reset();i->second.dependencies={};i->second.record_uncertain=true;
    auto dependencies=c->transfers.snapshot_dependencies(identity);
    if(c->native)rc=c->native->invoke([&](NativeDriver& d){return d.event_record(reinterpret_cast<CUevent>(static_cast<std::uintptr_t>(e)),reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(t)));});
    else{auto r=c->pointers->event_record(e,t,deadline());rc=status(r.io,r.status);}
    if(rc==CUDA_SUCCESS){
      if(command){c->transfers.publish_command(identity,*command);dependencies=c->transfers.snapshot_dependencies(identity);}
      i->second.fence=fence;i->second.dependencies=dependencies;i->second.record_uncertain=false;
    }
    else{if(command)c->writeback_order_uncertain=true;std::lock_guard lock(s.host_lease_mutex);c->transfers.mark_uncertain();}
    return rc;
  },true);
}
RF_EXPORT CUresult CUDAAPI cuStreamWaitEvent(CUstream stream,CUevent event,unsigned int flags){
  return guarded_context([&](State& s){
    if(flags)return CUDA_ERROR_NOT_SUPPORTED;
    auto c=bound(s);auto ready=prepare_event_lane(s,*c,stream);if(ready!=CUDA_SUCCESS)return ready;
    auto i=c->objects.find(reinterpret_cast<std::uintptr_t>(event));
    if(i==c->objects.end()||i->second.kind!=SyncKind::event)return CUDA_ERROR_INVALID_HANDLE;
    // A previously uncertain record may be repaired by an earlier queued
    // record; drain before deciding whether this event is usable.
    if(!c->native&&i->second.record_uncertain&&c->pending_copy()){
      finish_queued_copy(s,*c,true);
      if(auto delayed=take_copy_error(*c);delayed!=CUDA_SUCCESS)return delayed;
      if(!live(c))return CUDA_ERROR_INVALID_CONTEXT;
    }
    std::uint64_t t=0;CompletionStream identity;
    auto rc=resolve_stream(s,stream,t,&identity);if(rc!=CUDA_SUCCESS)return rc;
    auto e=i->second.remote;
    if(c->queued_event_enabled&&c->submission_lane){
      if(i->second.record_uncertain)return CUDA_ERROR_NOT_SUPPORTED;
      return enqueue_event(s,*c,QueuedEventKind::wait,reinterpret_cast<std::uintptr_t>(event),e,t,identity);
    }
    if(c->native)return c->native->invoke([&](NativeDriver& d){return d.stream_wait(reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(t)),reinterpret_cast<CUevent>(static_cast<std::uintptr_t>(e)),0);});
    std::optional<TransferCompletion::CommandPlan> plan;
    if(c->features&(feature_async_d2h|feature_dependency_retire)){
      if(i->second.record_uncertain)return CUDA_ERROR_NOT_SUPPORTED;
      plan=c->transfers.prepare_command(identity,i->second.dependencies);if(!plan)return CUDA_ERROR_OUT_OF_MEMORY;
    }
    auto r=c->pointers->stream_wait_event(t,e,deadline());rc=status(r.io,r.status);
    if(rc==CUDA_SUCCESS&&plan)c->transfers.publish_command(identity,*plan);
    // An ambiguous wait may have been queued. Quarantine the context's
    // writeback ordering until a successful context-wide fence.
    if(rc!=CUDA_SUCCESS&&plan)c->writeback_order_uncertain=true;
    return rc;
  },true);
}
RF_EXPORT CUresult CUDAAPI cuCtxSynchronize(){
  return guarded_context([&](State& s){return sync_context(*bound(s),deadline());});
}

namespace {
bool kernel_enabled(const State& s){return (bound(s)->features&(feature_kernel|feature_sync))==(feature_kernel|feature_sync);}
std::optional<std::uintptr_t> new_token(State& s){
  std::lock_guard lock(s.token_mutex);
  if(!s.next_object||s.next_object>=std::numeric_limits<std::uintptr_t>::max())return {};
  return s.next_object++;
}
CUresult load_native_module(State& s,CUmodule* out,const void* image,std::string_view ptx={}){
  auto c=bound(s);
  auto id=new_token(s);if(!id)return CUDA_ERROR_OUT_OF_MEMORY;
  auto [i,inserted]=c->modules.emplace(*id,0);if(!inserted)return CUDA_ERROR_UNKNOWN;
  try{if(!ptx.empty())c->ptx_sources.emplace(*id,std::string(ptx));}catch(...){c->modules.erase(i);throw;}
  auto rc=c->native->invoke([&](NativeDriver& d){
    CUmodule module=nullptr;auto result=d.module_load(&module,image);
    if(result==CUDA_SUCCESS)i->second=reinterpret_cast<std::uintptr_t>(module);
    return result;
  });
  if(rc!=CUDA_SUCCESS){if(!i->second){c->modules.erase(i);c->ptx_sources.erase(*id);}return rc;}
  *out=reinterpret_cast<CUmodule>(*id);return CUDA_SUCCESS;
}
CUresult load_text(State& s,CUmodule* out,std::string_view text){
  if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
  if(!out)return CUDA_ERROR_INVALID_VALUE;
  *out=nullptr;
  if(!bound(s)->native&&!kernel_enabled(s))return CUDA_ERROR_NOT_SUPPORTED;
  if(text.empty()||text.size()>max_ptx_bytes||text.find('\0')!=std::string_view::npos)return CUDA_ERROR_INVALID_VALUE;
  if(bound(s)->native){
    std::string terminated(text);
    return load_native_module(s,out,terminated.c_str(),terminated);
  }
  if(text.size()>bound(s)->frame_limit)return CUDA_ERROR_INVALID_VALUE;
  auto id=new_token(s);if(!id)return CUDA_ERROR_OUT_OF_MEMORY;
  auto [i,inserted]=bound(s)->modules.emplace(*id,0);if(!inserted)return CUDA_ERROR_UNKNOWN;
  try{bound(s)->ptx_sources.emplace(*id,std::string(text));}catch(...){bound(s)->modules.erase(i);throw;}
  auto r=bound(s)->pointers->load_ptx(text,deadline());auto rc=status(r.io,r.status);
  if(rc!=CUDA_SUCCESS){bound(s)->ptx_sources.erase(*id);bound(s)->modules.erase(i);return rc;}
  i->second=r.handle;*out=reinterpret_cast<CUmodule>(*id);return CUDA_SUCCESS;
}
CUresult load_bytes(State& s,CUmodule* out,std::span<const std::uint8_t> image){
  if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
  if(!out)return CUDA_ERROR_INVALID_VALUE;
  *out=nullptr;
  if(!bound(s)->native&&!kernel_enabled(s))return CUDA_ERROR_NOT_SUPPORTED;
  auto format=detect_module_format(image);
  if(format==ModuleFormat::invalid)return CUDA_ERROR_INVALID_IMAGE;
  if(format==ModuleFormat::ptx){
    if(image.back()==0)image=image.first(image.size()-1);
    return load_text(s,out,{reinterpret_cast<const char*>(image.data()),image.size()});
  }
  if(bound(s)->native)return load_native_module(s,out,image.data());
  if(!(bound(s)->features&feature_binary_module))return CUDA_ERROR_NOT_SUPPORTED;
  if(bound(s)->frame_limit<4||image.size()>bound(s)->frame_limit-4)return CUDA_ERROR_INVALID_IMAGE;
  auto id=new_token(s);if(!id)return CUDA_ERROR_OUT_OF_MEMORY;
  auto [i,inserted]=bound(s)->modules.emplace(*id,0);if(!inserted)return CUDA_ERROR_UNKNOWN;
  auto kind=format==ModuleFormat::cubin?ImageKind::cubin:ImageKind::fatbin;
  auto r=bound(s)->pointers->load_image(kind,image,deadline());auto rc=status(r.io,r.status);
  if(rc!=CUDA_SUCCESS){bound(s)->modules.erase(i);return rc;}
  i->second=r.handle;*out=reinterpret_cast<CUmodule>(*id);return CUDA_SUCCESS;
}
}
// Length-bearing extension: standard cuModuleLoadData lacks an image length.
RF_EXPORT CUresult CUDAAPI rinfabricModuleLoadPtx(CUmodule* out,const char* text,std::size_t bytes){
  return guarded_context([&](State& s){if(!text||!bytes||bytes>max_ptx_bytes)return CUDA_ERROR_INVALID_VALUE;return load_text(s,out,{text,bytes});});
}
RF_EXPORT CUresult CUDAAPI rinfabricModuleLoadImage(CUmodule* out,const void* data,std::size_t bytes){
  return guarded_context([&](State& s){
    if(!data||!bytes||bytes>max_module_bytes)return CUDA_ERROR_INVALID_VALUE;
    return load_bytes(s,out,{static_cast<const std::uint8_t*>(data),bytes});
  });
}
// The standard pointer-only API cannot safely determine arbitrary binary extent.
// Accept NUL-terminated PTX only; reject binary inputs before scanning.
RF_EXPORT CUresult CUDAAPI cuModuleLoadData(CUmodule* out,const void* image){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    if(!out||!image)return CUDA_ERROR_INVALID_VALUE;
    *out=nullptr;if(!bound(s)->native&&!kernel_enabled(s))return CUDA_ERROR_NOT_SUPPORTED;
    auto p=static_cast<const char*>(image);
    // Restrict to textual leading bytes. No speculative binary header reads.
    if(*p!='.'&&*p!='/'&&*p!=' '&&*p!='\n'&&*p!='\r'&&*p!='\t')return CUDA_ERROR_NOT_SUPPORTED;
    std::size_t n=0;while(n<max_ptx_bytes&&p[n])++n;
    if(n==max_ptx_bytes||!n)return CUDA_ERROR_INVALID_IMAGE;
    auto bytes=std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(p),n);
    if(detect_module_format(bytes)!=ModuleFormat::ptx)return CUDA_ERROR_INVALID_IMAGE;
    return load_text(s,out,{p,n});
  });
}
RF_EXPORT CUresult CUDAAPI cuModuleLoadDataEx(CUmodule* out,const void* image,unsigned int count,CUjit_option* options,void** values){
  if(count||options||values)return CUDA_ERROR_NOT_SUPPORTED;
  return cuModuleLoadData(out,image);
}
RF_EXPORT CUresult CUDAAPI cuModuleLoad(CUmodule* out,const char* filename){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    if(!out||!filename)return CUDA_ERROR_INVALID_VALUE;
    *out=nullptr;if(!bound(s)->native&&!kernel_enabled(s))return CUDA_ERROR_NOT_SUPPORTED;
    std::ifstream file(filename,std::ios::binary|std::ios::ate);
    if(!file)return CUDA_ERROR_FILE_NOT_FOUND;
    auto n=file.tellg();if(n<=0||n>static_cast<std::streamoff>(max_module_bytes))return CUDA_ERROR_INVALID_IMAGE;
    std::string text(static_cast<std::size_t>(n),'\0');file.seekg(0);
    if(!file.read(text.data(),static_cast<std::streamsize>(text.size())))return CUDA_ERROR_INVALID_IMAGE;
    return load_bytes(s,out,{reinterpret_cast<const std::uint8_t*>(text.data()),text.size()});
  });
}
namespace {
CUresult validate_schema(State&,std::uint64_t,std::span<const ArgKind>,std::vector<ParameterInfo>&,TcpDeadline);
}
RF_EXPORT CUresult CUDAAPI cuModuleGetFunction(CUfunction* out,CUmodule module,const char* name){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    if(!out||!name)return CUDA_ERROR_INVALID_VALUE;
    *out=nullptr;
    auto key=reinterpret_cast<std::uintptr_t>(module);auto m=bound(s)->modules.find(key);
    if(m==bound(s)->modules.end())return CUDA_ERROR_INVALID_HANDLE;
    std::size_t len=0;while(len<256&&name[len])++len;
    if(!len||len==256)return CUDA_ERROR_INVALID_VALUE;
    auto id=new_token(s);if(!id)return CUDA_ERROR_OUT_OF_MEMORY;
    auto [i,inserted]=bound(s)->functions.emplace(*id,Context::Function{0,key,{},false});if(!inserted)return CUDA_ERROR_UNKNOWN;
    if(auto c=bound(s);c->native){
      auto rc=c->native->invoke([&](NativeDriver& d){
        CUfunction fn=nullptr;auto result=d.function_get(&fn,reinterpret_cast<CUmodule>(static_cast<std::uintptr_t>(m->second)),name);
        if(result==CUDA_SUCCESS)i->second.remote=reinterpret_cast<std::uintptr_t>(fn);return result;
      });
      if(rc!=CUDA_SUCCESS){if(!i->second.remote)c->functions.erase(i);return rc;}
      auto source=c->ptx_sources.find(key);
      if(source!=c->ptx_sources.end()){
        auto schema=ptx_entry_schema(source->second,{name,len});
        if(schema){
          auto checked=validate_schema(s,i->second.remote,*schema,i->second.layout,deadline());
          if(checked==CUDA_SUCCESS){i->second.schema=std::move(*schema);i->second.registered=true;}
          else if(!c->native->active())return checked;
        }
      }
      *out=reinterpret_cast<CUfunction>(*id);return CUDA_SUCCESS;
    }
    auto r=bound(s)->pointers->get_function(m->second,{name,len},deadline());auto rc=status(r.io,r.status);
    if(rc!=CUDA_SUCCESS){bound(s)->functions.erase(i);return rc;}
    i->second.remote=r.handle;
    auto source=bound(s)->ptx_sources.find(key);
    if(source!=bound(s)->ptx_sources.end()&&(bound(s)->features&feature_param_info)){
      auto schema=ptx_entry_schema(source->second,{name,len});
      if(schema){
        auto rc=validate_schema(s,r.handle,*schema,i->second.layout,deadline());
        if(rc==CUDA_SUCCESS){i->second.schema=std::move(*schema);i->second.registered=true;}
        else if(!bound(s)->pointers->active()){bound(s)->functions.erase(i);return rc;}
      }
    }
    *out=reinterpret_cast<CUfunction>(*id);return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuModuleUnload(CUmodule module){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    auto key=reinterpret_cast<std::uintptr_t>(module);auto m=bound(s)->modules.find(key);
    if(m==bound(s)->modules.end())return CUDA_ERROR_INVALID_HANDLE;
    if(auto c=bound(s);c->native){
      return c->native->invoke([&](NativeDriver& d){
        auto rc=d.module_unload(reinterpret_cast<CUmodule>(static_cast<std::uintptr_t>(m->second)));
        if(rc==CUDA_SUCCESS){
          std::erase_if(c->functions,[&](const auto& entry){return entry.second.module==key;});
          c->modules.erase(m);c->ptx_sources.erase(key);
        }
        return rc;
      });
    }
    auto d=deadline();
    for(auto i=bound(s)->functions.begin();i!=bound(s)->functions.end();){
      if(i->second.module!=key){++i;continue;}
      auto r=bound(s)->pointers->release_function(i->second.remote,d);auto rc=status(r.io,r.status);
      if(rc!=CUDA_SUCCESS)return rc;
      i=bound(s)->functions.erase(i);
    }
    auto r=bound(s)->pointers->unload_module(m->second,d);auto rc=status(r.io,r.status);
    if(rc==CUDA_SUCCESS){bound(s)->modules.erase(m);bound(s)->ptx_sources.erase(key);}return rc;
  });
}
namespace {
CUresult fetch_parameter(State& s,std::uint64_t fn,std::size_t index,ParameterInfo& info,TcpDeadline d){
  if(index>max_kernel_args)return CUDA_ERROR_NOT_SUPPORTED;
  if(auto c=bound(s);c->native){
    return c->native->invoke([&](NativeDriver& driver){
      if(!driver.param_info)return CUDA_ERROR_NOT_SUPPORTED;
      std::size_t offset=0,size=0;
      auto rc=driver.param_info(reinterpret_cast<CUfunction>(static_cast<std::uintptr_t>(fn)),index,&offset,&size);
      if(rc==CUDA_ERROR_INVALID_VALUE){info={};return CUDA_SUCCESS;}
      if(rc!=CUDA_SUCCESS)return rc;
      if(!size||offset>max_packed_bytes||size>max_packed_bytes-offset)return CUDA_ERROR_INVALID_VALUE;
      info={offset,size};return CUDA_SUCCESS;
    });
  }
  if(!(bound(s)->features&feature_param_info))return CUDA_ERROR_NOT_SUPPORTED;
  auto r=bound(s)->pointers->parameter_info(fn,index,d);auto rc=status(r.io,r.status);
  if(rc!=CUDA_SUCCESS)return rc;
  if(r.data.size()!=16)return CUDA_ERROR_UNKNOWN;
  auto read=[&](std::size_t pos){std::uint64_t v=0;for(unsigned j=0;j<8;++j)v=(v<<8)|r.data[pos+j];return v;};
  info={read(0),read(8)};
  if(info.offset>32764||info.size>32764-info.offset||(!info.size&&info.offset))return CUDA_ERROR_UNKNOWN;
  return CUDA_SUCCESS;
}
std::size_t parameter_width(ArgKind k){
  switch(k){case ArgKind::u8:return 1;case ArgKind::u16:return 2;case ArgKind::u32:return 4;case ArgKind::u64:case ArgKind::buffer:return 8;default:return 0;}
}
CUresult validate_schema(State& s,std::uint64_t fn,std::span<const ArgKind> schema,std::vector<ParameterInfo>& layout,TcpDeadline d){
  std::vector<ParameterInfo> candidate;candidate.reserve(schema.size());
  for(std::size_t j=0;j<schema.size();++j){
    auto k=schema[j];
    if(!bound(s)->native&&(k==ArgKind::u8||k==ArgKind::u16)&&!(bound(s)->features&feature_small_scalar))return CUDA_ERROR_NOT_SUPPORTED;
    ParameterInfo info{};auto rc=fetch_parameter(s,fn,j,info,d);
    if(rc!=CUDA_SUCCESS)return rc;
    if(info.size!=parameter_width(k))return CUDA_ERROR_INVALID_VALUE;
    candidate.push_back(info);
  }
  ParameterInfo end{};auto rc=fetch_parameter(s,fn,schema.size(),end,d);
  if(rc!=CUDA_SUCCESS)return rc;
  if(end.size||!valid_parameter_layout(schema,candidate))return CUDA_ERROR_INVALID_VALUE;
  layout=std::move(candidate);return CUDA_SUCCESS;
}
}
RF_EXPORT CUresult CUDAAPI cuFuncGetParamInfo(CUfunction fn,std::size_t index,std::size_t* offset,std::size_t* size){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    if(!offset||!size)return CUDA_ERROR_INVALID_VALUE;
    auto i=bound(s)->functions.find(reinterpret_cast<std::uintptr_t>(fn));if(i==bound(s)->functions.end())return CUDA_ERROR_INVALID_HANDLE;
    if(auto c=bound(s);c->native)return c->native->invoke([&](NativeDriver& d){
      if(!d.param_info)return CUDA_ERROR_NOT_SUPPORTED;
      return d.param_info(reinterpret_cast<CUfunction>(static_cast<std::uintptr_t>(i->second.remote)),index,offset,size);
    });
    ParameterInfo info{};auto rc=fetch_parameter(s,i->second.remote,index,info,deadline());
    if(rc!=CUDA_SUCCESS)return rc;
    if(!info.size)return CUDA_ERROR_INVALID_VALUE;
    *offset=static_cast<std::size_t>(info.offset);*size=static_cast<std::size_t>(info.size);return CUDA_SUCCESS;
  });
}
// Explicit type registration, not CUDA ABI inference. Codes match ArgKind.
RF_EXPORT CUresult CUDAAPI rinfabricRegisterKernelParams(CUfunction fn,const unsigned int* kinds,std::size_t count){
  return guarded_context([&](State& s){
    if(!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    auto i=bound(s)->functions.find(reinterpret_cast<std::uintptr_t>(fn));if(i==bound(s)->functions.end())return CUDA_ERROR_INVALID_HANDLE;
    if(count>max_kernel_args||(!kinds&&count))return CUDA_ERROR_INVALID_VALUE;
    std::vector<ArgKind> schema;schema.reserve(count);
    for(std::size_t j=0;j<count;++j){
      auto k=static_cast<ArgKind>(kinds[j]);
      if(k!=ArgKind::buffer&&k!=ArgKind::u32&&k!=ArgKind::u64&&k!=ArgKind::u8&&k!=ArgKind::u16)return CUDA_ERROR_INVALID_VALUE;
      if(!bound(s)->native&&(k==ArgKind::u8||k==ArgKind::u16)&&!(bound(s)->features&feature_small_scalar))return CUDA_ERROR_NOT_SUPPORTED;
      schema.push_back(k);
    }
    auto rc=validate_schema(s,i->second.remote,schema,i->second.layout,deadline());if(rc!=CUDA_SUCCESS)return rc;
    i->second.schema=std::move(schema);i->second.registered=true;return CUDA_SUCCESS;
  });
}
RF_EXPORT CUresult CUDAAPI cuLaunchKernel(CUfunction fn,unsigned int gx,unsigned int gy,unsigned int gz,unsigned int bx,unsigned int by,unsigned int bz,unsigned int shared,CUstream stream,void** params,void** extra){
  return guarded_context([&](State& s){
    auto context=bound(s);
    if(context->pending_copy()){
      const bool uncached_ptds=stream_token_kind(reinterpret_cast<std::uintptr_t>(stream))==StreamTokenKind::per_thread&&
          (!client_thread||!context->thread_streams.find(client_thread));
      if(!context->queued_kernel_enabled||!context->submission_lane||uncached_ptds||
         context->copy_count==Context::copy_pipeline_capacity){
        finish_queued_copy(s,*context,true);
        if(auto delayed=take_copy_error(*context);delayed!=CUDA_SUCCESS)return delayed;
      }
    }
    // RemotePointers::active is not safe to inspect during a worker handoff.
    if(!context->pending_copy()&&!owns(s))return CUDA_ERROR_INVALID_CONTEXT;
    auto i=bound(s)->functions.find(reinterpret_cast<std::uintptr_t>(fn));
    if(i==bound(s)->functions.end())return CUDA_ERROR_INVALID_HANDLE;
    if(!i->second.registered)return CUDA_ERROR_NOT_SUPPORTED;
    auto& schema=i->second.schema;
    std::optional<std::vector<KernelArg>> args;
    NativeArguments native_args;bool native_ok=false;const bool native=bound(s)->native!=nullptr;
    if(extra){
      if(params)return CUDA_ERROR_INVALID_VALUE;
      const void* buffer=nullptr;const std::size_t* length=nullptr;
      bool seen_buffer=false,seen_size=false,terminated=false;
      // CUDA extra is a caller-owned sentinel-terminated list of key/value pairs.
      // Only the two documented buffer keys are supported.
      for(unsigned pair=0;pair<=2;++pair){
        auto key=extra[2*pair];
        if(key==CU_LAUNCH_PARAM_END){terminated=true;break;}
        if(pair==2)return CUDA_ERROR_INVALID_VALUE;
        if(key==CU_LAUNCH_PARAM_BUFFER_POINTER&&!seen_buffer){seen_buffer=true;buffer=extra[2*pair+1];}
        else if(key==CU_LAUNCH_PARAM_BUFFER_SIZE&&!seen_size){seen_size=true;length=static_cast<const std::size_t*>(extra[2*pair+1]);}
        else return CUDA_ERROR_INVALID_VALUE;
      }
      if(!terminated||!seen_buffer||!seen_size||!length)return CUDA_ERROR_INVALID_VALUE;
      std::size_t bytes=0;std::memcpy(&bytes,length,sizeof(bytes));
      if(bytes>max_packed_bytes||(!buffer&&bytes))return CUDA_ERROR_INVALID_VALUE;
      auto packed=std::span<const std::uint8_t>(static_cast<const std::uint8_t*>(buffer),bytes);
      if(native)native_ok=native_args.read_packed(s.native_ranges,bound(s)->id,schema,i->second.layout,packed);
      else args=marshal_packed_parameters(s.addresses,bound(s)->id,schema,i->second.layout,packed);
    }else{
      if(!params&&!schema.empty())return CUDA_ERROR_INVALID_VALUE;
      auto parameters=std::span<void* const>(params,schema.size());
      if(native)native_ok=native_args.read(s.native_ranges,bound(s)->id,schema,parameters);
      else args=marshal_parameters(s.addresses,bound(s)->id,schema,parameters);
    }
    if(native?!native_ok:!args)return CUDA_ERROR_INVALID_VALUE;
    std::uint64_t st=0;CompletionStream identity;auto stream_rc=resolve_stream(s,stream,st,&identity);if(stream_rc!=CUDA_SUCCESS)return stream_rc;
    if(native){
      std::array<void*,max_kernel_args> pointers{};
      for(std::size_t j=0;j<schema.size();++j)pointers[j]=native_args.storage[j].data();
      return bound(s)->native->invoke([&](NativeDriver& driver){
        return driver.launch(reinterpret_cast<CUfunction>(static_cast<std::uintptr_t>(i->second.remote)),gx,gy,gz,bx,by,bz,shared,
          reinterpret_cast<CUstream>(static_cast<std::uintptr_t>(st)),schema.empty()?nullptr:pointers.data(),nullptr);
      });
    }
    if(!args)return CUDA_ERROR_INVALID_VALUE;
    auto c=bound(s);
    if(c->queued_kernel_enabled&&c->submission_lane){
      auto job=std::make_shared<QueuedKernel>();
      if(!job->prepare(i->second.remote,st,{{gx,gy,gz},{bx,by,bz},shared},*args,c->features,c->frame_limit))
        return CUDA_ERROR_INVALID_VALUE;
      auto reply=std::make_shared<MemoryReply>();
      auto dependency=c->transfers.reserve_queued_command(identity);
      if(!dependency)return CUDA_ERROR_OUT_OF_MEMORY;
      auto* pointers=c->pointers.get();auto d=deadline();
      HostSubmissionQueue::Receipt queued;
      try{
        std::optional<HostSubmissionQueue::BatchItem> batch_item;
        if(c->submission_lane->batching_kernels()){
          auto cmd=SubmissionCommand::kernel(job->function,job->stream,job->shape,std::span(job->args).first(job->count));
          if(cmd&&cmd->valid(c->features)&&cmd->wire_bytes(true)<=c->frame_limit)
            batch_item=HostSubmissionQueue::BatchItem{std::move(*cmd),reply};
        }
        queued=c->submission_lane->enqueue(0,d,[pointers,job,reply,d]{
          auto outcome=job->dispatch([&](auto fn,auto stream,auto shape,auto args){
            return pointers->launch(fn,stream,shape,args,d);
          });
          reply->io=job->reply.io;reply->status=job->reply.status;
          return outcome;
        },std::move(batch_item));
      }catch(...){
        c->transfers.release_queued_command(*dependency,identity);throw;
      }
      if(queued.admission==HostSubmissionQueue::Admission::accepted){
        const auto tail=(c->copy_head+c->copy_count)%Context::copy_pipeline_capacity;
        c->pending_copies[tail].emplace(Context::PendingCopy{{},identity,*dependency,{},std::move(reply),{},{},true,std::move(queued.result)});
        ++c->copy_count;return CUDA_SUCCESS;
      }
      c->transfers.release_queued_command(*dependency,identity);
      if(queued.admission==HostSubmissionQueue::Admission::closed){
        finish_queued_copy(s,*c,true);
        if(auto delayed=take_copy_error(*c);delayed!=CUDA_SUCCESS)return delayed;
        return CUDA_ERROR_NOT_READY;
      }
      return queued.admission==HostSubmissionQueue::Admission::expired?CUDA_ERROR_NOT_READY:CUDA_ERROR_OUT_OF_MEMORY;
    }
    auto plan=c->transfers.prepare_command(identity);if(!plan)return CUDA_ERROR_OUT_OF_MEMORY;
    auto r=c->pointers->launch(i->second.remote,st,{{gx,gy,gz},{bx,by,bz},shared},*args,deadline());auto rc=status(r.io,r.status);
    if(rc==CUDA_SUCCESS)c->transfers.publish_command(identity,*plan);else c->writeback_order_uncertain=true;
    return rc;
  },true);
}

// Conservative resolver: only ABI versions explicitly represented in this table.
// No per-thread default stream aliases or unknown symbols.
namespace {
struct Symbol {const char* name;int minimum;void* address;};
#define RF_SYM(name,version) {#name,version,reinterpret_cast<void*>(&name)}
#define RF_ALIAS(name,impl,version) {name,version,reinterpret_cast<void*>(&impl)}
const Symbol symbols[]={
 RF_SYM(cuInit,2000),RF_SYM(cuDeviceGetCount,2000),RF_SYM(cuDeviceGet,2000),RF_SYM(cuDeviceGetName,2000),RF_ALIAS("cuDeviceTotalMem",cuDeviceTotalMem_v2,3020),RF_SYM(cuDeviceGetAttribute,2000),
 RF_ALIAS("cuCtxCreate",cuCtxCreate_v2,3020),RF_ALIAS("cuCtxDestroy",cuCtxDestroy_v2,4000),
 RF_SYM(cuCtxGetCurrent,4000),RF_ALIAS("cuMemGetInfo",cuMemGetInfo_v2,3020),RF_ALIAS("cuMemAlloc",cuMemAlloc_v2,3020),RF_ALIAS("cuMemFree",cuMemFree_v2,3020),
 RF_ALIAS("cuMemcpyHtoD",cuMemcpyHtoD_v2,3020),RF_ALIAS("cuMemcpyDtoH",cuMemcpyDtoH_v2,3020),RF_ALIAS("cuMemcpyDtoD",cuMemcpyDtoD_v2,3020),
 RF_ALIAS("cuMemcpyHtoDAsync",cuMemcpyHtoDAsync_v2,3020),RF_ALIAS("cuMemcpyDtoHAsync",cuMemcpyDtoHAsync_v2,3020),RF_ALIAS("cuMemcpyDtoDAsync",cuMemcpyDtoDAsync_v2,3020),
 RF_SYM(cuDeviceCanAccessPeer,4000),RF_SYM(cuCtxEnablePeerAccess,4000),RF_SYM(cuCtxDisablePeerAccess,4000),
 RF_SYM(cuDeviceGetP2PAttribute,8000),
 RF_SYM(cuMemHostAlloc,2020),RF_ALIAS("cuMemAllocHost",cuMemAllocHost_v2,3020),RF_SYM(cuMemFreeHost,2000),
 RF_SYM(cuStreamCreate,2000),RF_ALIAS("cuStreamDestroy",cuStreamDestroy_v2,4000),RF_SYM(cuStreamSynchronize,2000),RF_SYM(cuStreamQuery,2000),
 RF_SYM(cuEventCreate,2000),RF_ALIAS("cuEventDestroy",cuEventDestroy_v2,4000),RF_SYM(cuEventSynchronize,2000),RF_SYM(cuEventQuery,2000),
 RF_SYM(cuEventRecord,2000),RF_SYM(cuStreamWaitEvent,3020),RF_SYM(cuCtxSynchronize,2000),
 RF_SYM(cuModuleLoad,2000),RF_SYM(cuModuleLoadData,2000),RF_SYM(cuModuleLoadDataEx,2010),RF_SYM(cuModuleUnload,2000),RF_SYM(cuModuleGetFunction,2000),RF_SYM(cuLaunchKernel,4000)
};
#undef RF_SYM
#undef RF_ALIAS
CUresult resolve_symbol(const char* symbol,void** out,int version,cuuint64_t flags){
  if(!out)return CUDA_ERROR_INVALID_VALUE;
  *out=nullptr;
  if(!symbol||version<=0)return CUDA_ERROR_INVALID_VALUE;
  if(flags!=0 && flags!=1)return CUDA_ERROR_NOT_SUPPORTED;
  // Do not claim ABI compatibility beyond the bounded, audited version range.
  if(version>12000)return CUDA_ERROR_NOT_SUPPORTED;
  for(const auto& s:symbols)if(std::strcmp(symbol,s.name)==0){
    // cuCtxCreate changed ABI again in CUDA 11.4 (v3).
    if(version<s.minimum||(std::strcmp(symbol,"cuCtxCreate")==0&&version>=11040))return CUDA_ERROR_NOT_SUPPORTED;
    *out=s.address;return CUDA_SUCCESS;
  }
  return CUDA_ERROR_NOT_FOUND;
}
}
RF_EXPORT CUresult CUDAAPI cuGetProcAddress(const char* symbol,void** out,int version,cuuint64_t flags){
  return resolve_symbol(symbol,out,version,flags);
}
#if CUDA_VERSION >= 12000
RF_EXPORT CUresult CUDAAPI cuGetProcAddress_v2(const char* symbol,void** out,int version,cuuint64_t flags,CUdriverProcAddressQueryResult* result){
  auto rc=resolve_symbol(symbol,out,version,flags);
  if(result)*result=rc==CUDA_SUCCESS?CU_GET_PROC_ADDRESS_SUCCESS:rc==CUDA_ERROR_NOT_FOUND?CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND:CU_GET_PROC_ADDRESS_VERSION_NOT_SUFFICIENT;
  return rc;
}
#endif
