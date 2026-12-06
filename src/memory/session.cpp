// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory.hpp>
#include <rinfabric/bounded_kernel.hpp>
#include <rinfabric/ptx_footprint.hpp>
#include <limits>
#include <algorithm>
#include <utility>
#include <atomic>
namespace rinfabric {
namespace {
// Low 32 bits: admitted slots (including quarantine); high 32 bits:
// quarantined subset. One atomic snapshot makes the counters coherent.
std::atomic<std::uint64_t> ipc_slots{0};
// Separate bounded direct-NIC scratch pool (32 MiB). An uncertain slot
// remains charged for the process lifetime.
std::atomic<unsigned> gdr_slots{0};
// One private receive scratch per session, 32 process-wide slots;
// each slot holds <= 1 MiB. Uncertain reservations stay charged.
std::atomic<unsigned> rx_slots{0};
// Idle collective scratch: at most 64 slots of at most 2 MiB process-wide.
// Failed frees retain the charge and are never retried speculatively.
std::atomic<unsigned> collective_slots{0};
bool acquire_collective_slot()noexcept{
  auto n=collective_slots.load();while(n<64){if(collective_slots.compare_exchange_weak(n,n+1))return true;}return false;
}
bool acquire_rx_slot()noexcept{
  auto n=rx_slots.load();while(n<32){if(rx_slots.compare_exchange_weak(n,n+1))return true;}return false;
}
// At most the already admitted native peer calls can become uncertain
// after the first failure. Never admit new cross-context DMA afterwards.
std::atomic<bool> native_peer_quarantined{false};
bool acquire_gdr_slot()noexcept{
  auto n=gdr_slots.load();while(n<16){if(gdr_slots.compare_exchange_weak(n,n+1))return true;}return false;
}
constexpr std::uint64_t ipc_slot_limit=ipc_process_limit_bytes/ipc_scratch_bytes;
bool acquire_ipc_slot() noexcept{
  auto state=ipc_slots.load(std::memory_order_relaxed);
  while(static_cast<std::uint32_t>(state)<ipc_slot_limit){
    if(ipc_slots.compare_exchange_weak(state,state+1,std::memory_order_acq_rel,std::memory_order_relaxed))return true;
  }
  return false;
}
void release_ipc_slot() noexcept{ipc_slots.fetch_sub(1,std::memory_order_acq_rel);}
void quarantine_ipc_slot() noexcept{ipc_slots.fetch_add(std::uint64_t{1}<<32,std::memory_order_acq_rel);}
}
IpcScratchUsage ipc_scratch_usage() noexcept{
  const auto state=ipc_slots.load(std::memory_order_acquire);
  return {std::uint64_t(static_cast<std::uint32_t>(state))*ipc_scratch_bytes,(state>>32)*ipc_scratch_bytes};
}
MemorySession::MemorySession(std::unique_ptr<MemoryBackend> b,std::uint64_t bytes,std::size_t objects,bool legacy_stream,bool dependency_retire):legacy_stream_(legacy_stream),dependency_retire_(dependency_retire),backend_(std::move(b)),ledger_(bytes,objects){}
MemorySession::~MemorySession(){
  // Do not issue CUDA cleanup at all if cross-context DMA is uncertain.
  if(!peer_quarantined_){
    (void)reclaim_gdr_idle();
    (void)reclaim_receive_scratch();
  }
  // No positive peer ACK can arrive after this session is destroyed.
  if(ipc_export_charge_)quarantine_ipc_slot();
  if(ipc_import_charge_){
    if(ipc_import_started_)quarantine_ipc_slot();
    else cancel_ipc_import();
  }
  if(peer_quarantined_){
    // A potentially live cross-context DMA owns both allocations and
    // contexts. Do not call cuMemFree/cuCtxDestroy on either endpoint.
    (void)backend_.release();return;
  }
  if(backend_){
    if(ordering_uncertain_||!async_transfers_.empty()||!async_leases_.empty()||!sync_.empty()||!modules_.empty()){
      if(synchronize_context()!=MemoryStatus::ok){if(gdr_charge_)(void)backend_.release();return;} // retain context on uncertain NIC registration
    }
    (void)reclaim_collective_cache();
    for(auto& [id,m]:modules_)backend_->unload_module(m.native);
    for(auto& [id,o]:sync_)backend_->destroy_sync(o.kind,o.native);
    for(auto& [id,a]:allocations_){
      if(a.uncertain)continue; // never retry an ambiguous allocation/free
      if(a.ordered)backend_->free_ordered(a.address);
      else backend_->free(a.address);
    }
    // A live/uncertain NIC mapping must never outlive its CUDA context.
    if(gdr_charge_)(void)backend_.release();
  }
}
MemoryStatus MemorySession::reset_context(){
  if(peer_quarantined_)return MemoryStatus::driver_error;
  if(!backend_)return MemoryStatus::unavailable;
  if(ipc_export_charge_||ipc_import_charge_||(gdr_charge_&&!gdr_idle_.address))return MemoryStatus::not_ready;
  if(reclaim_gdr_idle()!=MemoryStatus::ok||reclaim_receive_scratch()!=MemoryStatus::ok)return MemoryStatus::driver_error;
  if(!async_leases_.empty()&&synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
  // Pool allocations are explicitly retired before context destruction.
  // Do not assume a device-wide pool is destroyed with this context.
  if(std::any_of(allocations_.begin(),allocations_.end(),[](const auto& e){return e.second.ordered;})){
    if(synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
    for(auto it=allocations_.begin();it!=allocations_.end();){
      auto& a=it->second;
      if(!a.ordered){++it;continue;}
      if(a.uncertain)return MemoryStatus::driver_error;
      if(backend_->free_ordered(a.address)!=MemoryStatus::ok){a.uncertain=true;ordering_uncertain_=true;return MemoryStatus::driver_error;}
      ledger_.release(it->first);it=allocations_.erase(it);
    }
  }
  backend_->cancel_staging_wait();
  auto status=backend_->reset_context();
  if(status==MemoryStatus::ok){
    completion_receipts_={};
    for(auto& download:downloads_)download=Download{};
    for(auto& slot:collective_cache_)if(slot.charge){collective_slots.fetch_sub(1);slot={};}
    allocations_.clear();sync_.clear();modules_.clear();functions_.clear();ledger_.clear();
  }
  return status;
}
MemoryStatus MemorySession::memory_info(MemoryInfo& out){
  if(!backend_)return MemoryStatus::unavailable;
  MemoryInfo physical{};auto status=backend_->memory_info(physical);
  if(status!=MemoryStatus::ok)return status;
  if(!physical.total_bytes||physical.free_bytes>physical.total_bytes)return MemoryStatus::driver_error;
  const auto total=std::min(physical.total_bytes,ledger_.byte_limit());
  const auto remaining=ledger_.byte_limit()-ledger_.used_bytes();
  out={ledger_.object_available()?std::min({physical.free_bytes,remaining,total}):0,total};
  return MemoryStatus::ok;
}
AllocationResult MemorySession::allocate(std::uint64_t n){return allocate_impl(n,false);}
AllocationResult MemorySession::allocate_impl(std::uint64_t n,bool ordered){
  if(!backend_)return {MemoryStatus::unavailable};
  if(!n||n>std::numeric_limits<std::size_t>::max())return {MemoryStatus::invalid};
  if(peer_quarantined_||reclaim_collective_cache()!=MemoryStatus::ok)return {MemoryStatus::driver_error};
  if(reclaim_receive_pressure(n)!=MemoryStatus::ok)return {MemoryStatus::driver_error};
  auto id=ledger_.reserve(n);
  if(!id&&gdr_idle_.address){if(reclaim_gdr_idle()!=MemoryStatus::ok)return {MemoryStatus::driver_error};id=ledger_.reserve(n);}
  if(!id)return {MemoryStatus::limit};
  try {allocations_.emplace(*id,Allocation{0,n});}
  catch(...){ledger_.release(*id);throw;}
  auto& a=allocations_.at(*id);
  MemoryStatus status=MemoryStatus::unavailable;
  if(ordered&&backend_->ordered_allocator_supported()){
    a.ordered=true;
    status=backend_->allocate_ordered(static_cast<std::size_t>(n),a.address);
    if(status==MemoryStatus::ok&&a.address)return {MemoryStatus::ok,*id};
    if(status==MemoryStatus::unavailable&&!a.address)a.ordered=false;
    else if(status==MemoryStatus::limit&&!a.address){
      allocations_.erase(*id);ledger_.release(*id);return {status};
    }else{
      // Keep the charge until session teardown. Never publish a pointer
      // or issue a legacy free after an uncertain pool allocation.
      a.uncertain=true;ordering_uncertain_=true;return {MemoryStatus::driver_error};
    }
  }
  status=backend_->allocate(static_cast<std::size_t>(n),a.address);
  if(status!=MemoryStatus::ok){
    if(a.address)backend_->free(a.address);
    allocations_.erase(*id);ledger_.release(*id);return {status};
  }
  return {MemoryStatus::ok,*id};
}
MemoryStatus MemorySession::reclaim_collective_cache(bool expired_only){
  const auto now=std::chrono::steady_clock::now();
  for(auto& slot:collective_cache_){
    if(!slot.charge)continue;
    if(slot.uncertain||peer_quarantined_)return MemoryStatus::driver_error;
    if(expired_only&&now-slot.idle<std::chrono::seconds(30))continue;
    if((ordering_uncertain_||!modules_.empty())&&synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(backend_->free(slot.address)!=MemoryStatus::ok){
      slot.uncertain=true;ordering_uncertain_=true;return MemoryStatus::driver_error;
    }
    ledger_.release(slot.charge);slot={};collective_slots.fetch_sub(1);
  }
  return MemoryStatus::ok;
}
AllocationResult MemorySession::collective_acquire(std::uint64_t n,bool allow_ordered){
  if(!backend_)return {MemoryStatus::unavailable};
  if(!n||n>std::numeric_limits<std::size_t>::max())return {MemoryStatus::invalid};
  if(peer_quarantined_||reclaim_collective_cache(true)!=MemoryStatus::ok)return {MemoryStatus::driver_error};
  if(peer_independent_work_allowed()&&n<=reduction_max_bytes){
    for(auto& slot:collective_cache_)if(slot.charge&&slot.bytes==n){
      auto id=ledger_.reissue(slot.charge);if(!id)return {MemoryStatus::limit};
      // On map allocation failure the private cache still owns its
      // fresh ledger identity, and teardown can reclaim it normally.
      slot.charge=*id;
      allocations_.emplace(*id,Allocation{slot.address,n,true});
      slot={};collective_slots.fetch_sub(1);
      return {MemoryStatus::ok,*id};
    }
  }
  // Keep the existing charged cache for module-free sessions. A local
  // native peer must prove private-pool visibility before borrowing
  // this address; external transports use their own registered scratch.
  auto r=allocate_impl(n,allow_ordered&&dependency_retire_&&!ordering_uncertain_&&!modules_.empty());
  if(r.status==MemoryStatus::ok)allocations_.at(r.handle).collective=true;
  return r;
}
MemoryStatus MemorySession::collective_release(std::uint64_t id){
  if(peer_quarantined_)return MemoryStatus::driver_error;
  auto it=allocations_.find(id);
  if(it==allocations_.end()||!it->second.collective)return MemoryStatus::invalid;
  if(peer_independent_work_allowed()&&!it->second.ordered&&it->second.bytes<=reduction_max_bytes){
    auto rc=reap_uploads();if(rc!=MemoryStatus::ok)return MemoryStatus::driver_error;
    rc=reap_copies();if(rc!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(async_leases_.busy(id))return MemoryStatus::not_ready;
    for(auto& slot:collective_cache_)if(!slot.charge){
      if(!acquire_collective_slot())break;
      // No untracked kernel footprint or unresolved lease. The wire
      // handle disappears immediately; only a private charged slot remains.
      slot={it->second.address,it->second.bytes,id,std::chrono::steady_clock::now(),false};
      allocations_.erase(it);return MemoryStatus::ok;
    }
  }
  return free(id);
}
MemoryStatus MemorySession::free(std::uint64_t id){
  if(peer_quarantined_)return MemoryStatus::driver_error;
  auto i=allocations_.find(id);if(i==allocations_.end())return MemoryStatus::invalid;
  if(i->second.uncertain)return MemoryStatus::driver_error;
  if(auto rc=poll_kernels();rc!=MemoryStatus::ok)return rc;
  // Preserve synchronous free for user kernels; ordinary transfer
  // leases retain their preexisting NOT_READY contract.
  if(async_transfers_.bounded_kernel_uses(id)&&synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
  if(async_leases_.busy(id))return MemoryStatus::not_ready;
  if((ordering_uncertain_||unknown_kernel_pending())&&synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
  auto status=i->second.ordered?backend_->free_ordered(i->second.address):backend_->free(i->second.address);
  if(i->second.ordered&&status!=MemoryStatus::ok){
    i->second.uncertain=true;ordering_uncertain_=true;return MemoryStatus::driver_error;
  }
  if(status==MemoryStatus::ok){allocations_.erase(i);ledger_.release(id);}
  return status;
}
std::optional<DeviceAddress> MemorySession::resolve(std::uint64_t id,std::uint64_t offset,std::uint64_t n) const{
  auto i=allocations_.find(id);
  if(i==allocations_.end()||i->second.uncertain||offset>i->second.bytes||n>i->second.bytes-offset||offset>std::numeric_limits<DeviceAddress>::max()-i->second.address)return {};
  auto start=i->second.address+offset;
  if(n && n-1>std::numeric_limits<DeviceAddress>::max()-start)return {};
  return start;
}
MemoryStatus MemorySession::upload(std::uint64_t id,std::uint64_t offset,std::span<const std::uint8_t> b){
  auto p=resolve(id,offset,b.size());if(!p)return MemoryStatus::invalid;
  if(b.empty())return MemoryStatus::ok;
  if(!dependency_retire_)return backend_->upload(*p,b);
  if(!async_leases_.empty()||ordering_uncertain_||unknown_kernel_pending()){auto rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;}
  auto rc=backend_->upload(*p,b);if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return rc;}
  return synchronize_context();
}
MemoryStatus MemorySession::download(std::uint64_t id,std::uint64_t offset,std::span<std::uint8_t> b){
  auto p=resolve(id,offset,b.size());if(!p)return MemoryStatus::invalid;
  if(b.empty())return MemoryStatus::ok;
  if(!dependency_retire_)return backend_->download(*p,b);
  if(!async_leases_.empty()||ordering_uncertain_||unknown_kernel_pending()){auto rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;}
  auto rc=backend_->download(*p,b);if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return rc;}
  return synchronize_context();
}
MemoryStatus MemorySession::narrow_reduce(NarrowReduce op,std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t elements){
  if(!backend_||!valid_narrow_reduce(op)||!elements||elements>narrow_reduce_max_elements)return MemoryStatus::invalid;
  const auto dw=narrow_dst_width(op),sw=narrow_src_width(op);
  const auto dn=elements*dw,sn=elements*sw;
  if(d%dw||s%sw)return MemoryStatus::invalid;
  auto a=resolve(dst,d,dn),b=resolve(src,s,sn);
  if(!a||!b||*a%dw||*b%sw||(*a>=*b?*a-*b<sn:*b-*a<dn))return MemoryStatus::invalid;
  auto rc=backend_->prepare_narrow_reduce();if(rc!=MemoryStatus::ok)return rc;
  rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->narrow_reduce(op,*a,*b,static_cast<std::size_t>(elements));
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return synchronize_context();
}
MemoryStatus MemorySession::integer_average(IntegerAverage op,std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n,unsigned divisor){
  if(!backend_)return MemoryStatus::unavailable;
  if(!valid_integer_average(op)||!n||n>integer_average_max_elements)return MemoryStatus::invalid;
  const auto dw=integer_average_dst_width(op),sw=integer_average_src_width(op);
  if(d%dw||s%sw||(integer_average_phase(op)==2?(!divisor||divisor>64):divisor!=0))return MemoryStatus::invalid;
  auto a=resolve(dst,d,n*dw),b=resolve(src,s,n*sw);
  if(!a||!b||*a%dw||*b%sw||(*a<=*b?*b-*a<n*dw:*a-*b<n*sw))return MemoryStatus::invalid;
  auto rc=backend_->prepare_integer_average();if(rc!=MemoryStatus::ok)return rc;
  rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->integer_average(op,*a,*b,static_cast<std::size_t>(n),divisor);
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return synchronize_context();
}
MemoryStatus MemorySession::reduce_integer(IntegerReduce op,std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  if(!backend_)return MemoryStatus::unavailable;
  if(!valid_integer_reduce(op))return MemoryStatus::invalid;
  const auto width=integer_reduce_width(op);
  if(!n||n>reduction_max_bytes||n%width||d%width||s%width)return MemoryStatus::invalid;
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||*a%width||*b%width||(*a>=*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  auto rc=backend_->prepare_integer_reduce();if(rc!=MemoryStatus::ok)return rc;
  rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->reduce_integer(op,*a,*b,static_cast<std::size_t>(n));
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return synchronize_context();
}
MemoryStatus MemorySession::reduce_arithmetic(NativeArithmetic op,std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n,unsigned divisor){
  if(!backend_)return MemoryStatus::unavailable;
  if(!valid_native_arithmetic(op))return MemoryStatus::invalid;
  const auto width=arithmetic_width(op);const bool divide=arithmetic_divide(op);
  if(!n||n>reduction_max_bytes||n%width||d%width||
     (divide?(!divisor||divisor>arithmetic_max_divisor||src||s):(divisor||s%width)))return MemoryStatus::invalid;
  auto a=resolve(dst,d,n);if(!a||*a%width)return MemoryStatus::invalid;
  DeviceAddress source=0;
  if(!divide){auto b=resolve(src,s,n);if(!b||*b%width||(*a>=*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;source=*b;}
  auto rc=backend_->prepare_arithmetic();if(rc!=MemoryStatus::ok)return rc;
  rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->reduce_arithmetic(op,*a,source,static_cast<std::size_t>(n),divisor);
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return synchronize_context();
}
MemoryStatus MemorySession::reduce_extrema(NativeExtrema op,std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  if(!backend_)return MemoryStatus::unavailable;
  if(!valid_native_extrema(op))return MemoryStatus::invalid;
  const auto width=extrema_width(op);
  if(!n||n>reduction_max_bytes||n%width||d%width||s%width)return MemoryStatus::invalid;
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||*a%width||*b%width||(*a>=*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  auto rc=backend_->prepare_extrema();if(rc!=MemoryStatus::ok)return rc;
  rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->reduce_extrema(op,*a,*b,static_cast<std::size_t>(n));
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return synchronize_context();
}
MemoryStatus MemorySession::reduce_add_f64(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  if(!backend_)return MemoryStatus::unavailable;
  if(!n||n>reduction_max_bytes||n%8||d%8||s%8)return MemoryStatus::invalid;
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||*a%8||*b%8||(*a>=*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  auto rc=backend_->prepare_reduce_f64();if(rc!=MemoryStatus::ok)return rc;
  rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->reduce_add_f64(*a,*b,static_cast<std::size_t>(n));
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return synchronize_context();
}
MemoryStatus MemorySession::reduce_add_f32(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  if(!n||n>reduction_max_bytes||n%4||d%4||s%4)return MemoryStatus::invalid;
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||*a%4||*b%4||(*a>*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  auto rc=backend_->prepare_reduce_f32();if(rc!=MemoryStatus::ok)return rc;
  // Fixed kernel uses the private context's legacy stream. Fence external
  // work first, then positively confirm the result before returning.
  rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->reduce_add_f32(*a,*b,static_cast<std::size_t>(n));
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return rc;}
  return synchronize_context();
}
MemoryStatus MemorySession::poll_kernels(){
  if(!dependency_retire_||ordering_uncertain_||!async_transfers_.has_kernel())return MemoryStatus::ok;
  if(!backend_||peer_quarantined_)return MemoryStatus::driver_error;
  const auto streams=async_transfers_.pollable_kernel_streams();
  for(auto identity:streams){
    if(!identity.valid()||!async_transfers_.has_kernel(identity))continue;
    auto native=operation_stream(identity.id);
    if(!native){ordering_uncertain_=true;async_transfers_.mark_uncertain();return MemoryStatus::driver_error;}
    auto rc=backend_->query(SyncKind::stream,*native);
    if(rc==MemoryStatus::not_ready||rc==MemoryStatus::unavailable)continue;
    if(rc!=MemoryStatus::ok){
      ordering_uncertain_=true;async_transfers_.mark_uncertain();return MemoryStatus::driver_error;
    }
    // Owner thread serializes submission and query. A positive query
    // covers precisely the dependency snapshot at this point.
    async_transfers_.confirm_dependencies(async_transfers_.snapshot_dependencies(identity));
  }
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::collective_preflight(std::uint64_t dst,std::uint64_t src){
  if(peer_quarantined_||!backend_)return MemoryStatus::driver_error;
  if(!dependency_retire_||ordering_uncertain_||!backend_->scoped_peer_supported())return MemoryStatus::unavailable;
  if(auto rc=poll_kernels();rc!=MemoryStatus::ok)return rc;
  if(unknown_kernel_pending())return MemoryStatus::unavailable;
  auto rc=reap_uploads();if(rc!=MemoryStatus::ok)return rc==MemoryStatus::unavailable?MemoryStatus::driver_error:rc;
  rc=reap_copies();if(rc!=MemoryStatus::ok)return rc==MemoryStatus::unavailable?MemoryStatus::driver_error:rc;
  // Whole allocation leases are intentionally conservative; unrelated
  // pending fixed transfers do not force a context fence.
  if(async_leases_.busy(dst)||async_leases_.busy(src))return MemoryStatus::unavailable;
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::collective_add_f32(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  if(!n||n>reduction_max_bytes||n%4||d%4||s%4)return MemoryStatus::invalid;
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||*a%4||*b%4||(*a>*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  auto rc=collective_preflight(dst,src);
  if(rc==MemoryStatus::unavailable)return reduce_add_f32(dst,d,src,s,n);
  if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->reduce_add_f32_completed(*a,*b,static_cast<std::size_t>(n));
  if(rc==MemoryStatus::unavailable)return reduce_add_f32(dst,d,src,s,n);
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return rc;
}
MemoryStatus MemorySession::reduce_add_f32_async(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n,std::uint64_t stream,std::uint64_t* receipt){
  if(receipt)*receipt=0;
  if(!dependency_retire_||!backend_)return MemoryStatus::unavailable;
  // Explicit streams only. Caller orders dependencies using stream/event
  // semantics; this is not a synchronous or automatic hazard-tracking API.
  if(!stream||!n||n>reduction_max_bytes||n%4||d%4||s%4)return MemoryStatus::invalid;
  auto a=resolve(dst,d,n),b=resolve(src,s,n),native=sync_object(SyncKind::stream,stream);
  if(!a||!b||!native||*a%4||*b%4||(*a>*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  if(ordering_uncertain_)return MemoryStatus::unavailable;
  auto rc=reap_uploads();if(rc!=MemoryStatus::ok)return rc;
  rc=reap_copies();if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->prepare_reduce_f32();if(rc!=MemoryStatus::ok)return rc;
  const auto identity_stream=stream_identity(stream);
  auto plan=async_transfers_.prepare_command(identity_stream);if(!plan)return MemoryStatus::limit;
  TransferCompletion::Resources resources;
  auto identity=[](std::uint64_t id,std::uint64_t)->std::optional<std::uint64_t>{return id;};
  resources.source=async_leases_.acquire(src,1,identity);
  resources.destination=async_leases_.acquire(dst,1,identity);
  if(!resources.source||!resources.destination)return MemoryStatus::limit;
  auto ticket=async_transfers_.reserve(identity_stream,std::move(resources));
  if(!ticket)return MemoryStatus::limit;
  rc=backend_->reduce_add_f32_tracked(*a,*b,static_cast<std::size_t>(n),*native,ticket->value);
  if(rc==MemoryStatus::ok){
    async_transfers_.submitted(*ticket);async_transfers_.publish_command(identity_stream,*plan);publish_receipt(*ticket,receipt);
  }else if(rc==MemoryStatus::unavailable||rc==MemoryStatus::limit||rc==MemoryStatus::invalid)async_transfers_.cancel_unsubmitted(*ticket);
  else{async_transfers_.uncertain(*ticket);ordering_uncertain_=true;}
  return rc;
}
// All asynchronous fixed copies/reductions own allocation leases.
// With arbitrary loaded modules we cannot prove their access footprint.
// A download lease may conservatively force a fence even after DMA;
// never infer completion from the absence of a private backend event.
MemoryStatus MemorySession::peer_preflight(std::uint64_t handle){
  if(!dependency_retire_||!backend_->scoped_peer_supported()||ordering_uncertain_)
    return synchronize_context();
  if(auto rc=poll_kernels();rc!=MemoryStatus::ok)return rc;
  if(unknown_kernel_pending())return synchronize_context();
  auto rc=reap_uploads();if(rc!=MemoryStatus::ok)return rc;
  rc=reap_copies();if(rc!=MemoryStatus::ok)return rc;
  return async_leases_.busy(handle)?synchronize_context():MemoryStatus::ok;
}
MemoryStatus MemorySession::peer_upload(std::uint64_t h,std::uint64_t o,std::span<const std::uint8_t> b){
  if(peer_quarantined_||!backend_)return MemoryStatus::driver_error;
  auto dst=resolve(h,o,b.size());if(!dst)return MemoryStatus::invalid;
  if(b.empty())return MemoryStatus::ok;
  auto rc=peer_preflight(h);if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->peer_upload_completed(*dst,b);
  if(rc==MemoryStatus::unavailable){
    // A legacy/default-stream copy needs its original ordering fences.
    rc=synchronize_context();
    if(rc==MemoryStatus::ok)rc=backend_->upload(*dst,b);
    if(rc==MemoryStatus::ok)rc=synchronize_context();
  }
  if(rc!=MemoryStatus::ok&&rc!=MemoryStatus::unavailable&&rc!=MemoryStatus::limit)ordering_uncertain_=true;
  return rc;
}
MemoryStatus MemorySession::peer_download(std::uint64_t h,std::uint64_t o,std::span<std::uint8_t> b){
  if(peer_quarantined_||!backend_)return MemoryStatus::driver_error;
  auto src=resolve(h,o,b.size());if(!src)return MemoryStatus::invalid;
  if(b.empty())return MemoryStatus::ok;
  auto rc=peer_preflight(h);if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->peer_download_completed(*src,b);
  if(rc==MemoryStatus::unavailable){
    rc=synchronize_context();
    if(rc==MemoryStatus::ok)rc=backend_->download(*src,b);
    if(rc==MemoryStatus::ok)rc=synchronize_context();
  }
  if(rc!=MemoryStatus::ok&&rc!=MemoryStatus::unavailable&&rc!=MemoryStatus::limit)ordering_uncertain_=true;
  return rc;
}
MemoryStatus MemorySession::peer_download_to(std::uint64_t h,std::uint64_t o,std::size_t n,const PeerDownloadSink& sink){
  if(peer_quarantined_||!backend_)return MemoryStatus::driver_error;
  auto src=resolve(h,o,n);if(!src||!n||n>1024*1024||!sink)return MemoryStatus::invalid;
  auto rc=peer_preflight(h);if(rc!=MemoryStatus::ok)return rc;
  std::size_t delivered=0;
  // Enforce the backend callback contract even on an unsupported result.
  bool refused=false;
  auto consume=[&](std::span<const std::uint8_t> bytes){
    if(refused||bytes.empty()||bytes.size()>n-delivered){refused=true;return false;}
    delivered+=bytes.size();
    try{if(sink(bytes))return true;}catch(...){}
    refused=true;return false;
  };
  rc=backend_->peer_download_pipeline(*src,n,consume);
  if(rc==MemoryStatus::unavailable&&!delivered&&!refused){
    std::vector<std::uint8_t> data(n);
    rc=peer_download(h,o,data);
    if(rc!=MemoryStatus::ok)return rc;
    return consume(data)?MemoryStatus::ok:MemoryStatus::driver_error;
  }
  if(rc!=MemoryStatus::ok||refused||delivered!=n){
    ordering_uncertain_=true;return MemoryStatus::driver_error;
  }
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::reclaim_receive_pressure(std::uint64_t n){
  if(!ledger_.object_available()||n>ledger_.byte_limit()-ledger_.used_bytes()){
    auto rc=reclaim_collective_cache();if(rc!=MemoryStatus::ok)return rc;
  }
  if(rx_charge_&&(!ledger_.object_available()||n>ledger_.byte_limit()-ledger_.used_bytes()))
    return reclaim_receive_scratch();
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::reclaim_receive_scratch(){
  if(!rx_charge_)return MemoryStatus::ok;
  if(peer_quarantined_||rx_uncertain_||!rx_scratch_)return MemoryStatus::driver_error;
  if(backend_->free(rx_scratch_)!=MemoryStatus::ok){rx_uncertain_=true;ordering_uncertain_=true;return MemoryStatus::driver_error;}
  ledger_.release(rx_charge_);rx_slots.fetch_sub(1);
  rx_charge_=rx_capacity_=rx_scratch_=0;rx_idle_since_={};
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::ensure_receive_scratch(std::size_t n){
  if(rx_uncertain_)return MemoryStatus::driver_error;
  if(rx_scratch_&&rx_capacity_>=n){rx_idle_since_={};return MemoryStatus::ok;}
  if(reclaim_receive_scratch()!=MemoryStatus::ok)return MemoryStatus::driver_error;
  auto id=ledger_.reserve(n);if(!id)return MemoryStatus::unavailable;
  if(!acquire_rx_slot()){ledger_.release(*id);return MemoryStatus::unavailable;}
  rx_charge_=*id;rx_capacity_=n;
  auto rc=backend_->allocate(n,rx_scratch_);
  if(rc==MemoryStatus::ok&&rx_scratch_&&n-1<=std::numeric_limits<DeviceAddress>::max()-rx_scratch_)return rc;
  if(rx_scratch_){rx_uncertain_=true;ordering_uncertain_=true;return MemoryStatus::driver_error;}
  ledger_.release(rx_charge_);rx_slots.fetch_sub(1);rx_charge_=rx_capacity_=0;
  return rc==MemoryStatus::limit||rc==MemoryStatus::unavailable?MemoryStatus::unavailable:MemoryStatus::driver_error;
}
MemoryStatus MemorySession::peer_receive_transaction(std::uint64_t h,std::uint64_t o,std::size_t n,std::size_t chunk,const PeerChunkSource& source){
  if(peer_quarantined_||!backend_)return MemoryStatus::driver_error;
  auto dst=resolve(h,o,n);
  if(!dst||!n||n>1024*1024||!chunk||chunk>n||!source)return MemoryStatus::invalid;
  if(!dependency_retire_||!backend_->scoped_peer_supported()||!modules_.empty()||ordering_uncertain_)
    return MemoryStatus::unavailable;
  auto rc=peer_preflight(h);if(rc!=MemoryStatus::ok)return rc;
  // Reserve/cache private capacity before consuming network bytes.
  rc=ensure_receive_scratch(n);if(rc!=MemoryStatus::ok)return rc;
  const auto base=rx_scratch_;
  bool started=false,uncertain=false;
  auto finish=[&](MemoryStatus status){
    if(uncertain){rx_uncertain_=true;ordering_uncertain_=true;return MemoryStatus::driver_error;}
    // Discard on failed transaction; never retain a partially received
    // record as a warm cache. Successful publication retains capacity.
    if(status!=MemoryStatus::ok)return reclaim_receive_scratch()==MemoryStatus::ok?status:MemoryStatus::driver_error;
    rx_idle_since_=std::chrono::steady_clock::now();return status;
  };
  try{
    std::vector<std::uint8_t> plain(chunk);
    for(std::size_t pos=0;pos<n;){
      auto bytes=std::span(plain).first(std::min(chunk,n-pos));
      // A positive producer result proves completion AND authentication.
      // No backend call is active here; an owner-only source may submit
      // fixed tracked work on distinct user allocations. It must not
      // reclaim scratch, touch the destination, or enter another transaction.
      started=true;
      if(!source(bytes))return finish(MemoryStatus::driver_error);
      uncertain=true;
      rc=backend_->peer_upload_completed(base+pos,bytes);
      if(rc==MemoryStatus::unavailable){
        // The completed helper guarantees no submission on unavailable.
        // No network retry: consume into the same private scratch.
        rc=backend_->upload(base+pos,bytes);
        if(rc==MemoryStatus::ok)rc=synchronize_context();
      }
      if(rc!=MemoryStatus::ok)return finish(MemoryStatus::driver_error);
      uncertain=false;pos+=bytes.size();
    }
    // Only here may any user-visible destination bytes change.
    uncertain=true;
    rc=copy_peer_scratch(*dst,base,n);
    if(rc!=MemoryStatus::ok)return finish(MemoryStatus::driver_error);
    uncertain=false;
    return finish(MemoryStatus::ok);
  }catch(...){
    // An exception before submission can release private scratch;
    // uncertain device work must retain it until owner teardown.
    return finish(started?MemoryStatus::driver_error:MemoryStatus::unavailable);
  }
}
MemoryStatus MemorySession::copy_peer_scratch(DeviceAddress dst,DeviceAddress src,std::size_t n){
  auto rc=backend_->peer_copy_completed(dst,src,n);
  if(rc!=MemoryStatus::unavailable)return rc;
  // Old drivers/backends still use the previous positively fenced copy.
  rc=backend_->copy(dst,src,n);
  return rc==MemoryStatus::ok?synchronize_context():rc;
}
MemoryStatus MemorySession::gdr_prepare(std::uint64_t h,std::uint64_t o,std::uint64_t n,bool receive,GdrRegion& r,bool authenticated){
  auto user=resolve(h,o,n);
  if(!user||!n||n>gdr_scratch_bytes/2||r.address||r.fd>=0||r.uncertain)return MemoryStatus::invalid;
  if(!gdr_supported())return MemoryStatus::unavailable;
  if(authenticated){auto rc=backend_->prepare_gdr_aead();if(rc!=MemoryStatus::ok)return rc;}
  if(gdr_charge_&&!gdr_idle_.address)return MemoryStatus::limit;
  auto rc=peer_preflight(h);if(rc!=MemoryStatus::ok)return rc;
  if(gdr_idle_.address){
    // New transfer uses its own token; only local allocation/FD are reused.
    auto token=r.token;r=std::exchange(gdr_idle_,GdrRegion{});r.token=token;gdr_idle_since_={};
  }else{
    if(reclaim_receive_pressure(gdr_scratch_bytes)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    auto charge=ledger_.reserve(gdr_scratch_bytes);if(!charge)return MemoryStatus::limit;
    if(!acquire_gdr_slot()){ledger_.release(*charge);return MemoryStatus::limit;}
    gdr_charge_=*charge;
    rc=backend_->gdr_allocate(r);
    if(rc!=MemoryStatus::ok){
      if(!r.uncertain&&!r.address&&r.fd<0){ledger_.release(std::exchange(gdr_charge_,0));gdr_slots.fetch_sub(1);}
      else{r.uncertain=true;ordering_uncertain_=true;}
      return rc;
    }
    if(!r.address||r.fd<0||r.capacity!=gdr_scratch_bytes){r.uncertain=true;ordering_uncertain_=true;return MemoryStatus::driver_error;}
  }
  gdr_active_address_=r.address;gdr_active_fd_=r.fd;
  return gdr_refill(h,o,n,receive,r,authenticated);
}
MemoryStatus MemorySession::gdr_refill(std::uint64_t h,std::uint64_t o,std::uint64_t n,bool receive,GdrRegion& r,bool authenticated){
  auto user=resolve(h,o,n);
  if(!gdr_charge_||!user||!n||n>gdr_scratch_bytes/2||n>r.capacity||r.uncertain||!r.address||r.address!=gdr_active_address_||r.fd!=gdr_active_fd_)return MemoryStatus::invalid;
  if(!gdr_supported())return MemoryStatus::unavailable;
  auto rc=peer_preflight(h);
  if(rc!=MemoryStatus::ok){r.uncertain=true;ordering_uncertain_=true;return rc;}
  gdr_authenticated_=authenticated;gdr_receive_=receive;gdr_sealed_=false;gdr_record_bytes_=n;
  if(authenticated){
    rc=backend_->validate_gdr_aead(r.address,r.capacity);
    if(rc!=MemoryStatus::ok){if(rc==MemoryStatus::driver_error){r.uncertain=true;ordering_uncertain_=true;}return rc;}
  }
  if(!receive){
    rc=copy_peer_scratch(r.address,*user,static_cast<std::size_t>(n));
    if(rc!=MemoryStatus::ok){r.uncertain=true;ordering_uncertain_=true;}
  }
  return rc;
}
MemoryStatus MemorySession::gdr_seal(std::uint64_t n,GdrRegion& r,std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad){
  if(!gdr_charge_||!gdr_authenticated_||gdr_receive_||gdr_sealed_||!n||n!=gdr_record_bytes_||n>gdr_scratch_bytes/2||r.uncertain||
     r.address!=gdr_active_address_||r.fd!=gdr_active_fd_||key.size()!=32||aad.size()!=40)return MemoryStatus::invalid;
  auto rc=backend_->gdr_aead(r.address,r.capacity,static_cast<std::size_t>(n),key,aad,true);
  if(rc==MemoryStatus::ok)gdr_sealed_=true;
  else if(rc==MemoryStatus::driver_error){r.uncertain=true;ordering_uncertain_=true;}
  return rc;
}
MemoryStatus MemorySession::gdr_commit(std::uint64_t h,std::uint64_t o,std::uint64_t n,GdrRegion& r,std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad){
  auto dst=resolve(h,o,n);
  if(!gdr_charge_||!dst||!n||n>gdr_scratch_bytes/2||n>r.capacity||r.uncertain||!r.address||r.address!=gdr_active_address_||r.fd!=gdr_active_fd_)return MemoryStatus::invalid;
  if(gdr_authenticated_?(!gdr_receive_||gdr_sealed_||n!=gdr_record_bytes_||key.size()!=32||aad.size()!=40):(!key.empty()||!aad.empty()))return MemoryStatus::invalid;
  auto rc=backend_->gdr_flush();
  if(rc==MemoryStatus::ok&&gdr_authenticated_){
    rc=backend_->gdr_aead(r.address,r.capacity,static_cast<std::size_t>(n),key,aad,false);
    if(rc==MemoryStatus::invalid){gdr_sealed_=true;return rc;} // consume failed record, never publish
    if(rc==MemoryStatus::ok)gdr_sealed_=true;
  }
  if(rc==MemoryStatus::ok)rc=copy_peer_scratch(*dst,r.address,static_cast<std::size_t>(n));
  if(rc!=MemoryStatus::ok){r.uncertain=true;ordering_uncertain_=true;}
  return rc;
}
MemoryStatus MemorySession::gdr_release(GdrRegion& r){
  if(peer_quarantined_){r.uncertain=true;return MemoryStatus::driver_error;}
  if(!gdr_charge_)return r.uncertain?MemoryStatus::driver_error:MemoryStatus::ok;
  if(r.uncertain||!r.address){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  if(r.address!=gdr_active_address_||r.fd!=gdr_active_fd_)return MemoryStatus::invalid;
  auto rc=backend_->gdr_release(r);
  if(rc==MemoryStatus::ok){ledger_.release(std::exchange(gdr_charge_,0));gdr_slots.fetch_sub(1);gdr_active_address_=0;gdr_active_fd_=-1;}
  else{r.uncertain=true;ordering_uncertain_=true;}
  return rc;
}
MemoryStatus MemorySession::gdr_recycle(GdrRegion& r){
  if(!gdr_charge_||gdr_idle_.address||r.uncertain||!r.address||r.address!=gdr_active_address_||r.fd!=gdr_active_fd_)return MemoryStatus::invalid;
  // Caller has destroyed the RDMA record and confirmed GPU copy completion.
  r.token={};gdr_idle_=std::exchange(r,GdrRegion{});gdr_idle_since_=std::chrono::steady_clock::now();
  gdr_active_address_=0;gdr_active_fd_=-1;
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::reclaim_gdr_idle(){
  if(!gdr_idle_.address)return MemoryStatus::ok;
  auto r=std::exchange(gdr_idle_,GdrRegion{});gdr_idle_since_={};
  gdr_active_address_=r.address;gdr_active_fd_=r.fd;
  return gdr_release(r);
}
bool MemorySession::ipc_scratch_available()const noexcept{
  return ipc_supported()&&ledger_.object_available()&&
    ipc_scratch_bytes<=ledger_.byte_limit()-ledger_.used_bytes()&&
    ipc_scratch_usage().charged_bytes<ipc_process_limit_bytes;
}
MemoryStatus MemorySession::reserve_ipc_import(){
  if(ipc_import_charge_)return MemoryStatus::not_ready;
  if(!ipc_supported())return MemoryStatus::unavailable;
  if(reclaim_receive_pressure(ipc_scratch_bytes)!=MemoryStatus::ok)return MemoryStatus::driver_error;
  auto id=ledger_.reserve(ipc_scratch_bytes);if(!id)return MemoryStatus::limit;
  if(!acquire_ipc_slot()){ledger_.release(*id);return MemoryStatus::limit;}
  ipc_import_charge_=*id;ipc_import_started_=false;
  return MemoryStatus::ok;
}
void MemorySession::cancel_ipc_import() noexcept{
  if(!ipc_import_charge_||ipc_import_started_)return;
  ledger_.release(std::exchange(ipc_import_charge_,0));release_ipc_slot();
}
void MemorySession::release_ipc_charge(std::uint64_t charge) noexcept{
  if(!charge||charge!=ipc_export_charge_)return;
  ledger_.release(std::exchange(ipc_export_charge_,0));release_ipc_slot();
}
MemoryStatus MemorySession::ipc_export(std::uint64_t h,std::uint64_t o,std::uint64_t n,int& fd,std::uint64_t& charge){
  fd=-1;charge=0;auto src=resolve(h,o,n);
  if(!src||!n||n>ipc_scratch_bytes/2)return MemoryStatus::invalid;
  if(!ipc_supported())return MemoryStatus::unavailable;
  if(ipc_export_charge_)return MemoryStatus::limit;
  if(reclaim_receive_pressure(ipc_scratch_bytes)!=MemoryStatus::ok)return MemoryStatus::driver_error;
  auto id=ledger_.reserve(ipc_scratch_bytes);if(!id)return MemoryStatus::limit;
  if(!acquire_ipc_slot()){ledger_.release(*id);return MemoryStatus::limit;}
  ipc_export_charge_=*id;
  auto rc=peer_preflight(h);
  if(rc!=MemoryStatus::ok){release_ipc_charge(*id);return rc;}
  rc=backend_->ipc_export(*src,static_cast<std::size_t>(n),fd);
  if(rc==MemoryStatus::ok){charge=*id;return rc;}
  if(rc==MemoryStatus::unavailable||rc==MemoryStatus::limit)release_ipc_charge(*id);
  else{
    ipc_export_charge_=0;quarantine_ipc_slot();ordering_uncertain_=true;
  }
  return rc;
}
MemoryStatus MemorySession::ipc_import(std::uint64_t h,std::uint64_t o,std::uint64_t n,int fd){
  auto dst=resolve(h,o,n);
  if(!dst||!n||n>ipc_scratch_bytes/2||fd<0){cancel_ipc_import();return MemoryStatus::invalid;}
  if(!ipc_supported()){cancel_ipc_import();return MemoryStatus::unavailable;}
  if(ipc_import_started_)return MemoryStatus::not_ready;
  if(!ipc_import_charge_){auto rc=reserve_ipc_import();if(rc!=MemoryStatus::ok)return rc;}
  auto rc=peer_preflight(h);
  if(rc!=MemoryStatus::ok){cancel_ipc_import();return rc;}
  ipc_import_started_=true;
  rc=backend_->ipc_import(*dst,static_cast<std::size_t>(n),fd);
  ipc_import_started_=false;
  if(rc==MemoryStatus::ok||rc==MemoryStatus::unavailable||rc==MemoryStatus::limit)cancel_ipc_import();
  else{
    ipc_import_charge_=0;quarantine_ipc_slot();ordering_uncertain_=true;
  }
  return rc;
}
MemoryStatus MemorySession::prepare_peer_source(std::uint64_t handle){
  if(peer_quarantined_||!backend_)return MemoryStatus::driver_error;
  if(!allocations_.contains(handle))return MemoryStatus::invalid;
  if(!backend_->native_peer_stream_supported()||native_peer_quarantined.load(std::memory_order_acquire))
    return synchronize_context();
  return peer_preflight(handle);
}
void MemorySession::quarantine_native_peer(MemorySession& source)noexcept{
  // Source is blocked under the local ticket mutex. Its owner reads
  // these flags only after reacquiring that mutex and observing done.
  native_peer_quarantined.store(true,std::memory_order_release);
  peer_quarantined_=source.peer_quarantined_=true;
  ordering_uncertain_=source.ordering_uncertain_=true;
}
MemoryStatus MemorySession::copy_peer_from(MemorySession& source,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,bool* scoped){
  if(scoped)*scoped=false;
  if(peer_quarantined_||source.peer_quarantined_)return MemoryStatus::driver_error;
  if(this==&source||!backend_||!source.backend_||!bytes||bytes>std::numeric_limits<std::size_t>::max())return MemoryStatus::invalid;
  auto a=resolve(dst,doff,bytes),b=source.resolve(src,soff,bytes);
  if(!a||!b)return MemoryStatus::invalid;
  if(native_peer_quarantined.load(std::memory_order_acquire))return MemoryStatus::unavailable;
  const bool dst_ordered=allocations_.at(dst).ordered,src_ordered=source.allocations_.at(src).ordered;
  if(dst_ordered||src_ordered){
    // Never send a pool pointer through the unchecked legacy native
    // path. Both contexts remain pinned by the local ticket mutex.
    if(!backend_->native_peer_stream_supported()||!source.backend_->native_peer_stream_supported())return MemoryStatus::unavailable;
    auto access=backend_->authorize_ordered_peer(*source.backend_,dst_ordered,src_ordered);
    if(access!=MemoryStatus::ok)return access;
  }
  if(backend_->native_peer_stream_supported()&&source.backend_->native_peer_stream_supported()){
    auto rc=peer_preflight(dst);if(rc!=MemoryStatus::ok)return MemoryStatus::driver_error;
    MemoryStatus status;
    try{status=backend_->copy_peer_completed(*source.backend_,*a,*b,static_cast<std::size_t>(bytes));}
    catch(...){quarantine_native_peer(source);return MemoryStatus::driver_error;}
    if(status==MemoryStatus::ok){if(scoped)*scoped=true;return status;}
    if(status!=MemoryStatus::unavailable){quarantine_native_peer(source);return MemoryStatus::driver_error;}
    // A definite unsupported reply may use host staging. Do not
    // issue a second native copy after an ambiguous submission.
    return status;
  }
  auto status=synchronize_context();if(status!=MemoryStatus::ok)return MemoryStatus::driver_error;
  try{status=backend_->copy_peer_from(*source.backend_,*a,*b,static_cast<std::size_t>(bytes));}
  catch(...){quarantine_native_peer(source);return MemoryStatus::driver_error;}
  if(status==MemoryStatus::unavailable)return status;
  if(status!=MemoryStatus::ok||synchronize_context()!=MemoryStatus::ok){
    quarantine_native_peer(source);return MemoryStatus::driver_error;
  }
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::copy(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||n>std::numeric_limits<std::size_t>::max())return MemoryStatus::invalid;
  if(!n||*a==*b)return MemoryStatus::ok;
  if((*a>*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  if(!dependency_retire_)return backend_->copy(*a,*b,static_cast<std::size_t>(n));
  if(!async_leases_.empty()||ordering_uncertain_||unknown_kernel_pending()){auto rc=synchronize_context();if(rc!=MemoryStatus::ok)return rc;}
  auto rc=backend_->copy(*a,*b,static_cast<std::size_t>(n));if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return rc;}
  return synchronize_context();
}
MemoryStatus MemorySession::collective_upload(std::uint64_t h,std::uint64_t o,std::span<const std::uint8_t> b){
  auto dst=resolve(h,o,b.size());if(!dst)return MemoryStatus::invalid;
  if(b.empty())return MemoryStatus::ok;
  auto rc=collective_preflight(h,h);
  if(rc==MemoryStatus::unavailable)return upload(h,o,b);
  if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->peer_upload_completed(*dst,b);
  if(rc==MemoryStatus::unavailable)return upload(h,o,b);
  if(rc==MemoryStatus::limit)return rc; // definite refusal, no DMA
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return rc;
}
MemoryStatus MemorySession::collective_download(std::uint64_t h,std::uint64_t o,std::span<std::uint8_t> b){
  auto src=resolve(h,o,b.size());if(!src)return MemoryStatus::invalid;
  if(b.empty())return MemoryStatus::ok;
  auto rc=collective_preflight(h,h);
  if(rc==MemoryStatus::unavailable)return download(h,o,b);
  if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->peer_download_completed(*src,b);
  if(rc==MemoryStatus::unavailable)return download(h,o,b);
  if(rc==MemoryStatus::limit)return rc; // definite refusal, no DMA
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return rc;
}
MemoryStatus MemorySession::collective_copy(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||n>std::numeric_limits<std::size_t>::max())return MemoryStatus::invalid;
  if(!n||*a==*b)return MemoryStatus::ok;
  if((*a>*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  auto rc=collective_preflight(dst,src);
  if(rc==MemoryStatus::unavailable)return copy(dst,d,src,s,n);
  if(rc!=MemoryStatus::ok)return rc;
  rc=backend_->peer_copy_completed(*a,*b,static_cast<std::size_t>(n));
  if(rc==MemoryStatus::unavailable)return copy(dst,d,src,s,n);
  if(rc!=MemoryStatus::ok){ordering_uncertain_=true;return MemoryStatus::driver_error;}
  return rc;
}
AllocationResult MemorySession::download_async(std::uint64_t id,std::uint64_t offset,std::uint64_t n,std::uint64_t stream){
  auto src=resolve(id,offset,n),native=operation_stream(stream);
  if(!src||!native||!n||n>1024*1024)return {MemoryStatus::invalid};
  if(next_download_==std::numeric_limits<std::uint64_t>::max())return {MemoryStatus::limit};
  auto plan=async_transfers_.prepare_command(stream_identity(stream));if(!plan)return {MemoryStatus::limit};
  for(auto& slot:downloads_)if(!slot.id){
    auto identity=[](std::uint64_t handle,std::uint64_t)->std::optional<std::uint64_t>{return handle;};
    auto lease=async_leases_.acquire(id,1,identity);
    if(!lease)return {MemoryStatus::limit};
    slot={next_download_++,n,stream,std::move(lease)};
    auto result=backend_->download_async(*src,static_cast<std::size_t>(n),*native,slot.id);
    if(result==MemoryStatus::ok){async_transfers_.publish_command(stream_identity(stream),*plan);return {result,slot.id};}
    if(result==MemoryStatus::limit||result==MemoryStatus::unavailable||result==MemoryStatus::invalid)slot=Download{};
    else ordering_uncertain_=true;
    // Uncertain submission retains the slot and lease until reset or teardown.
    return {result};
  }
  return {MemoryStatus::limit};
}
MemoryStatus MemorySession::collect_download(std::uint64_t ticket,std::span<std::uint8_t> out){
  for(auto& slot:downloads_)if(slot.id&&slot.id==ticket){
    if(out.size()!=slot.bytes)return MemoryStatus::invalid;
    auto result=backend_->collect_download(ticket,out);
    if(result==MemoryStatus::ok)slot=Download{};
    return result;
  }
  return MemoryStatus::invalid;
}
MemoryStatus MemorySession::cancel_staging_wait() noexcept{
  if(!backend_)return MemoryStatus::unavailable;
  backend_->cancel_staging_wait();return MemoryStatus::ok;
}
MemoryStatus MemorySession::reserve_staging(bool download,std::uint64_t count){
  if(!count||count>8)return MemoryStatus::invalid;
  TransferCredits credits{};
  auto rc=transfer_credits(credits);if(rc!=MemoryStatus::ok){if(backend_)backend_->cancel_staging_wait();return rc;}
  // Shared-budget credits are advisory; retain the local ledger bound.
  std::uint64_t free_downloads=0;for(const auto& slot:downloads_)if(!slot.id)++free_downloads;
  if(count>(download?free_downloads:async_transfers_.available())){
    backend_->cancel_staging_wait();return MemoryStatus::limit;
  }
  return backend_->reserve_staging(download,count);
}
MemoryStatus MemorySession::begin_staging_wave(bool download,std::uint64_t count){
  if(!count||count>8)return MemoryStatus::invalid;
  TransferCredits credits{};
  auto rc=transfer_credits(credits);
  if(rc!=MemoryStatus::ok){if(backend_)backend_->cancel_staging_wait();return rc;}
  std::uint64_t free_downloads=0;for(const auto& slot:downloads_)if(!slot.id)++free_downloads;
  if(count>(download?free_downloads:async_transfers_.available())){
    backend_->cancel_staging_wait();return MemoryStatus::limit;
  }
  // Observed credits are advisory. The backend performs actual atomic
  // admission against its session and process-wide pinned budgets.
  return backend_->begin_staging_wave(download,count);
}
MemoryStatus MemorySession::reap_uploads(){
  if(!backend_)return MemoryStatus::unavailable;
  std::array<std::uint64_t,8> ids{};
  auto rc=backend_->reap_uploads(ids);
  // Consume positively confirmed prefix even if a later slot query failed.
  // Tickets are monotonic and never reused, so old fence-retired IDs are safe.
  for(auto id:ids)if(id)async_transfers_.confirm(TransferCompletion::Ticket{id});
  if(rc!=MemoryStatus::ok)ordering_uncertain_=true;
  return rc;
}
MemoryStatus MemorySession::reap_copies(){
  if(!backend_)return MemoryStatus::unavailable;
  std::array<std::uint64_t,32> ids{};
  auto rc=backend_->reap_copies(ids);
  for(auto id:ids)if(id)async_transfers_.confirm(TransferCompletion::Ticket{id});
  if(rc!=MemoryStatus::ok)ordering_uncertain_=true;
  return rc;
}
MemoryStatus MemorySession::transfer_credits(TransferCredits& out){
  out={};
  if(!backend_)return MemoryStatus::unavailable;
  if(ordering_uncertain_)return MemoryStatus::unavailable;
  auto reaped=reap_uploads();if(reaped!=MemoryStatus::ok)return reaped;
  reaped=reap_copies();if(reaped!=MemoryStatus::ok)return reaped;
  TransferCredits observed{};
  auto rc=backend_->transfer_credits(observed);if(rc!=MemoryStatus::ok)return rc;
  std::uint64_t free_downloads=0;for(const auto& slot:downloads_)if(!slot.id)++free_downloads;
  out.upload=std::min<std::uint64_t>({observed.upload,async_transfers_.available(),8});
  out.download=std::min<std::uint64_t>({observed.download,free_downloads,8});
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::query_transfers(std::span<const std::uint64_t> ids,std::span<MemoryStatus> out){
  std::fill(out.begin(),out.end(),MemoryStatus::invalid);
  if(ids.empty()||ids.size()>transfer_query_batch_limit||ids.size()!=out.size())return MemoryStatus::invalid;
  if(!backend_)return MemoryStatus::unavailable;
  bool pending=false;
  for(auto id:ids){
    if(!id||completion_receipts_[id%completion_receipts_.size()]!=id)continue;
    pending=pending||async_transfers_.pending(TransferCompletion::Ticket{id});
  }
  // Reap once per batch, not once per receipt. On any backend error, return
  // no per-receipt evidence; already confirmed server retirements stay valid.
  if(pending){
    auto rc=reap_uploads();if(rc!=MemoryStatus::ok)return rc;
    rc=reap_copies();if(rc!=MemoryStatus::ok)return rc;
  }
  for(std::size_t i=0;i<ids.size();++i){
    auto id=ids[i];
    if(id&&completion_receipts_[id%completion_receipts_.size()]==id)
      out[i]=async_transfers_.pending(TransferCompletion::Ticket{id})?MemoryStatus::not_ready:MemoryStatus::ok;
  }
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::query_transfer(std::uint64_t receipt){
  MemoryStatus result=MemoryStatus::invalid;
  auto rc=query_transfers(std::span<const std::uint64_t>(&receipt,1),std::span<MemoryStatus>(&result,1));
  return rc==MemoryStatus::ok?result:rc;
}
MemoryStatus MemorySession::upload_async(std::uint64_t id,std::uint64_t offset,std::span<const std::uint8_t> data,std::uint64_t stream,std::uint64_t* receipt){
  if(receipt)*receipt=0;
  auto dst=resolve(id,offset,data.size()),native=operation_stream(stream);
  if(!dst||!native||data.empty()||data.size()>1024*1024)return MemoryStatus::invalid;
  auto reaped=reap_uploads();if(reaped!=MemoryStatus::ok)return reaped;
  reaped=reap_copies();if(reaped!=MemoryStatus::ok)return reaped;
  auto plan=async_transfers_.prepare_command(stream_identity(stream));if(!plan)return MemoryStatus::limit;
  TransferCompletion::Resources resources;
  auto identity=[](std::uint64_t h,std::uint64_t)->std::optional<std::uint64_t>{return h;};
  resources.destination=async_leases_.acquire(id,1,identity);
  if(!resources.destination)return MemoryStatus::limit;
  auto ticket=async_transfers_.reserve(stream_identity(stream),std::move(resources));
  if(!ticket)return MemoryStatus::limit;
  auto result=backend_->upload_tracked(*dst,data,*native,ticket->value);
  if(result==MemoryStatus::ok){async_transfers_.submitted(*ticket);async_transfers_.publish_command(stream_identity(stream),*plan);publish_receipt(*ticket,receipt);}
  else if(result==MemoryStatus::unavailable||result==MemoryStatus::limit||result==MemoryStatus::invalid)async_transfers_.cancel_unsubmitted(*ticket);
  else{async_transfers_.uncertain(*ticket);ordering_uncertain_=true;}
  return result;
}
MemoryStatus MemorySession::copy_async(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n,std::uint64_t stream,std::uint64_t* receipt){
  if(receipt)*receipt=0;
  auto a=resolve(dst,d,n),b=resolve(src,s,n),native=operation_stream(stream);
  if(!a||!b||!native||n>std::numeric_limits<std::size_t>::max())return MemoryStatus::invalid;
  if(!n||*a==*b)return MemoryStatus::ok;
  if((*a>*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  auto reaped=reap_uploads();if(reaped!=MemoryStatus::ok)return reaped;
  reaped=reap_copies();if(reaped!=MemoryStatus::ok)return reaped;
  auto plan=async_transfers_.prepare_command(stream_identity(stream));if(!plan)return MemoryStatus::limit;
  TransferCompletion::Resources resources;
  // Both wire allocation handles were range-checked above. Use those handles
  // as the ledger identities, independent of potentially reused native VAs.
  auto identity=[](std::uint64_t id,std::uint64_t)->std::optional<std::uint64_t>{return id;};
  resources.source=async_leases_.acquire(src,1,identity);
  resources.destination=async_leases_.acquire(dst,1,identity);
  if(!resources.source||!resources.destination)return MemoryStatus::limit;
  auto ticket=async_transfers_.reserve(stream_identity(stream),std::move(resources));
  if(!ticket)return MemoryStatus::limit;
  auto result=backend_->copy_tracked(*a,*b,static_cast<std::size_t>(n),*native,ticket->value);
  if(result==MemoryStatus::ok){async_transfers_.submitted(*ticket);async_transfers_.publish_command(stream_identity(stream),*plan);publish_receipt(*ticket,receipt);}
  else if(result==MemoryStatus::unavailable||result==MemoryStatus::limit||result==MemoryStatus::invalid)async_transfers_.cancel_unsubmitted(*ticket);
  else{async_transfers_.uncertain(*ticket);ordering_uncertain_=true;}
  return result;
}
AllocationResult MemorySession::create_sync(SyncKind kind){
  if(!backend_)return {MemoryStatus::unavailable};
  if(reclaim_receive_pressure(0)!=MemoryStatus::ok)return {MemoryStatus::driver_error};
  auto id=ledger_.reserve_object();if(!id)return {MemoryStatus::limit};
  try{sync_.emplace(*id,SyncObject{kind,0});}catch(...){ledger_.release(*id);throw;}
  auto& object=sync_.at(*id);
  auto status=backend_->create_sync(kind,object.native);
  if(status!=MemoryStatus::ok||!object.native){
    if(object.native)backend_->destroy_sync(kind,object.native);
    sync_.erase(*id);ledger_.release(*id);
    return {status==MemoryStatus::ok?MemoryStatus::driver_error:status};
  }
  return {MemoryStatus::ok,*id};
}
std::optional<NativeObject> MemorySession::sync_object(SyncKind kind,std::uint64_t id) const{
  auto i=sync_.find(id);if(i==sync_.end()||i->second.kind!=kind)return {};
  return i->second.native;
}
std::optional<NativeObject> MemorySession::operation_stream(std::uint64_t id) const{
  // Wire zero is reserved, never a ledger object. Native null is legacy stream.
  if(!id&&legacy_stream_&&backend_)return NativeObject{0};
  return sync_object(SyncKind::stream,id);
}
MemoryStatus MemorySession::destroy_sync(SyncKind kind,std::uint64_t id){
  auto object=sync_object(kind,id);if(!object)return MemoryStatus::invalid;
  if(kind==SyncKind::stream){
    // A destroyed stream must not lose the only proof path for its
    // opaque kernel markers. Preserve ordinary destroy behavior by
    // positively fencing the stream before retiring those markers.
    if(async_transfers_.has_kernel(stream_identity(id))){
      auto rc=synchronize(kind,id);if(rc!=MemoryStatus::ok)return rc;
    }
    if(async_transfers_.pending_stream(stream_identity(id)))return MemoryStatus::not_ready;
    for(const auto& slot:downloads_)if(slot.id&&slot.stream==id)return MemoryStatus::not_ready;
  }
  auto status=backend_->destroy_sync(kind,*object);
  if(status==MemoryStatus::ok){sync_.erase(id);ledger_.release(id);}
  return status;
}
MemoryStatus MemorySession::synchronize(SyncKind kind,std::uint64_t id){
  auto object=kind==SyncKind::stream?operation_stream(id):sync_object(kind,id);
  if(!object)return MemoryStatus::invalid;
  if(dependency_retire_&&ordering_uncertain_&&!async_transfers_.empty())return MemoryStatus::unavailable;
  auto result=backend_->synchronize(kind,*object);if(result==MemoryStatus::ok)confirm_sync(kind,id);else{ordering_uncertain_=true;async_transfers_.mark_uncertain();}return result;
}
MemoryStatus MemorySession::query(SyncKind kind,std::uint64_t id){
  auto object=kind==SyncKind::stream?operation_stream(id):sync_object(kind,id);
  if(!object)return MemoryStatus::invalid;
  if(dependency_retire_&&ordering_uncertain_&&!async_transfers_.empty())return MemoryStatus::unavailable;
  auto result=backend_->query(kind,*object);if(result==MemoryStatus::ok)confirm_sync(kind,id);else if(result!=MemoryStatus::not_ready&&result!=MemoryStatus::unavailable){ordering_uncertain_=true;async_transfers_.mark_uncertain();}return result;
}
MemoryStatus MemorySession::record(std::uint64_t e,std::uint64_t s){
  auto event=sync_object(SyncKind::event,e),stream=operation_stream(s);
  if(!event||!stream)return MemoryStatus::invalid;
  auto identity=stream_identity(s);
  auto plan=async_transfers_.prepare_command(identity);if(!plan)return MemoryStatus::limit;
  auto& object=sync_.at(e);object.fence.reset();object.dependencies={};object.record_uncertain=true;
  auto fence=async_transfers_.snapshot(identity);
  auto result=backend_->record(*event,*stream);
  if(result==MemoryStatus::ok){async_transfers_.publish_command(identity,*plan);object.fence=fence;object.dependencies=async_transfers_.snapshot_dependencies(identity);object.record_uncertain=false;}
  else{ordering_uncertain_=true;async_transfers_.mark_uncertain();}return result;
}
MemoryStatus MemorySession::wait_event(std::uint64_t s,std::uint64_t e){
  auto stream=operation_stream(s),event=sync_object(SyncKind::event,e);
  if(!stream||!event)return MemoryStatus::invalid;
  auto& object=sync_.at(e);if(dependency_retire_&&object.record_uncertain)return MemoryStatus::unavailable;
  auto identity=stream_identity(s);auto plan=async_transfers_.prepare_command(identity,object.dependencies);if(!plan)return MemoryStatus::limit;
  auto result=backend_->wait_event(*stream,*event);
  if(result==MemoryStatus::ok)async_transfers_.publish_command(identity,*plan);else ordering_uncertain_=true;return result;
}
void MemorySession::confirm_sync(SyncKind kind,std::uint64_t id){
  if(dependency_retire_&&!ordering_uncertain_){
    if(kind==SyncKind::stream)async_transfers_.confirm_dependencies(async_transfers_.snapshot_dependencies(stream_identity(id)));
    else if(!sync_.at(id).record_uncertain)async_transfers_.confirm_dependencies(sync_.at(id).dependencies);
  }else if(kind==SyncKind::stream)async_transfers_.confirm_stream(stream_identity(id));
  else if(auto& fence=sync_.at(id).fence;fence)async_transfers_.confirm_event(*fence);
}
MemoryStatus MemorySession::synchronize_context(){
  if(!backend_)return MemoryStatus::unavailable;
  auto result=backend_->synchronize_context();if(result==MemoryStatus::ok){async_transfers_.confirm_context();ordering_uncertain_=false;}else{async_transfers_.mark_uncertain();ordering_uncertain_=true;}return result;
}
AllocationResult MemorySession::load_ptx(std::string_view text){
  if(!backend_)return {MemoryStatus::unavailable};
  if(text.empty()||text.size()>max_ptx_bytes||text.find('\0')!=std::string_view::npos)return {MemoryStatus::invalid};
  // Arbitrary loaded modules invalidate the private-scratch footprint
  // assumption; retire the cache before loading any module.
  if(reclaim_collective_cache()!=MemoryStatus::ok||reclaim_receive_scratch()!=MemoryStatus::ok)return {MemoryStatus::driver_error};
  auto id=ledger_.reserve(text.size());if(!id)return {MemoryStatus::limit};
  try{
    auto profile=bounded_kernel_profile(text);
    std::string entry;unsigned element_bytes=4,tail_lanes=1,source_bytes=4;
    if(profile!=BoundedKernelProfile::opaque)entry=bounded_kernel_entry(profile);
    else{
      bool signed_bounds=false,grid_stride_bounds=false;
      if(auto proved=prove_bounded_elementwise_ptx(text,&signed_bounds,&grid_stride_bounds,&element_bytes,&tail_lanes,&source_bytes)){
        if(grid_stride_bounds)profile=signed_bounds?BoundedKernelProfile::verified_signed_grid_stride:BoundedKernelProfile::verified_grid_stride;
        else profile=signed_bounds?BoundedKernelProfile::verified_signed_elementwise:BoundedKernelProfile::verified_elementwise;
        entry=*proved;
      }
    }
    modules_.emplace(*id,Module{0,profile,std::move(entry),element_bytes,tail_lanes,source_bytes});
  }catch(...){ledger_.release(*id);throw;}
  auto& m=modules_.at(*id);auto s=backend_->load_ptx(text,m.native);
  if(s!=MemoryStatus::ok||!m.native){if(m.native)backend_->unload_module(m.native);modules_.erase(*id);ledger_.release(*id);return {s==MemoryStatus::ok?MemoryStatus::driver_error:s};}
  return {MemoryStatus::ok,*id};
}
AllocationResult MemorySession::load_image(ImageKind kind,std::span<const std::uint8_t> image){
  if(!backend_)return {MemoryStatus::unavailable};
  if(!valid_module_image(kind,image))return {MemoryStatus::invalid};
  if(reclaim_collective_cache()!=MemoryStatus::ok||reclaim_receive_scratch()!=MemoryStatus::ok)return {MemoryStatus::driver_error};
  auto id=ledger_.reserve(image.size());if(!id)return {MemoryStatus::limit};
  try{modules_.emplace(*id,Module{});}catch(...){ledger_.release(*id);throw;}
  auto& m=modules_.at(*id);auto s=backend_->load_image(kind,image,m.native);
  if(s!=MemoryStatus::ok||!m.native){if(m.native)backend_->unload_module(m.native);modules_.erase(*id);ledger_.release(*id);return {s==MemoryStatus::ok?MemoryStatus::driver_error:s};}
  return {MemoryStatus::ok,*id};
}
MemoryStatus MemorySession::unload_module(std::uint64_t id){
  auto i=modules_.find(id);if(i==modules_.end())return MemoryStatus::invalid;
  for(const auto& [h,f]:functions_)if(f.module==id)return MemoryStatus::invalid;
  if(synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
  auto s=backend_->unload_module(i->second.native);if(s==MemoryStatus::ok){modules_.erase(i);ledger_.release(id);}return s;
}
AllocationResult MemorySession::get_function(std::uint64_t module,std::string_view name){
  auto i=modules_.find(module);
  if(i==modules_.end()||name.empty()||name.size()>255||name.find('\0')!=std::string_view::npos)return {MemoryStatus::invalid};
  if(reclaim_receive_pressure(0)!=MemoryStatus::ok)return {MemoryStatus::driver_error};
  auto id=ledger_.reserve_object();if(!id)return {MemoryStatus::limit};
  try{functions_.emplace(*id,Function{0,module,name==i->second.proved_entry?i->second.profile:BoundedKernelProfile::opaque,i->second.element_bytes,i->second.tail_lanes,i->second.source_bytes});}catch(...){ledger_.release(*id);throw;}
  auto& f=functions_.at(*id);auto s=backend_->get_function(i->second.native,name,f.native);
  if(s!=MemoryStatus::ok||!f.native){functions_.erase(*id);ledger_.release(*id);return {s==MemoryStatus::ok?MemoryStatus::driver_error:s};}
  return {MemoryStatus::ok,*id};
}
MemoryStatus MemorySession::release_function(std::uint64_t id){
  if(!functions_.erase(id))return MemoryStatus::invalid;
  ledger_.release(id);return MemoryStatus::ok;
}
MemoryStatus MemorySession::parameter_info(std::uint64_t fn,std::size_t index,ParameterInfo& out){
  auto i=functions_.find(fn);
  if(i==functions_.end()||index>max_kernel_args)return MemoryStatus::invalid;
  out={};
  auto s=backend_->parameter_info(i->second.native,index,out);
  if(s!=MemoryStatus::ok)return s;
  if(out.offset>32764||out.size>32764-out.offset||(!out.size&&out.offset))return MemoryStatus::driver_error;
  return MemoryStatus::ok;
}
MemoryStatus MemorySession::launch(std::uint64_t fn,std::uint64_t stream,LaunchShape shape,std::span<const KernelArg> args){
  auto f=functions_.find(fn);auto s=operation_stream(stream);
  if(f==functions_.end()||!s||args.size()>max_kernel_args||shape.shared_bytes>98304)return MemoryStatus::invalid;
  std::uint64_t threads=1;
  for(unsigned i=0;i<3;++i){if(!shape.grid[i]||!shape.block[i]||shape.block[i]>1024||threads>1024/shape.block[i])return MemoryStatus::invalid;threads*=shape.block[i];}
  std::array<KernelArg,max_kernel_args> native{};std::size_t count=0;
  for(auto a:args){
    if(a.kind==ArgKind::buffer){auto address=resolve(a.value,a.offset,1);if(!address)return MemoryStatus::invalid;a.value=*address;a.offset=0;}
    else if(a.kind==ArgKind::u8){if(a.offset||a.value>0xffu)return MemoryStatus::invalid;}
    else if(a.kind==ArgKind::u16){if(a.offset||a.value>0xffffu)return MemoryStatus::invalid;}
    else if(a.kind==ArgKind::u32){if(a.offset||a.value>0xffffffffu)return MemoryStatus::invalid;}
    else if(a.kind==ArgKind::u64){if(a.offset)return MemoryStatus::invalid;}
    else return MemoryStatus::invalid;
    native[count++]=a;
  }
  auto identity=stream_identity(stream);
  std::optional<TransferCompletion::Ticket> marker;
  if(dependency_retire_){
    // Bounded tracking: retire positive copy receipts first; if all
    // slots remain occupied, fence before launching anything new.
    if(!async_transfers_.available()){
      auto rc=reap_uploads();if(rc!=MemoryStatus::ok)return rc;
      rc=reap_copies();if(rc!=MemoryStatus::ok)return rc;
      rc=poll_kernels();if(rc!=MemoryStatus::ok)return rc;
      if(!async_transfers_.available()&&synchronize_context()!=MemoryStatus::ok)return MemoryStatus::driver_error;
    }
    // The complete PTX and entry point were matched at load/get_function.
    // Verify this launch's 1D indexing, no 32-bit index wrap and the
    // actual full buffer intervals. Any unproven case remains opaque.
    bool bounded=false;
    if(f->second.profile!=BoundedKernelProfile::opaque&&args.size()==3&&args[0].kind==ArgKind::buffer&&
       args[1].kind==ArgKind::buffer&&args[2].kind==ArgKind::u32&&args[2].value&&
       shape.grid[1]==1&&shape.grid[2]==1&&shape.block[1]==1&&shape.block[2]==1&&
       bounded_launch_domain(f->second.profile,args[2].value,std::uint64_t(shape.grid[0])*shape.block[0])){
      const auto dst_width=f->second.element_bytes,src_width=f->second.source_bytes;
      const auto lanes=f->second.tail_lanes;
      const auto dst_alignment=dst_width*lanes,src_alignment=src_width*lanes;
      auto valid_width=[](unsigned width){return width==2||width==4||width==8||width==16;};
      const auto threads=std::uint64_t(shape.grid[0])*shape.block[0];
      const bool signed_domain=f->second.profile==BoundedKernelProfile::verified_signed_elementwise||
        f->second.profile==BoundedKernelProfile::verified_signed_grid_stride;
      const std::uint64_t domain=signed_domain?0x80000000ull:0x100000000ull;
      const auto dst_bytes=args[2].value*dst_width,src_bytes=args[2].value*src_width;
      auto dst=resolve(args[0].value,args[0].offset,dst_bytes),src=resolve(args[1].value,args[1].offset,src_bytes);
      bounded=dst&&src&&valid_width(dst_width)&&valid_width(src_width)&&
        (lanes==1||lanes==2||lanes==4)&&dst_alignment<=16&&src_alignment<=16&&threads<=domain/lanes&&
        (*dst%dst_alignment==0)&&(*src%src_alignment==0)&&
        (*dst>*src?*dst-*src>=src_bytes:*src-*dst>=dst_bytes);
      if(bounded){
        TransferCompletion::Resources resources;
        auto allocation=[](std::uint64_t id,std::uint64_t)->std::optional<std::uint64_t>{return id;};
        resources.source=async_leases_.acquire(args[1].value,1,allocation);
        resources.destination=async_leases_.acquire(args[0].value,1,allocation);
        if(!resources.source||!resources.destination)return MemoryStatus::limit;
        marker=async_transfers_.reserve_bounded_kernel(identity,std::move(resources),args[1].value,args[0].value);
      }
    }
    if(!bounded)marker=async_transfers_.reserve_unknown_kernel(identity);
    if(!marker)return MemoryStatus::limit;
  }
  auto plan=async_transfers_.prepare_command(identity);
  if(!plan){if(marker)async_transfers_.cancel_unsubmitted(*marker);return MemoryStatus::limit;}
  auto result=backend_->launch(f->second.native,*s,shape,std::span(native).first(count));
  if(result==MemoryStatus::ok){
    if(marker)async_transfers_.submitted(*marker);
    async_transfers_.publish_command(identity,*plan);
  }else{
    if(marker)async_transfers_.uncertain(*marker);
    ordering_uncertain_=true;
  }
  return result;
}
}
