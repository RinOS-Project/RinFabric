// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/session.hpp>
#include <rinfabric/device.hpp>
#include <rinfabric/module_image.hpp>
#include <memory>
#include <functional>
#include <thread>
#include <array>
#include <string_view>
#include <rinfabric/transfer_completion.hpp>
#include <rinfabric/bounded_kernel.hpp>
#include <string>
#include <rinfabric/gdr_region.hpp>
namespace rinfabric {
enum class MemoryStatus { ok, unavailable, driver_error, invalid, limit, not_ready, staging_busy };
// Synchronous callback: it must consume bytes before returning and must
// not reenter the owner session or retain the borrowed pinned span.
using PeerDownloadSink=std::function<bool(std::span<const std::uint8_t>)>;
using DeviceAddress=std::uint64_t;
using NativeObject=std::uintptr_t;
enum class SyncKind { stream, event };
// Input/output storage is 8- or 16-bit; accumulator is FP32. Count is elements.
enum class IntegerAverage:std::uint32_t { i8_init=0,i8_add=1,i8_finish=2,u8_init=3,u8_add=4,u8_finish=5,i32_init=6,i32_add=7,i32_finish=8,u32_init=9,u32_add=10,u32_finish=11,i64_init=12,i64_add=13,i64_finish=14,u64_init=15,u64_add=16,u64_finish=17,merge=18 };
inline constexpr bool valid_integer_average(IntegerAverage op){return static_cast<unsigned>(op)<=18;}
inline constexpr unsigned integer_average_width(IntegerAverage op){return static_cast<unsigned>(op)<6?1u:static_cast<unsigned>(op)<12?4u:8u;}
inline constexpr unsigned integer_average_phase(IntegerAverage op){return static_cast<unsigned>(op)%3;}
inline constexpr bool integer_average_signed(IntegerAverage op){return (static_cast<unsigned>(op)/3)%2==0;}
inline constexpr unsigned integer_average_dst_width(IntegerAverage op){return op==IntegerAverage::merge?16u:integer_average_phase(op)==2?integer_average_width(op):16u;}
inline constexpr unsigned integer_average_src_width(IntegerAverage op){return op==IntegerAverage::merge||integer_average_phase(op)==2?16u:integer_average_width(op);}
inline constexpr unsigned integer_average_max_elements=128*1024;
enum class IntegerReduce:std::uint32_t { i8_sum=0,i8_prod=1,i8_max=2,i8_min=3,u8_sum=4,u8_prod=5,u8_max=6,u8_min=7,i32_sum=8,i32_prod=9,i32_max=10,i32_min=11,u32_sum=12,u32_prod=13,u32_max=14,u32_min=15,i64_sum=16,i64_prod=17,i64_max=18,i64_min=19,u64_sum=20,u64_prod=21,u64_max=22,u64_min=23 };
inline constexpr bool valid_integer_reduce(IntegerReduce op){return static_cast<std::uint32_t>(op)<=23;}
inline constexpr unsigned integer_reduce_width(IntegerReduce op){return static_cast<unsigned>(op)<8?1u:static_cast<unsigned>(op)<16?4u:8u;}
inline constexpr bool integer_reduce_signed(IntegerReduce op){return (static_cast<unsigned>(op)&4u)==0;}
inline constexpr unsigned integer_reduce_operation(IntegerReduce op){return static_cast<unsigned>(op)&3u;}
enum class NativeArithmetic:std::uint32_t { f32_product=0,f64_product=1,f32_divide=2,f64_divide=3 };
inline constexpr bool valid_native_arithmetic(NativeArithmetic op){return static_cast<std::uint32_t>(op)<=3;}
inline constexpr unsigned arithmetic_width(NativeArithmetic op){return (static_cast<std::uint32_t>(op)&1u)?8u:4u;}
inline constexpr bool arithmetic_divide(NativeArithmetic op){return static_cast<std::uint32_t>(op)>=2;}
inline constexpr unsigned arithmetic_max_divisor=64;
enum class NativeExtrema:std::uint32_t { f32_max=0,f32_min=1,f64_max=2,f64_min=3 };
inline constexpr bool valid_native_extrema(NativeExtrema op){return static_cast<std::uint32_t>(op)<=3;}
inline constexpr unsigned extrema_width(NativeExtrema op){return static_cast<std::uint32_t>(op)>=2?8u:4u;}
enum class NarrowReduce:std::uint32_t { f16_init=0,f16_add=1,f16_finish=2,bf16_init=3,bf16_add=4,bf16_finish=5,e4m3_init=6,e4m3_add=7,e4m3_finish=8,e5m2_init=9,e5m2_add=10,e5m2_finish=11,f16_max=12,f16_min=13,bf16_max=14,bf16_min=15,e4m3_max=16,e4m3_min=17,e5m2_max=18,e5m2_min=19,f16_product=20,bf16_product=21,e4m3_product=22,e5m2_product=23 };
inline constexpr bool valid_narrow_reduce(NarrowReduce op){return static_cast<std::uint32_t>(op)<=23;}
inline constexpr bool narrow_extrema(NarrowReduce op){const auto n=static_cast<std::uint32_t>(op);return n>=12&&n<=19;}
inline constexpr bool narrow_product(NarrowReduce op){const auto n=static_cast<std::uint32_t>(op);return n>=20&&n<=23;}
inline constexpr bool narrow_finish(NarrowReduce op){return valid_narrow_reduce(op)&&!narrow_extrema(op)&&!narrow_product(op)&&static_cast<std::uint32_t>(op)%3==2;}
inline constexpr bool narrow_fp8(NarrowReduce op){const auto n=static_cast<std::uint32_t>(op);return (n>=6&&n<=11)||(n>=16&&n<=19)||(n>=22&&n<=23);}
inline constexpr unsigned narrow_storage_width(NarrowReduce op){return narrow_fp8(op)?1u:2u;}
inline constexpr unsigned narrow_dst_width(NarrowReduce op){return narrow_finish(op)?narrow_storage_width(op):4u;}
inline constexpr unsigned narrow_src_width(NarrowReduce op){return narrow_finish(op)?4u:narrow_storage_width(op);}
inline constexpr std::size_t narrow_reduce_max_elements=512*1024;
struct TransferCredits {std::uint64_t upload=0,download=0;};
struct MemoryInfo {std::uint64_t free_bytes=0,total_bytes=0;};
struct ParameterInfo {std::uint64_t offset=0,size=0;};
struct LaunchShape {std::array<std::uint32_t,3> grid,block;std::uint32_t shared_bytes=0;};
enum class ArgKind:std::uint32_t { u32=1,u64=2,buffer=3,u8=4,u16=5 };
struct KernelArg {ArgKind kind;std::uint64_t value;std::uint64_t offset=0;};
inline constexpr std::size_t max_kernel_args=64, max_ptx_bytes=512*1024;
inline constexpr std::size_t reduction_max_bytes=2*1024*1024;
struct GpuLocation {
  DeviceUuid uuid{};
  std::array<std::uint8_t,32> pci_bus_id{}; // NUL-terminated driver string
};
inline constexpr std::uint32_t topology_unknown=0xffffffffu;
// Local PCI/NUMA properties and optional directional CUDA P2P capability
// to a caller-supplied UUID. Unknown is distinct from zero/unsupported.
struct GpuTopology {
  std::uint32_t numa=topology_unknown,pcie_width=topology_unknown,pcie_mgtps=topology_unknown;
  std::uint32_t peer_access=topology_unknown,performance_rank=topology_unknown,native_atomics=topology_unknown;
};
inline constexpr unsigned nvlink_scan_limit=18;
inline constexpr std::uint32_t nvlink_scan_mask=(std::uint32_t{1}<<nvlink_scan_limit)-1;
// Bit positions are local physical link indices, not rank IDs.
// Masks represent positive observations; unqueried links are unknown.
struct NvlinkTopology {
  std::uint32_t inspected=0,active=0,classified=0,switch_links=0,peer_links=0;
  bool target_present=false;
};
// Only dedicated VMM allocations are shareable; never export user allocations.
inline constexpr std::size_t ipc_scratch_bytes=2*1024*1024;
// Conservative process-wide admission across all GPUs; imports and exports
// are charged independently even when they refer to the same allocation.
inline constexpr std::size_t ipc_process_limit_bytes=64*1024*1024;
struct IpcScratchUsage {std::uint64_t charged_bytes=0,quarantined_bytes=0;};
IpcScratchUsage ipc_scratch_usage() noexcept;
class MemoryBackend {
public:
  virtual ~MemoryBackend()=default;
  virtual MemoryStatus context_uuid(DeviceUuid&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus gpu_location(GpuLocation&){return MemoryStatus::unavailable;}
  virtual MemoryStatus gpu_topology(const DeviceUuid&,GpuTopology&){return MemoryStatus::unavailable;}
  virtual MemoryStatus nvlink_topology(const DeviceUuid&,NvlinkTopology&){return MemoryStatus::unavailable;}
  virtual MemoryStatus reset_context() {return MemoryStatus::unavailable;}
  virtual MemoryStatus memory_info(MemoryInfo&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus allocate(std::size_t,DeviceAddress&)=0;
  virtual MemoryStatus free(DeviceAddress)=0;
  // Positively completed stream-ordered allocation/free. Only unavailable
  // or limit with no allocation means definite pre-submission refusal.
  virtual bool ordered_allocator_supported()const noexcept{return false;}
  virtual MemoryStatus allocate_ordered(std::size_t,DeviceAddress&){return MemoryStatus::unavailable;}
  virtual MemoryStatus free_ordered(DeviceAddress){return MemoryStatus::unavailable;}
  // Called only by an authenticated local receiver while the source owner
  // is blocked. Prove device access to any private pool before native DMA.
  // No copy is submitted by this method. Unavailable permits staging.
  virtual MemoryStatus authorize_ordered_peer(const MemoryBackend&,bool,bool){return MemoryStatus::unavailable;}
  virtual MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)=0;
  virtual MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)=0;
  virtual MemoryStatus copy(DeviceAddress dst,DeviceAddress src,std::size_t)=0;
  // Source owner must be fenced and blocked for this entire call. Only
  // unavailable before submission permits fallback. Do not invoke source.
  virtual MemoryStatus copy_peer_from(const MemoryBackend&,DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  virtual bool native_peer_stream_supported()const noexcept{return false;}
  // Positive return guarantees the cross-context copy has completed.
  // unavailable means no submission; other errors may be uncertain.
  virtual MemoryStatus copy_peer_completed(const MemoryBackend&,DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  // Internal device-address API, not exposed as a remote operation.
  // Region must have at least payload + tag and a disjoint 4-byte status
  // word at the end of the dedicated scratch. One key per record.
  virtual MemoryStatus prepare_gdr_aead(){return MemoryStatus::unavailable;}
  virtual MemoryStatus validate_gdr_aead(DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  virtual MemoryStatus gdr_aead(DeviceAddress,std::size_t,std::size_t,std::span<const std::uint8_t>,std::span<const std::uint8_t>,bool){return MemoryStatus::unavailable;}
  // Owner-local peer scratch work: completed before return, without
  // retiring unrelated user-stream work. unavailable means no submission.
  virtual bool scoped_peer_supported()const noexcept{return false;}
  // Host staging is owned by the backend until a positive stream fence.
  // unavailable and limit are definite pre-submission refusals; a limit
  // may be reported to the caller, never replay an uncertain DMA.
  virtual MemoryStatus peer_upload_completed(DeviceAddress,std::span<const std::uint8_t>){return MemoryStatus::unavailable;}
  virtual MemoryStatus peer_download_completed(DeviceAddress,std::span<std::uint8_t>){return MemoryStatus::unavailable;}
  // unavailable is allowed only before any DMA or callback invocation.
  virtual MemoryStatus peer_download_pipeline(DeviceAddress,std::size_t,const PeerDownloadSink&){return MemoryStatus::unavailable;}
  virtual MemoryStatus peer_copy_completed(DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  virtual bool gdr_supported()const noexcept{return false;}
  virtual MemoryStatus gdr_allocate(GdrRegion&){return MemoryStatus::unavailable;}
  virtual MemoryStatus gdr_flush(){return MemoryStatus::unavailable;}
  virtual MemoryStatus gdr_release(GdrRegion&){return MemoryStatus::unavailable;}
  virtual bool ipc_supported()const noexcept{return false;}
  virtual MemoryStatus ipc_export(DeviceAddress,std::size_t,int&){return MemoryStatus::unavailable;}
  virtual MemoryStatus ipc_import(DeviceAddress,std::size_t,int){return MemoryStatus::unavailable;}
  virtual MemoryStatus download_async(DeviceAddress,std::size_t,NativeObject,std::uint64_t) {return MemoryStatus::unavailable;}
  virtual MemoryStatus collect_download(std::uint64_t,std::span<std::uint8_t>) {return MemoryStatus::unavailable;}
  // Owner-thread maintenance; must not fence or discard pending transfers.
  virtual MemoryStatus maintain_idle_staging(){return MemoryStatus::ok;}
  virtual MemoryStatus reserve_staging(bool,std::uint64_t) {return MemoryStatus::unavailable;}
  virtual void cancel_staging_wait() noexcept {}
  // Owner-thread scoped grant: only reserved slots may be consumed.
  virtual MemoryStatus begin_staging_wave(bool,std::uint64_t){return MemoryStatus::unavailable;}
  virtual void end_staging_wave() noexcept {}
  virtual MemoryStatus transfer_credits(TransferCredits&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus upload_async(DeviceAddress,std::span<const std::uint8_t>,NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus upload_tracked(DeviceAddress dst,std::span<const std::uint8_t> data,NativeObject stream,std::uint64_t){return upload_async(dst,data,stream);}
  // Positive private-event completion only. At most eight pending upload IDs.
  virtual MemoryStatus reap_uploads(std::array<std::uint64_t,8>& ids){ids={};return MemoryStatus::ok;}
  virtual MemoryStatus copy_async(DeviceAddress,DeviceAddress,std::size_t,NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus copy_tracked(DeviceAddress dst,DeviceAddress src,std::size_t bytes,NativeObject stream,std::uint64_t){return copy_async(dst,src,bytes,stream);}
  virtual MemoryStatus reap_copies(std::array<std::uint64_t,32>& ids){ids={};return MemoryStatus::ok;}
  virtual MemoryStatus create_sync(SyncKind,NativeObject&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus destroy_sync(SyncKind,NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus synchronize(SyncKind,NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus query(SyncKind,NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus record(NativeObject,NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus wait_event(NativeObject,NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus load_ptx(std::string_view,NativeObject&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus load_image(ImageKind,std::span<const std::uint8_t>,NativeObject&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus unload_module(NativeObject) {return MemoryStatus::unavailable;}
  virtual MemoryStatus get_function(NativeObject,std::string_view,NativeObject&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus parameter_info(NativeObject,std::size_t,ParameterInfo&) {return MemoryStatus::unavailable;}
  virtual MemoryStatus launch(NativeObject,NativeObject,LaunchShape,std::span<const KernelArg>) {return MemoryStatus::unavailable;}
  virtual MemoryStatus synchronize_context() {return MemoryStatus::unavailable;}
  // Fixed, server-owned FP32 addition; no client code or launch parameters.
  virtual MemoryStatus prepare_narrow_reduce(){return MemoryStatus::unavailable;}
  virtual MemoryStatus narrow_reduce(NarrowReduce,DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  virtual MemoryStatus prepare_integer_average(){return MemoryStatus::unavailable;}
  virtual MemoryStatus integer_average(IntegerAverage,DeviceAddress,DeviceAddress,std::size_t,unsigned){return MemoryStatus::unavailable;}
  virtual MemoryStatus prepare_integer_reduce(){return MemoryStatus::unavailable;}
  virtual MemoryStatus reduce_integer(IntegerReduce,DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  virtual MemoryStatus prepare_arithmetic(){return MemoryStatus::unavailable;}
  virtual MemoryStatus reduce_arithmetic(NativeArithmetic,DeviceAddress,DeviceAddress,std::size_t,unsigned){return MemoryStatus::unavailable;}
  virtual MemoryStatus prepare_extrema(){return MemoryStatus::unavailable;}
  virtual MemoryStatus reduce_extrema(NativeExtrema,DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  virtual MemoryStatus prepare_reduce_f64(){return MemoryStatus::unavailable;}
  virtual MemoryStatus reduce_add_f64(DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  virtual MemoryStatus prepare_reduce_f32(){return MemoryStatus::unavailable;}
  virtual MemoryStatus reduce_add_f32(DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  // Completed on a private nonblocking stream; unavailable only before launch.
  virtual MemoryStatus reduce_add_f32_completed(DeviceAddress,DeviceAddress,std::size_t){return MemoryStatus::unavailable;}
  // Same completion event pool as tracked copies. Unsupported must be
  // returned before kernel submission; ambiguous submission is driver_error.
  virtual MemoryStatus reduce_add_f32_tracked(DeviceAddress,DeviceAddress,std::size_t,NativeObject,std::uint64_t){return MemoryStatus::unavailable;}
};
// Dedicated CUDA context; create, use and destroy on the same worker thread.
// Driver symbol probe only; no CUDA context or pinned allocation is created.
bool cuda_pinned_staging_supported();
bool cuda_gdr_aead_compiled() noexcept;
std::unique_ptr<MemoryBackend> open_cuda_memory(std::uint32_t ordinal,MemoryStatus&,bool pinned_staging=false);
struct AllocationResult { MemoryStatus status; std::uint64_t handle=0; };
class MemorySession {
public:
  MemorySession(std::unique_ptr<MemoryBackend>,std::uint64_t bytes,std::size_t objects,bool legacy_stream=false,bool dependency_retire=false);
  ~MemorySession();
  MemorySession(const MemorySession&)=delete;
  MemorySession& operator=(const MemorySession&)=delete;
  MemoryStatus reset_context();
  MemoryStatus context_uuid(DeviceUuid& out){return backend_?backend_->context_uuid(out):MemoryStatus::unavailable;}
  MemoryStatus gpu_location(GpuLocation& out){return backend_?backend_->gpu_location(out):MemoryStatus::unavailable;}
  MemoryStatus gpu_topology(const DeviceUuid& peer,GpuTopology& out){return backend_?backend_->gpu_topology(peer,out):MemoryStatus::unavailable;}
  MemoryStatus nvlink_topology(const DeviceUuid& peer,NvlinkTopology& out){return backend_?backend_->nvlink_topology(peer,out):MemoryStatus::unavailable;}
  MemoryStatus memory_info(MemoryInfo&);
  AllocationResult allocate(std::uint64_t bytes);
  MemoryStatus free(std::uint64_t handle);
  AllocationResult collective_acquire(std::uint64_t bytes,bool allow_ordered=false);
  MemoryStatus collective_release(std::uint64_t handle);
  MemoryStatus upload(std::uint64_t handle,std::uint64_t offset,std::span<const std::uint8_t>);
  bool valid_transfer_range(std::uint64_t handle,std::uint64_t offset,std::uint64_t bytes)const{return resolve(handle,offset,bytes).has_value();}
  bool valid_explicit_stream(std::uint64_t stream)const{return stream&&sync_object(SyncKind::stream,stream).has_value();}
  bool valid_event(std::uint64_t event)const{return event&&sync_object(SyncKind::event,event).has_value();}
  bool peer_independent_work_allowed()const noexcept{return dependency_retire_&&!ordering_uncertain_&&!peer_quarantined_&&modules_.empty();}
  bool valid_graph_function(std::uint64_t fn)const{return functions_.contains(fn);}
  MemoryStatus download(std::uint64_t handle,std::uint64_t offset,std::span<std::uint8_t>);
  MemoryStatus copy(std::uint64_t dst,std::uint64_t dst_offset,std::uint64_t src,std::uint64_t src_offset,std::uint64_t bytes);
  MemoryStatus collective_upload(std::uint64_t handle,std::uint64_t offset,std::span<const std::uint8_t>);
  MemoryStatus collective_download(std::uint64_t handle,std::uint64_t offset,std::span<std::uint8_t>);
  MemoryStatus collective_copy(std::uint64_t dst,std::uint64_t dst_offset,std::uint64_t src,std::uint64_t src_offset,std::uint64_t bytes);
  MemoryStatus peer_upload(std::uint64_t handle,std::uint64_t offset,std::span<const std::uint8_t>);
  MemoryStatus peer_download(std::uint64_t handle,std::uint64_t offset,std::span<std::uint8_t>);
  MemoryStatus peer_download_to(std::uint64_t handle,std::uint64_t offset,std::size_t,const PeerDownloadSink&);
  // Internal transactional receive: producer returns only authenticated
  // chunks. Scratch is ledger-charged, never exposed as a wire handle.
  // Definite pre-producer unavailability permits whole-record host fallback.
  using PeerChunkSource=std::function<bool(std::span<std::uint8_t>)>;
  MemoryStatus peer_receive_transaction(std::uint64_t handle,std::uint64_t offset,std::size_t bytes,std::size_t chunk,const PeerChunkSource&);
  MemoryStatus prepare_peer_source(std::uint64_t handle);
  MemoryStatus copy_peer_from(MemorySession& source,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,bool* scoped=nullptr);
  bool peer_quarantined()const noexcept{return peer_quarantined_;}
  void mark_peer_uncertain()noexcept{ordering_uncertain_=true;}
  bool gdr_supported()const noexcept{return backend_&&backend_->gdr_supported();}
  MemoryStatus gdr_prepare(std::uint64_t,std::uint64_t,std::uint64_t,bool receive,GdrRegion&,bool authenticated=false);
  MemoryStatus gdr_refill(std::uint64_t,std::uint64_t,std::uint64_t,bool receive,GdrRegion&,bool authenticated=false);
  bool allocation_pressure(std::uint64_t n)const noexcept{return !ledger_.object_available()||n>ledger_.byte_limit()-ledger_.used_bytes();}
  MemoryStatus gdr_seal(std::uint64_t,GdrRegion&,std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad);
  MemoryStatus gdr_commit(std::uint64_t,std::uint64_t,std::uint64_t,GdrRegion&,std::span<const std::uint8_t> key={},std::span<const std::uint8_t> aad={});
  MemoryStatus gdr_release(GdrRegion&);
  // Only after CQ completion and confirmed MR deregistration, never on error.
  MemoryStatus gdr_recycle(GdrRegion&);
  bool ipc_supported()const noexcept{return backend_&&backend_->ipc_supported();}
  bool ipc_scratch_available()const noexcept;
  // Reserve admission before announcing an IPC offer. Unused reservations
  // may be canceled; a started import is never canceled speculatively.
  MemoryStatus reserve_ipc_import();
  void cancel_ipc_import() noexcept;
  MemoryStatus ipc_export(std::uint64_t handle,std::uint64_t offset,std::uint64_t bytes,int& fd,std::uint64_t& charge);
  MemoryStatus ipc_import(std::uint64_t handle,std::uint64_t offset,std::uint64_t bytes,int fd);
  void release_ipc_charge(std::uint64_t charge)noexcept;
  AllocationResult download_async(std::uint64_t handle,std::uint64_t offset,std::uint64_t bytes,std::uint64_t stream);
  MemoryStatus collect_download(std::uint64_t ticket,std::span<std::uint8_t>);
  MemoryStatus reserve_staging(bool download,std::uint64_t count);
  MemoryStatus cancel_staging_wait() noexcept;
  MemoryStatus begin_staging_wave(bool download,std::uint64_t count);
  void end_staging_wave() noexcept{if(backend_)backend_->end_staging_wave();}
  MemoryStatus maintain_idle_staging(){
    if(peer_quarantined_)return MemoryStatus::driver_error;
    if(!backend_)return MemoryStatus::unavailable;
    if(rx_idle_since_!=std::chrono::steady_clock::time_point{}&&std::chrono::steady_clock::now()-rx_idle_since_>=std::chrono::seconds(30)){
      auto rc=reclaim_receive_scratch();if(rc!=MemoryStatus::ok)return rc;
    }
    if(gdr_idle_.address&&std::chrono::steady_clock::now()-gdr_idle_since_>=std::chrono::seconds(30)){
      auto rc=reclaim_gdr_idle();if(rc!=MemoryStatus::ok)return rc;
    }
    auto rc=reclaim_collective_cache(true);if(rc!=MemoryStatus::ok)return rc;
    rc=reap_uploads();if(rc!=MemoryStatus::ok)return rc;
    rc=reap_copies();if(rc!=MemoryStatus::ok)return rc;
    rc=poll_kernels();if(rc!=MemoryStatus::ok)return rc;
    return backend_->maintain_idle_staging();
  }
  MemoryStatus transfer_credits(TransferCredits&);
  // Optional receipt output is written only for positively acknowledged submissions.
  MemoryStatus upload_async(std::uint64_t handle,std::uint64_t offset,std::span<const std::uint8_t>,std::uint64_t stream,std::uint64_t* receipt=nullptr);
  MemoryStatus copy_async(std::uint64_t dst,std::uint64_t dst_offset,std::uint64_t src,std::uint64_t src_offset,std::uint64_t bytes,std::uint64_t stream,std::uint64_t* receipt=nullptr);
  static constexpr std::size_t completion_receipt_capacity=512;
  MemoryStatus query_transfer(std::uint64_t receipt);
  static constexpr std::size_t transfer_query_batch_limit=32;
  MemoryStatus query_transfers(std::span<const std::uint64_t>,std::span<MemoryStatus>);
  AllocationResult create_sync(SyncKind);
  MemoryStatus destroy_sync(SyncKind,std::uint64_t);
  MemoryStatus synchronize(SyncKind,std::uint64_t);
  MemoryStatus query(SyncKind,std::uint64_t);
  MemoryStatus record(std::uint64_t event,std::uint64_t stream);
  MemoryStatus wait_event(std::uint64_t stream,std::uint64_t event);
  MemoryStatus synchronize_context();
  MemoryStatus prepare_narrow_reduce(){return backend_?backend_->prepare_narrow_reduce():MemoryStatus::unavailable;}
  MemoryStatus narrow_reduce(NarrowReduce,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t elements);
  MemoryStatus prepare_integer_average(){return backend_?backend_->prepare_integer_average():MemoryStatus::unavailable;}
  MemoryStatus integer_average(IntegerAverage,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t count,unsigned divisor);
  MemoryStatus prepare_integer_reduce(){return backend_?backend_->prepare_integer_reduce():MemoryStatus::unavailable;}
  MemoryStatus reduce_integer(IntegerReduce,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes);
  MemoryStatus prepare_arithmetic(){return backend_?backend_->prepare_arithmetic():MemoryStatus::unavailable;}
  MemoryStatus reduce_arithmetic(NativeArithmetic,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,unsigned divisor);
  MemoryStatus prepare_extrema(){return backend_?backend_->prepare_extrema():MemoryStatus::unavailable;}
  MemoryStatus reduce_extrema(NativeExtrema,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes);
  MemoryStatus prepare_reduce_f64(){return backend_?backend_->prepare_reduce_f64():MemoryStatus::unavailable;}
  MemoryStatus reduce_add_f64(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes);
  MemoryStatus prepare_reduce_f32(){return backend_?backend_->prepare_reduce_f32():MemoryStatus::unavailable;}
  MemoryStatus reduce_add_f32(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes);
  MemoryStatus collective_add_f32(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes);
  MemoryStatus reduce_add_f32_async(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,std::uint64_t stream,std::uint64_t* receipt);
  AllocationResult load_ptx(std::string_view);
  AllocationResult load_image(ImageKind,std::span<const std::uint8_t>);
  MemoryStatus unload_module(std::uint64_t);
  AllocationResult get_function(std::uint64_t,std::string_view);
  MemoryStatus release_function(std::uint64_t);
  MemoryStatus parameter_info(std::uint64_t,std::size_t,ParameterInfo&);
  MemoryStatus launch(std::uint64_t function,std::uint64_t stream,LaunchShape,std::span<const KernelArg>);
  std::uint64_t used_bytes() const noexcept {return ledger_.used_bytes();}
private:
  struct Allocation {DeviceAddress address;std::uint64_t bytes;bool collective=false,ordered=false,uncertain=false;};
  AllocationResult allocate_impl(std::uint64_t,bool ordered);
  struct CachedScratch {DeviceAddress address=0;std::uint64_t bytes=0,charge=0;std::chrono::steady_clock::time_point idle{};bool uncertain=false;};
  std::array<CachedScratch,3> collective_cache_{};
  MemoryStatus reclaim_collective_cache(bool expired_only=false);
  std::optional<DeviceAddress> resolve(std::uint64_t,std::uint64_t,std::uint64_t) const;
  struct SyncObject {SyncKind kind;NativeObject native;std::optional<TransferCompletion::EventFence> fence{};TransferCompletion::TicketSet dependencies{};bool record_uncertain=false;};
  struct Download {std::uint64_t id=0,bytes=0,stream=0;DeviceLeases::Lease source;};
  DeviceLeases async_leases_;
  std::array<Download,8> downloads_{};
  std::uint64_t next_download_=1;
  TransferCompletion async_transfers_;
  // Exact issued identities, not a completion watermark. Eviction never
  // retires a transfer or provides positive completion evidence.
  std::array<std::uint64_t,completion_receipt_capacity> completion_receipts_{};
  void publish_receipt(TransferCompletion::Ticket ticket,std::uint64_t* out)noexcept{
    if(out){completion_receipts_[ticket.value%completion_receipts_.size()]=ticket.value;*out=ticket.value;}
  }
  MemoryStatus reap_uploads();
  MemoryStatus reap_copies();
  void confirm_sync(SyncKind,std::uint64_t);
  static CompletionStream stream_identity(std::uint64_t id){return id?CompletionStream::object(id):CompletionStream::legacy();}
  std::optional<NativeObject> sync_object(SyncKind,std::uint64_t) const;
  bool legacy_stream_=false,dependency_retire_=false,ordering_uncertain_=false,peer_quarantined_=false;
  void quarantine_native_peer(MemorySession& source)noexcept;
  std::optional<NativeObject> operation_stream(std::uint64_t) const;
  std::unique_ptr<MemoryBackend> backend_;
  ResourceLedger ledger_;
  std::uint64_t ipc_export_charge_=0,ipc_import_charge_=0,gdr_charge_=0;
  GdrRegion gdr_idle_{};
  std::chrono::steady_clock::time_point gdr_idle_since_{};
  DeviceAddress gdr_active_address_=0;
  int gdr_active_fd_=-1;
  bool gdr_authenticated_=false,gdr_receive_=false,gdr_sealed_=false;
  std::uint64_t gdr_record_bytes_=0;
  // Private allocation is deliberately absent from allocations_: even a
  // guessed ledger ID cannot be resolved, freed or used as a kernel arg.
  DeviceAddress rx_scratch_=0;
  std::uint64_t rx_charge_=0,rx_capacity_=0;
  bool rx_uncertain_=false;
  std::chrono::steady_clock::time_point rx_idle_since_{};
  MemoryStatus reclaim_receive_scratch();
  MemoryStatus ensure_receive_scratch(std::size_t);
  MemoryStatus reclaim_receive_pressure(std::uint64_t n);
  MemoryStatus reclaim_gdr_idle();
  MemoryStatus peer_preflight(std::uint64_t handle);
  // Return unavailable only for a definite safe fallback to legacy ordering.
  MemoryStatus collective_preflight(std::uint64_t dst,std::uint64_t src);
  MemoryStatus poll_kernels();
  bool unknown_kernel_pending()const noexcept{
    return dependency_retire_?async_transfers_.has_unknown_kernel():!modules_.empty();
  }
  MemoryStatus copy_peer_scratch(DeviceAddress dst,DeviceAddress src,std::size_t n);
  bool ipc_import_started_=false;
  std::unordered_map<std::uint64_t,Allocation> allocations_;
  std::unordered_map<std::uint64_t,SyncObject> sync_;
  struct Module {NativeObject native=0;BoundedKernelProfile profile=BoundedKernelProfile::opaque;std::string proved_entry;unsigned element_bytes=4;unsigned tail_lanes=1;unsigned source_bytes=4;};
  std::unordered_map<std::uint64_t,Module> modules_;
  struct Function {NativeObject native;std::uint64_t module;BoundedKernelProfile profile=BoundedKernelProfile::opaque;unsigned element_bytes=4;unsigned tail_lanes=1;unsigned source_bytes=4;};
  std::unordered_map<std::uint64_t,Function> functions_;
};
}
