// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/virtual_address.hpp>
#include <rinfabric/memory_rpc.hpp>
#include <rinfabric/collective.hpp>
namespace rinfabric {
struct PointerReply {IoStatus io;MemoryStatus status;std::uint64_t pointer=0;};
// Externally serialized adapter. Owns one connection and invalidates its tokens at destruction.
// Calls may originate on different threads only when protected by a common mutex.
class RemotePointers {
public:
  RemotePointers(std::unique_ptr<RemoteMemory>,VirtualAddressSpace&,std::uint64_t session);
  ~RemotePointers();
  RemotePointers(const RemotePointers&)=delete;
  RemotePointers& operator=(const RemotePointers&)=delete;
  MemoryReply reset_context(TcpDeadline);
  MemoryReply memory_info(TcpDeadline);
  MemoryReply reserve_staging(bool download,std::uint64_t count,TcpDeadline);
  MemoryReply transfer_credits(TransferCredits&,TcpDeadline);
  MemoryReply query_transfer(std::uint64_t receipt,TcpDeadline);
  MemoryReply query_transfers(std::span<const std::uint64_t>,std::span<MemoryStatus>,TcpDeadline);
  MemoryReply submit_batch(std::span<const SubmissionCommand>,std::span<SubmissionResult>,TcpDeadline);
  PointerReply allocate(std::uint64_t,TcpDeadline);
  MemoryReply free(std::uint64_t,TcpDeadline);
  TransferResult upload(std::uint64_t,std::span<const std::uint8_t>,TcpDeadline);
  TransferResult download(std::uint64_t,std::span<std::uint8_t>,TcpDeadline);
  // Internal cached range path. Only use a view validated and pinned
  // by the context owner, with an independent operation lease. Never
  // retain a view across a context reset or transport invalidation.
  TransferResult upload_resolved(const RemoteRange&,std::uint64_t extent,std::uint64_t off,
    std::span<const std::uint8_t>,TcpDeadline);
  TransferResult download_resolved(const RemoteRange&,std::uint64_t extent,std::uint64_t off,
    std::span<std::uint8_t>,TcpDeadline);
  TransferResult transfer_strided_resolved(const RemoteRange&,std::uint64_t extent,std::uint64_t off,
    std::uint64_t stride,std::size_t shard,std::span<const std::uint8_t> upload,
    std::span<std::uint8_t> download,TcpDeadline);
  MemoryReply direct_directory(PeerDirectory&,unsigned& routes,TcpDeadline);
  MemoryReply direct_channel(std::uint64_t peer,bool outgoing,bool reset,TcpDeadline);
  MemoryReply direct_prepare(const RemoteRange&,std::uint64_t extent,std::uint64_t off,std::size_t bytes,
    std::uint64_t source,unsigned routes,PeerTicket&,TcpDeadline,bool reuse=false);
  MemoryReply direct_send(const RemoteRange&,std::uint64_t extent,std::uint64_t off,std::size_t bytes,
    std::uint64_t destination,const PeerTicket&,TcpDeadline,bool reuse=false);
  MemoryReply direct_receive(TcpDeadline);
  MemoryReply direct_cancel(TcpDeadline);
  MemoryReply reserve_cycle_scratch(std::size_t,TcpDeadline);
  MemoryReply stage_cycle_scratch(const RemoteRange&,std::uint64_t extent,std::uint64_t off,std::size_t,TcpDeadline);
  MemoryReply send_cycle_scratch(std::size_t,std::uint64_t destination,const PeerTicket&,TcpDeadline,bool reuse);
  // On failure, do not free potentially in-flight device storage; disconnect.
  MemoryReply release_cycle_scratch(TcpDeadline,bool completed) noexcept;
  MemoryReply reserve_gpu_reduce(std::size_t,TcpDeadline,unsigned narrow_format=0,bool partial=false,unsigned operation=0,unsigned divisor=0);
  bool supports_narrow_partial()const noexcept{return reduce_wide_ready_;}
  MemoryReply begin_gpu_reduce(const RemoteRange&,std::uint64_t extent,std::uint64_t off,std::size_t,TcpDeadline);
  MemoryReply add_gpu_reduce(std::span<const std::uint8_t>,TcpDeadline);
  MemoryReply read_gpu_reduce(std::span<std::uint8_t>,TcpDeadline);
  MemoryReply release_gpu_reduce(TcpDeadline,bool completed) noexcept;
  MemoryReply local_gpu_scatter(const RemoteRange&,std::uint64_t,std::uint64_t,std::size_t,bool,TcpDeadline);
  MemoryReply prepare_gpu_scatter(std::size_t,std::uint64_t,unsigned,PeerTicket&,TcpDeadline,bool reuse=false);
  MemoryReply receive_gpu_scatter(std::size_t,bool,TcpDeadline);
  MemoryReply prepare_gpu_partial(std::size_t,std::uint64_t,unsigned,PeerTicket&,TcpDeadline,bool reuse);
  MemoryReply receive_gpu_partial(std::size_t,TcpDeadline);
  MemoryReply send_gpu_ring(std::size_t,std::uint64_t,const PeerTicket&,TcpDeadline,bool reuse);
  MemoryReply receive_gpu_ring(const RemoteRange&,std::uint64_t,std::uint64_t,std::size_t,TcpDeadline);
  bool advance_gpu_ring(std::size_t) noexcept;
  MemoryReply commit_gpu_scatter(const RemoteRange&,std::uint64_t,std::uint64_t,std::size_t,TcpDeadline);
  MemoryReply direct_local_copy(const RemoteRange& dst,std::uint64_t dst_extent,std::uint64_t dst_off,
    const RemoteRange& src,std::uint64_t src_extent,std::uint64_t src_off,std::size_t,TcpDeadline);
  MemoryReply copy(std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,TcpDeadline);
  // Both adapters must be exclusively owned and previously fenced.
  TransferResult copy_from(RemotePointers& source,std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,TcpDeadline);
  enum class CollectiveOp {broadcast,allgather,allreduce_f32,reduce_scatter_f32};
  struct CollectiveRank {RemotePointers* owner;std::uint64_t send,recv;};
  // All owners must remain exclusively locked and fenced until return.
  // bytes is the per-rank shard size (full size for broadcast/allreduce).
  static CollectiveResult collective(CollectiveOp,std::span<const CollectiveRank>,std::uint64_t bytes,std::size_t root,TcpDeadline);
  MemoryReply download_async(std::uint64_t src,std::uint64_t bytes,std::uint64_t stream,TcpDeadline);
  MemoryReply collect_download(std::uint64_t ticket,std::uint64_t bytes,TcpDeadline);
  TransferResult collect_download_batch(std::span<const DownloadRequest>,std::span<std::uint8_t>,TcpDeadline);
  TransferResult upload_async_all(std::uint64_t dst,std::span<const std::uint8_t>,std::uint64_t stream,TcpDeadline,std::span<std::uint64_t> receipts={});
  MemoryReply upload_async(std::uint64_t dst,std::span<const std::uint8_t>,std::uint64_t stream,TcpDeadline);
  MemoryReply copy_async(std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,std::uint64_t stream,TcpDeadline);
  std::optional<KernelArg> buffer_arg(std::uint64_t) const;
  bool active() const noexcept{return remote_&&remote_->active();}
  // Owner-only; caller holds the logical context lock. Detach after
  // the distributed phase so healthy unrelated RPCs remain usable.
  void set_cancellation(std::shared_ptr<const IoCancellation>) noexcept;
  MemoryReply stream_create(TcpDeadline);
  MemoryReply stream_destroy(std::uint64_t,TcpDeadline);
  MemoryReply stream_sync(std::uint64_t,TcpDeadline);
  MemoryReply stream_query(std::uint64_t,TcpDeadline);
  MemoryReply event_create(TcpDeadline);
  MemoryReply event_destroy(std::uint64_t,TcpDeadline);
  MemoryReply event_sync(std::uint64_t,TcpDeadline);
  MemoryReply event_query(std::uint64_t,TcpDeadline);
  MemoryReply event_record(std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply stream_wait_event(std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply context_sync(TcpDeadline);
  MemoryReply load_image(ImageKind,std::span<const std::uint8_t>,TcpDeadline);
  MemoryReply load_ptx(std::string_view,TcpDeadline);
  MemoryReply unload_module(std::uint64_t,TcpDeadline);
  MemoryReply get_function(std::uint64_t,std::string_view,TcpDeadline);
  MemoryReply parameter_info(std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply release_function(std::uint64_t,TcpDeadline);
  MemoryReply launch(std::uint64_t,std::uint64_t,LaunchShape,std::span<const KernelArg>,TcpDeadline);
  MemoryReply close(TcpDeadline);
private:
  void invalidate() noexcept;
  std::unique_ptr<RemoteMemory> remote_;
  VirtualAddressSpace& space_;
  std::uint64_t session_;
  std::uint64_t cycle_scratch_=0;
  std::size_t cycle_scratch_bytes_=0,cycle_staged_bytes_=0;
  std::uint64_t reduce_acc_=0,reduce_tmp_=0;
  std::size_t reduce_capacity_=0,reduce_bytes_=0,ring_received_bytes_=0;
  unsigned reduce_operation_=0,reduce_divisor_=0;
  unsigned reduce_narrow_format_=0; // 0 FP32, 1 FP16, 2 BF16, 3 E4M3FN, 4 E5M2, 5 FP64
  bool reduce_wide_ready_=false;
};
}
