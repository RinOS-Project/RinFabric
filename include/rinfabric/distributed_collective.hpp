// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/collective_rendezvous.hpp>
#include <rinfabric/adaptive_window.hpp>
#include <rinfabric/adaptive_tile.hpp>
#include <rinfabric/tls.hpp>
#include <rinfabric/peer_transfer.hpp>
namespace rinfabric {
// Dedicated authenticated cross-process reference transport. One fixed
// rank set per server invocation; no process-local pointer/handle on wire.
// Tickets are independent cryptographically random 32-byte credentials,
// provisioned out of band and consumed once by the server's admission.
using DistributedTicket=std::array<std::uint8_t,32>;
inline constexpr std::size_t distributed_round_budget=8*1024*1024;
// Operation numbers match RendezvousRequest. The byte count is the full
// tensor for broadcast/allreduce, a per-rank shard for gather/scatter.
// The aggregate input per TILE fits distributed_round_budget; a
// logical operation may span multiple tiles under one absolute deadline.
// Typed reductions support little-endian integer and floating types.
// Integer SUM/PROD wrap modulo the element width, signed MAX/MIN
// compare two's-complement values and AVG truncates the exact mean
// toward zero without intermediate overflow.
// FP8 and half formats accumulate rank-ordered in FP32 and round once to
// nearest-even; FP64 is computed in binary64.
// Stable distributed wire type IDs (not NCCL enum values).
// Legacy preserves byte-copy and FP32 SUM for untyped V1 callers.
enum class DistributedType:std::uint32_t {
  legacy=0,i8=1,u8=2,i32=3,u32=4,i64=5,u64=6,f16=7,f32=8,f64=9,bf16=10,e4m3=11,e5m2=12
};
constexpr unsigned distributed_width(DistributedType type,std::uint32_t op)noexcept{
  switch(type){
    case DistributedType::legacy:return op>=2?4:1;
    case DistributedType::i8:case DistributedType::u8:
    case DistributedType::e4m3:case DistributedType::e5m2:return 1;
    case DistributedType::f16:case DistributedType::bf16:return 2;
    case DistributedType::i32:case DistributedType::u32:case DistributedType::f32:return 4;
    case DistributedType::i64:case DistributedType::u64:case DistributedType::f64:return 8;
    default:return 0;
  }
}
constexpr bool distributed_type_supported(DistributedType type,std::uint32_t op)noexcept{
  return op<=3&&distributed_width(type,op)!=0;
}
enum class DistributedReduction:std::uint32_t {sum=0,prod=1,max=2,min=3,avg=4};
constexpr bool distributed_reduction_supported(DistributedType type,std::uint32_t op,DistributedReduction red)noexcept{
  return op<=3&&distributed_type_supported(type,op)&&
    static_cast<std::uint32_t>(red)<=4&&
    ((op>=2&&type!=DistributedType::legacy)||red==DistributedReduction::sum);
}
// Distributed-only operation codes. P2P root is the remote peer rank.
inline constexpr std::uint32_t distributed_send_op=5,distributed_recv_op=6,distributed_exchange_op=7,distributed_cycle_op=8;
inline constexpr std::size_t distributed_pair_parallelism=4;
inline constexpr std::size_t distributed_cycle_parallelism=distributed_pair_parallelism;
// Reserved host-only control op; not a supported GPU tensor request.
inline constexpr std::uint32_t distributed_split_control_op=10;
constexpr bool valid_split_control(std::uint64_t bytes)noexcept{return bytes==8||bytes==132||bytes==4;}
constexpr bool distributed_peer_op(std::uint32_t op)noexcept{
  return op==distributed_send_op||op==distributed_recv_op||op==distributed_exchange_op||op==distributed_cycle_op;
}
constexpr bool distributed_request_supported(DistributedType type,std::uint32_t op,DistributedReduction red)noexcept{
  if(distributed_peer_op(op))
    return type!=DistributedType::legacy&&distributed_width(type,op)&&red==DistributedReduction::sum;
  return distributed_reduction_supported(type,op,red);
}
struct DistributedRequest {
  std::uint32_t op=0;
  std::uint64_t bytes=0;
  std::size_t root=0;
  DistributedType type=DistributedType::legacy;
  DistributedReduction reduction=DistributedReduction::sum;
  // Only cycle exchange uses a distinct source rank; root is destination.
  std::size_t source=0;
  constexpr DistributedRequest(std::uint32_t o=0,std::uint64_t b=0,std::size_t r=0,
      DistributedType t=DistributedType::legacy,DistributedReduction red=DistributedReduction::sum,std::size_t src=0)
      :op(o),bytes(b),root(r),type(t),reduction(red),source(src){}
  constexpr DistributedRequest(RendezvousRequest r):DistributedRequest(r.op,r.bytes,r.root){}
};
struct DistributedProgress {
  IoStatus io=IoStatus::error;
  // Confirmed bytes per shard (AllGather: each output shard prefix).
  // All participating ranks completed their writes/fences; for P2P
  // only the receiver writes for unidirectional P2P. A duplex exchange
  // confirms both peers' writes before either advances.
  std::uint64_t completed=0;
  // The next tile may be locally modified but not globally confirmed,
  // including when the final acknowledgement is lost.
  bool write_uncertain=false;
};
using DistributedRead=std::function<bool(std::uint64_t,std::span<std::uint8_t>)>;
using DistributedWrite=std::function<bool(std::uint64_t,std::span<const std::uint8_t>)>;
// Called once after all local shard writes for a tile, before sending
// the positive applied receipt. Must positively fence deferred writes.
using DistributedFinish=std::function<bool()>;
// Optional packed multi-shard callbacks. stride is the logical shard
// size and each packed slice contains the same tile extent.
using DistributedPackedRead=std::function<bool(std::uint64_t,std::uint64_t,std::size_t,std::span<std::uint8_t>)>;
using DistributedPackedWrite=std::function<bool(std::uint64_t,std::uint64_t,std::size_t,std::span<const std::uint8_t>)>;
// Optional separate memory-transport owner. Supplying a cancellation
// callback opts in to one-tile read-ahead: reads may run on another
// thread, never concurrently with write/finish. Caller guarantees
// future input is independent of current output. Stop must be a
// nonblocking signal, safe to invoke while a read is executing.
using DistributedPrefetchStop=std::function<void()>;
inline constexpr std::size_t distributed_prefetch_min_tile=64*1024;
inline constexpr std::size_t distributed_batch_limit=16;
inline constexpr std::size_t distributed_batch_parallelism=4;
inline constexpr std::size_t distributed_batch_tile_budget=distributed_round_budget/distributed_batch_parallelism;
struct DistributedPeerMessage {
  bool send=false;
  std::size_t peer=0;
  DistributedType type=DistributedType::legacy;
  std::uint64_t bytes=0;
};
using DistributedBatchRead=std::function<bool(std::size_t,std::uint64_t,std::span<std::uint8_t>)>;
using DistributedBatchWrite=std::function<bool(std::size_t,std::uint64_t,std::span<const std::uint8_t>)>;
// Directory and feature bits contain no allocation handle. Tickets
// are carried only inside the mutually authenticated coordinator TLS.
inline constexpr unsigned direct_ipc=1,direct_rdma=2,direct_aead=4,direct_fragments=8,direct_reuse=16,direct_rdma_reuse=32,direct_legacy_mask=15,direct_mask=63;
struct DistributedDirectPeer {
  PeerDirectory directory{};
  unsigned routes=0;
  std::function<bool(std::uint64_t,std::size_t,std::uint64_t,unsigned,PeerTicket&)> prepare;
  std::function<bool(std::uint64_t,std::size_t,std::uint64_t,const PeerTicket&)> send;
  std::function<bool()> receive;
  // Probe: 1 healthy, 0 absent, -1 fatal. Reset both endpoints only
  // before any ticket or payload. Enable is called after the joint gate.
  std::function<int(std::uint64_t,bool)> probe;
  std::function<bool(std::uint64_t,bool)> reset;
  std::function<void()> enable_reuse;
  // Cycle requires disjoint input/output for the entire operation.
  // Never set this for an in-place or partially overlapping tensor.
  bool cycle_disjoint=false;
  // Snapshot this tile into private device scratch and positively fence.
  // send must use that snapshot, never the possibly overwritten input.
  // Only offered when scratch has been reserved before admission.
  std::function<bool(std::uint64_t,std::size_t)> cycle_stage;
};
// Rank-zero GPU accumulator, private device storage. Each callback is
// synchronous and must positively complete its device work before return.
struct DistributedGpuReduce {
  std::function<bool(std::uint64_t,std::size_t)> begin;
  std::function<bool(std::span<const std::uint8_t>)> add;
  std::function<bool(std::span<std::uint8_t>)> read;
};
// Direct rank-ordered ReduceScatter. All intermediate output is private
// GPU storage; commit is called only after all input reads complete.
struct DistributedDirectScatter {
  PeerDirectory directory{};
  unsigned routes=0;
  std::function<bool(std::uint64_t,std::size_t,bool)> local;
  std::function<bool(std::uint64_t,std::size_t,std::uint64_t,const PeerTicket&)> send;
  std::function<bool(std::size_t,std::uint64_t,unsigned,PeerTicket&)> prepare;
  std::function<bool(std::size_t,bool)> receive;
  std::function<bool(std::uint64_t,std::size_t)> commit;
  // V26 bilateral recovery; select is called for each admitted edge.
  std::function<int(std::uint64_t,bool)> probe;
  std::function<bool(std::uint64_t,bool)> reset;
  std::function<void(bool)> select_reuse;
  // V27 AllGather shares the edge scheduler and send/local/receive
  // callbacks, but receives directly at the logical output offset.
  // local takes the output offset; send takes the input offset.
  // No accumulator commit callback is used for AllGather.
  std::function<bool(std::uint64_t,std::size_t,std::uint64_t,unsigned,PeerTicket&)> gather_prepare;
  // V28 sends the reduced output and receives into output, not scratch.
  std::function<bool(std::uint64_t,std::size_t,std::uint64_t,const PeerTicket&)> reduced_send;
  std::function<bool()> gather_receive;
  // Ring uses two private alternating tiles. Receive adds local input
  // into the alternate tile; advance swaps only after local send/receive.
  std::function<bool(std::size_t,std::uint64_t,const PeerTicket&)> ring_send;
  std::function<bool(std::uint64_t,std::size_t)> ring_receive;
  std::function<bool(std::size_t)> ring_advance;
  // Tree reuses the private accumulator send and child-add callbacks.
  bool tree_enabled=false;
  // V34: logical lengths remain narrow bytes, but partial peer payloads
  // are FP32 (twice the length). Separate receive admission avoids
  // interpreting an ordinary V33 input as a partial accumulator.
  std::function<bool(std::size_t,std::uint64_t,unsigned,PeerTicket&)> partial_prepare;
  std::function<bool(std::size_t)> partial_receive;
};
inline constexpr std::size_t distributed_gpu_reduce_tile=1024*1024;
inline constexpr std::size_t distributed_tree_threshold=256*1024;
inline constexpr std::size_t distributed_fp8_reduce_tile=512*1024;
inline constexpr std::size_t distributed_fp8_partial_tile=distributed_gpu_reduce_tile/4;
inline constexpr std::size_t distributed_narrow_partial_tile=distributed_gpu_reduce_tile/2;
inline constexpr std::size_t distributed_scatter_parallelism=distributed_pair_parallelism;
class DistributedRank {
  std::unique_ptr<TlsStream> stream_;
  std::size_t rank_,ranks_;
  std::uint64_t sequence_=1;
  AdaptiveWindow adaptive_window_;
  AdaptiveTile adaptive_tile_;
  bool adaptive_tile_group_=false,adaptive_batch_group_=false,direct_peer_group_=false,direct_reuse_group_=false,direct_batch_group_=false,direct_cycle_group_=false,cycle_stage_group_=false,gpu_reduce_group_=false,direct_scatter_group_=false,scatter_parallel_group_=false,direct_gather_group_=false,direct_allreduce_group_=false,ring_allreduce_group_=false,tree_allreduce_group_=false,topology_group_=false,narrow_reduce_group_=false,narrow_direct_group_=false,narrow_partial_group_=false,fp8_reduce_group_=false,fp8_direct_group_=false,fp8_partial_group_=false,fp64_reduce_group_=false,extrema_group_=false,narrow_extrema_group_=false,arithmetic_group_=false,narrow_arithmetic_group_=false,integer_reduce_group_=false,integer_average_group_=false,integer_topology_group_=false,float_topology_group_=false;
  struct BatchTileHistory {
    AdaptiveTile policy;
    std::size_t peer=0;
    DistributedType type=DistributedType::legacy;
    bool valid=false;
  };
  std::array<BatchTileHistory,distributed_batch_limit> adaptive_batch_;
  bool window_group_=false,peer_window_group_=false,cycle_window_group_=false,batch_window_group_=false;
  DistributedRank(std::unique_ptr<TlsStream> stream,std::size_t rank,std::size_t ranks,bool window,bool peer_window,bool cycle_window,bool batch_window,bool adaptive_tile,bool adaptive_batch,bool direct_peer,bool direct_reuse,bool direct_batch,bool direct_cycle,bool cycle_stage,bool gpu_reduce,bool direct_scatter,bool scatter_parallel,bool direct_gather,bool direct_allreduce,bool ring_allreduce,bool tree_allreduce,bool topology,bool narrow_reduce,bool narrow_direct,bool narrow_partial,bool fp8_reduce,bool fp8_direct,bool fp8_partial,bool fp64_reduce,bool extrema,bool narrow_extrema,bool arithmetic,bool narrow_arithmetic,bool integer_reduce,bool integer_average,bool integer_topology,bool float_topology)
    :stream_(std::move(stream)),rank_(rank),ranks_(ranks),adaptive_tile_group_(adaptive_tile),adaptive_batch_group_(adaptive_batch),direct_peer_group_(direct_peer),direct_reuse_group_(direct_reuse),direct_batch_group_(direct_batch),direct_cycle_group_(direct_cycle),cycle_stage_group_(cycle_stage),gpu_reduce_group_(gpu_reduce),direct_scatter_group_(direct_scatter),scatter_parallel_group_(scatter_parallel),direct_gather_group_(direct_gather),direct_allreduce_group_(direct_allreduce),ring_allreduce_group_(ring_allreduce),tree_allreduce_group_(tree_allreduce),topology_group_(topology),narrow_reduce_group_(narrow_reduce),narrow_direct_group_(narrow_direct),narrow_partial_group_(narrow_partial),fp8_reduce_group_(fp8_reduce),fp8_direct_group_(fp8_direct),fp8_partial_group_(fp8_partial),fp64_reduce_group_(fp64_reduce),extrema_group_(extrema),narrow_extrema_group_(narrow_extrema),arithmetic_group_(arithmetic),narrow_arithmetic_group_(narrow_arithmetic),integer_reduce_group_(integer_reduce),integer_average_group_(integer_average),integer_topology_group_(integer_topology),float_topology_group_(float_topology),window_group_(window),peer_window_group_(peer_window),cycle_window_group_(cycle_window),batch_window_group_(batch_window){}
public:
  static std::unique_ptr<DistributedRank> connect(std::string_view address,std::uint16_t port,
    const TlsConfig&,std::size_t rank,std::size_t ranks,const DistributedTicket&,TcpDeadline,IoStatus&,
    std::shared_ptr<const IoCancellation> cancel={},bool peer_window=true,bool cycle_window=true,bool batch_window=true,bool adaptive_tile=true,bool adaptive_batch=true,bool direct_peer=true,bool direct_reuse=true,bool direct_batch=true,bool direct_cycle=true,bool cycle_stage=true,bool gpu_reduce=true,bool direct_scatter=true,bool scatter_parallel=true,bool direct_gather=true,bool direct_allreduce=true,bool ring_allreduce=true,bool tree_allreduce=true,bool topology=true,bool narrow_reduce=true,bool narrow_direct=true,bool narrow_partial=true,bool fp8_reduce=true,bool fp8_direct=true,bool fp8_partial=true,bool fp64_reduce=true,bool extrema=true,bool narrow_extrema=true,bool arithmetic=true,bool narrow_arithmetic=true,bool integer_reduce=true,bool integer_average=true,bool integer_topology=true,bool float_topology=true);
  bool supports_direct_peer()const noexcept{return direct_peer_group_;}
  bool supports_direct_batch()const noexcept{return direct_batch_group_;}
  bool supports_direct_cycle()const noexcept{return direct_cycle_group_;}
  bool supports_cycle_stage()const noexcept{return cycle_stage_group_;}
  bool supports_gpu_reduce()const noexcept{return gpu_reduce_group_;}
  bool supports_direct_scatter()const noexcept{return direct_scatter_group_;}
  bool supports_scatter_parallel()const noexcept{return scatter_parallel_group_;}
  bool supports_direct_gather()const noexcept{return direct_gather_group_;}
  bool supports_direct_allreduce()const noexcept{return direct_allreduce_group_;}
  bool supports_ring_allreduce()const noexcept{return ring_allreduce_group_;}
  bool supports_tree_allreduce()const noexcept{return tree_allreduce_group_;}
  bool supports_topology()const noexcept{return topology_group_;}
  bool supports_narrow_reduce()const noexcept{return narrow_reduce_group_;}
  bool supports_narrow_direct()const noexcept{return narrow_direct_group_;}
  bool supports_narrow_partial()const noexcept{return narrow_partial_group_;}
  bool supports_fp8_reduce()const noexcept{return fp8_reduce_group_;}
  bool supports_fp8_direct()const noexcept{return fp8_direct_group_;}
  bool supports_fp8_partial()const noexcept{return fp8_partial_group_;}
  bool supports_fp64_reduce()const noexcept{return fp64_reduce_group_;}
  bool supports_extrema()const noexcept{return extrema_group_;}
  bool supports_narrow_extrema()const noexcept{return narrow_extrema_group_;}
  bool supports_arithmetic()const noexcept{return arithmetic_group_;}
  bool supports_narrow_arithmetic()const noexcept{return narrow_arithmetic_group_;}
  bool supports_integer_reduce()const noexcept{return integer_reduce_group_;}
  bool supports_integer_average()const noexcept{return integer_average_group_;}
  bool supports_integer_topology()const noexcept{return integer_topology_group_;}
  bool supports_float_topology()const noexcept{return float_topology_group_;}
  // One caller owns this connection. Each tile is written only after
  // all ranks receive it, and confirmed only after all rank writes
  // succeed. Failed operations may have modified output; no replay.
  // Span input/output must be disjoint or an exact supported in-place
  // alias (broadcast/allreduce, own gather/scatter shard).
  IoStatus submit(DistributedRequest,std::span<const std::uint8_t> input,
    std::span<std::uint8_t> output,TcpDeadline);
  DistributedProgress submit_progress(DistributedRequest,std::span<const std::uint8_t> input,
    std::span<std::uint8_t> output,TcpDeadline);
  // Bounded streaming path for remote GPU staging. Callbacks use
  // logical rank-local tensor offsets and must preserve future input
  // bytes. P2P send has only input; receive has only output. Exchange
  // has equal-sized input/output and accepts only disjoint or exact aliases.
  // The two
  // peers must submit matching type/extent and reciprocal rank IDs;
  // other ranks need not submit. Writes must be synchronous unless a finish callback positively
  // completes all deferred writes before it returns. A false/throwing
  // callback closes the connection. No callback may reenter this object;
  // scratch is borrowed only during the call.
  DistributedProgress submit_tiles(DistributedRequest,const DistributedRead&,
    const DistributedWrite&,TcpDeadline,const DistributedFinish& finish={},
    const DistributedPackedRead& packed_read={},const DistributedPackedWrite& packed_write={},
    const DistributedPrefetchStop& stop_prefetch={},bool output_window=false,const DistributedDirectPeer* direct=nullptr,const DistributedGpuReduce* gpu_reduce=nullptr,const DistributedDirectScatter* scatter=nullptr);
  // Batch of 1..16 send/recv messages, matched FIFO per directed edge.
  // Callbacks must keep all sends readable and receive ranges disjoint.
  // completed counts confirmed LOCAL bytes summed across messages.
  // Success requires completion of the entire connected component.
  DistributedProgress submit_peer_batch(std::span<const DistributedPeerMessage>,
    const DistributedBatchRead&,const DistributedBatchWrite&,TcpDeadline,const DistributedFinish& finish={},
    const DistributedPrefetchStop& stop_writer={},std::span<const DistributedDirectPeer> directs={});
  // Fixed split control records, rank-ordered allgather, disjoint spans.
  IoStatus split_control(std::span<const std::uint8_t>,std::span<std::uint8_t>,TcpDeadline);
  // Collective close: every rank must call in matching sequence.
  IoStatus close(TcpDeadline);
};
// Accept exactly one authenticated rank per ticket, then execute matching
// rounds until collective close. Any malformed/missing/duplicate rank,
// metadata mismatch or I/O failure closes the entire group. No retry.
IoStatus serve_distributed_group(TcpListener&,const TlsConfig&,
    std::span<const DistributedTicket>,TcpDeadline join_deadline,
    std::chrono::milliseconds round_timeout);
// Automatic bootstrap uses a bearer group ID: every trusted holder can
// derive any rank ticket. Use individually provisioned tickets instead
// when rank-to-rank identity isolation is required. Never log this ID.
using DistributedBootstrapId=std::array<std::uint8_t,128>;
struct DistributedBootstrapEndpoint {
  std::string address;
  std::uint16_t port=0;
};
bool is_distributed_bootstrap(const DistributedBootstrapId&)noexcept;
// Bind an explicit numeric IPv4 address on an ephemeral port and create
// a fresh CSPRNG secret. The listener is returned only on success.
std::unique_ptr<TcpListener> prepare_distributed_bootstrap(std::string_view address,
    DistributedBootstrapId&);
bool decode_distributed_bootstrap(const DistributedBootstrapId&,std::size_t rank,std::size_t ranks,
    DistributedBootstrapEndpoint&,DistributedTicket&);
IoStatus serve_distributed_bootstrap(TcpListener&,const TlsConfig&,const DistributedBootstrapId&,
    TcpDeadline join_deadline,std::chrono::milliseconds round_timeout);
}
