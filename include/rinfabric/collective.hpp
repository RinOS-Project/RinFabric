// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory_rpc.hpp>
namespace rinfabric {
inline constexpr std::size_t collective_rank_limit=64,collective_chunk_limit=2*1024*1024,collective_parallel_limit=4;
// Borrowed session-scoped allocation range. Rank is the index in the
// view array, never a physical GPU ordinal or globally valid handle.
struct TensorView {
  RemoteMemory* session=nullptr;
  std::uint64_t handle=0,offset=0,bytes=0;
};
enum class CollectivePhase {validation,prepare,read,write,complete,graph,reduce,cleanup};
enum class ReductionPath {host,gpu,ring,tree};
// Observed mixed RPC service cost, not a physical peer-link measurement.
// Zero samples means the conservative defaults were used.
struct RankLinkCost {
  double service_ns=1000000.0,bytes_per_ns=0.125;
  std::uint64_t samples=0;
};
struct CollectivePlan {
  ReductionPath preferred=ReductionPath::host;
  std::size_t ranks=0,levels=0;
  std::array<std::size_t,collective_rank_limit> tree_order{},ring_order{};
  std::array<RankLinkCost,collective_rank_limit> links{};
  double tree_estimated_ns=0,ring_estimated_ns=0;
  std::size_t measured_edges=0,tree_direct_edges=0,ring_direct_edges=0;
  double ring_original_edge_ns=0,ring_selected_edge_ns=0;
  std::size_t local_groups=0,intergroup_tree_edges=0;
  bool hierarchical=false;
};
struct CollectiveResult {
  IoStatus io=IoStatus::ok;
  MemoryStatus status=MemoryStatus::invalid;
  CollectivePhase phase=CollectivePhase::validation;
  std::size_t failed_rank=collective_rank_limit;
  // Positively acknowledged output prefix per rank (rank-major for gather).
  std::array<std::uint64_t,collective_rank_limit> written{};
  std::uint64_t common_prefix=0;
  bool write_uncertain=false;
  std::uint64_t failed_ranks=0,uncertain_ranks=0;
  ReductionPath reduction=ReductionPath::host;
  // Ring gather may acknowledge disjoint ranges beyond written[].
  std::uint64_t nonprefix_ranks=0;
  std::uint64_t direct_bytes=0;
  // Private receiver-local reductions started without a round-wide receive barrier (Tree/Ring).
  std::uint64_t pipelined_reductions=0;
  // Positively acknowledged fixed reductions on private explicit streams.
  std::uint64_t async_reductions=0;
  // Next tree tile / ring stripe copies admitted during a pending ordered receive.
  std::uint64_t peer_prefetches=0;
  std::size_t peer_channel_probes=0,peer_channel_resets=0;
  bool hierarchical=false;
  std::size_t local_groups=0,intergroup_tree_edges=0;
  std::array<std::size_t,collective_rank_limit> ring_order{};
};
struct RankGraph {
  RemoteMemory* session=nullptr;
  std::span<const SubmissionCommand> commands;
  std::span<const std::uint32_t> after;
};
struct RankGraphResult {
  IoStatus io=IoStatus::ok;
  MemoryStatus status=MemoryStatus::invalid;
  bool attempted=false,acknowledged=false,fenced=false;
  std::array<SubmissionResult,copy_graph_limit> nodes{};
};
struct GraphGroupResult {
  IoStatus io=IoStatus::ok;
  MemoryStatus status=MemoryStatus::invalid;
  std::size_t failed_rank=collective_rank_limit;
  std::uint64_t failed_ranks=0;
  std::array<RankGraphResult,collective_rank_limit> ranks{};
};
// Synchronous coordinator, no ownership of session or allocation lifetime.
// Caller exclusively lends every distinct session to the coordinator for the
// entire collective; worker threads may use different sessions concurrently,
// fences prior work as needed and never accesses output until return.
// No rollback/replay; on failure output may be partially modified.
class Collective {
public:
  explicit Collective(std::size_t chunk_bytes=collective_chunk_limit,std::size_t parallelism=collective_parallel_limit)noexcept:chunk_(chunk_bytes),parallel_(parallelism){}
  // Copy between two distinct authenticated sessions. Direct peer when
  // configured; otherwise bounded relay. No replay after rendezvous starts.
  CollectiveResult copy_between(TensorView src,TensorView dst,TcpDeadline)const;
  CollectiveResult broadcast(std::span<const TensorView> ranks,std::size_t root,TcpDeadline)const;
  // Equal-size rank-local shards -> full rank-major tensor on every rank.
  // Input and output must be disjoint.
  CollectiveResult allgather(std::span<const TensorView> input,std::span<const TensorView> output,TcpDeadline)const;
  // IEEE754 binary32 little-endian; deterministic per-route sum order.
  // Ring uses cyclic rank order and may differ in floating-point rounding.
  // Exact rank-local in-place alias or disjoint output are both permitted.
  CollectiveResult allreduce_sum_f32(std::span<const TensorView> input,std::span<const TensorView> output,TcpDeadline)const;
  // Explicit ring algorithm, no fallback. Equal-length full tensors,
  // exact in-place or disjoint ranges. GPU support required on all ranks.
  CollectiveResult allreduce_ring_sum_f32(std::span<const TensorView>,std::span<const TensorView>,TcpDeadline)const;
  // Explicit tree algorithm (no fallback), with deterministic binary
  // pairing ordered by observed session cost. All ranks need GPU support.
  CollectiveResult allreduce_tree_sum_f32(std::span<const TensorView>,std::span<const TensorView>,TcpDeadline)const;
  // Read-only planning from exclusively owned sessions' RPC metrics.
  CollectivePlan plan_allreduce(std::span<const TensorView>)const noexcept;
  // Query authenticated peer directories and actual successful link history.
  // No probe payload or user data mutation; failure is reported, not ignored.
  MemoryReply plan_allreduce_observed(std::span<const TensorView>,CollectivePlan&,TcpDeadline)const;
  // Rank i receives shard i of the sum of full inputs. Equal shard sizes,
  // disjoint input/output or exact rank-local shard alias. Auto GPU ring,
  // host fallback only before output modification.
  CollectiveResult reduce_scatter_sum_f32(std::span<const TensorView>,std::span<const TensorView>,TcpDeadline)const;
  // Submit rank-local graphs concurrently, then synchronize each distinct
  // explicit stream in that graph. No cross-context event handles.
  GraphGroupResult run_graphs(std::span<const RankGraph>,TcpDeadline)const;
  // All graph streams must complete before the first collective read.
  // Graph results remain available even when a rank or collective fails.
  CollectiveResult allreduce_after_graphs(std::span<const RankGraph>,std::span<const TensorView> input,
      std::span<const TensorView> output,GraphGroupResult&,TcpDeadline)const;
private:
  std::size_t chunk_,parallel_;
};
}
