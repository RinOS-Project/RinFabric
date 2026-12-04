// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory_rpc.hpp>
namespace rinfabric {
inline constexpr std::size_t collective_rank_limit=64,collective_chunk_limit=2*1024*1024;
// Borrowed session-scoped allocation range. Rank is the index in the
// view array, never a physical GPU ordinal or globally valid handle.
struct TensorView {
  RemoteMemory* session=nullptr;
  std::uint64_t handle=0,offset=0,bytes=0;
};
enum class CollectivePhase {validation,prepare,read,write,complete};
struct CollectiveResult {
  IoStatus io=IoStatus::ok;
  MemoryStatus status=MemoryStatus::invalid;
  CollectivePhase phase=CollectivePhase::validation;
  std::size_t failed_rank=collective_rank_limit;
  // Positively acknowledged output prefix per rank (rank-major for gather).
  std::array<std::uint64_t,collective_rank_limit> written{};
  std::uint64_t common_prefix=0;
  bool write_uncertain=false;
};
// Synchronous coordinator, no ownership of session or allocation lifetime.
// Caller exclusively owns every distinct session for the entire collective,
// fences prior work as needed and never accesses output until return.
// No rollback/replay; on failure output may be partially modified.
class Collective {
public:
  explicit Collective(std::size_t chunk_bytes=collective_chunk_limit)noexcept:chunk_(chunk_bytes){}
  CollectiveResult broadcast(std::span<const TensorView> ranks,std::size_t root,TcpDeadline)const;
  // Equal-size rank-local shards -> full rank-major tensor on every rank.
  // Input and output must be disjoint.
  CollectiveResult allgather(std::span<const TensorView> input,std::span<const TensorView> output,TcpDeadline)const;
  // IEEE754 binary32 little-endian; deterministic rank-order host sum.
  // Exact rank-local in-place alias or disjoint output are both permitted.
  CollectiveResult allreduce_sum_f32(std::span<const TensorView> input,std::span<const TensorView> output,TcpDeadline)const;
private:
  std::size_t chunk_;
};
}
