// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/collective.hpp>
#include <condition_variable>
#include <mutex>
#include <thread>
namespace rinfabric {
// Ranges refer to the session at the corresponding rank index, not a
// caller-owned TensorView pointer. Copy uses input rank 0/output rank 1.
struct AsyncTensorRange {std::uint64_t handle=0,offset=0,bytes=0;};
enum class AsyncCollectiveOp {copy,broadcast,allgather,allreduce,ring,tree,reduce_scatter};
inline constexpr unsigned async_collective_limit=4;
// One owning client-side operation. No concurrent RPCs on loaned sessions.
// Caller must relinquish all borrowed aliases until take_sessions succeeds.
// No cancellation or replay: dropping the job joins before closing sessions.
class AsyncCollectiveJob final {
public:
  ~AsyncCollectiveJob();
  AsyncCollectiveJob(const AsyncCollectiveJob&)=delete;
  AsyncCollectiveJob& operator=(const AsyncCollectiveJob&)=delete;
  // On admission, move all session owners into the job and clear their
  // original slots. On rejection, leave all owners unchanged.
  // status describes admission, not execution. Input/output descriptors
  // are copied; no caller storage is borrowed by the worker.
  static std::unique_ptr<AsyncCollectiveJob> start(
    Collective,AsyncCollectiveOp,std::span<std::unique_ptr<RemoteMemory>> sessions,
    std::span<const AsyncTensorRange> input,std::span<const AsyncTensorRange> output,
    std::size_t root,TcpDeadline,MemoryStatus& status);
  // No result means pending. Wait timeout does not cancel the operation.
  std::optional<CollectiveResult> query()const;
  std::optional<CollectiveResult> wait_until(TcpDeadline)const;
  // Owner-only, once, after positive completion. Destination slots must
  // be empty and exactly match the original rank count. No partial move.
  MemoryStatus take_sessions(std::span<std::unique_ptr<RemoteMemory>>);
private:
  AsyncCollectiveJob()=default;
  void execute()noexcept;
  Collective coordinator_{};
  AsyncCollectiveOp op_=AsyncCollectiveOp::copy;
  std::array<std::unique_ptr<RemoteMemory>,collective_rank_limit> sessions_{};
  std::array<TensorView,collective_rank_limit> input_{},output_{};
  std::size_t ranks_=0,inputs_=0,outputs_=0,root_=0;
  TcpDeadline deadline_{};
  mutable std::mutex mutex_;
  mutable std::condition_variable cv_;
  std::optional<CollectiveResult> result_;
  std::thread worker_;
  bool taken_=false;
};
}
