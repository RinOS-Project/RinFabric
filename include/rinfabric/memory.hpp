// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/session.hpp>
#include <memory>
#include <thread>
namespace rinfabric {
enum class MemoryStatus { ok, unavailable, driver_error, invalid, limit };
using DeviceAddress=std::uint64_t;
class MemoryBackend {
public:
  virtual ~MemoryBackend()=default;
  virtual MemoryStatus allocate(std::size_t,DeviceAddress&)=0;
  virtual MemoryStatus free(DeviceAddress)=0;
  virtual MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)=0;
  virtual MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)=0;
  virtual MemoryStatus copy(DeviceAddress dst,DeviceAddress src,std::size_t)=0;
};
// Dedicated CUDA context; create, use and destroy on the same worker thread.
std::unique_ptr<MemoryBackend> open_cuda_memory(std::uint32_t ordinal,MemoryStatus&);
struct AllocationResult { MemoryStatus status; std::uint64_t handle=0; };
class MemorySession {
public:
  MemorySession(std::unique_ptr<MemoryBackend>,std::uint64_t bytes,std::size_t objects);
  ~MemorySession();
  MemorySession(const MemorySession&)=delete;
  MemorySession& operator=(const MemorySession&)=delete;
  AllocationResult allocate(std::uint64_t bytes);
  MemoryStatus free(std::uint64_t handle);
  MemoryStatus upload(std::uint64_t handle,std::uint64_t offset,std::span<const std::uint8_t>);
  MemoryStatus download(std::uint64_t handle,std::uint64_t offset,std::span<std::uint8_t>);
  MemoryStatus copy(std::uint64_t dst,std::uint64_t dst_offset,std::uint64_t src,std::uint64_t src_offset,std::uint64_t bytes);
  std::uint64_t used_bytes() const noexcept {return ledger_.used_bytes();}
private:
  struct Allocation {DeviceAddress address;std::uint64_t bytes;};
  std::optional<DeviceAddress> resolve(std::uint64_t,std::uint64_t,std::uint64_t) const;
  std::unique_ptr<MemoryBackend> backend_;
  ResourceLedger ledger_;
  std::unordered_map<std::uint64_t,Allocation> allocations_;
};
}
