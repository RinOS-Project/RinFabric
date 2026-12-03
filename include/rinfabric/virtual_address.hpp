// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <cstddef>
#include <map>
#include <optional>
#include <mutex>
namespace rinfabric {
// Logical CUDA pointer tokens, not native or CPU-dereferenceable addresses.
struct RemoteRange {
  std::uint64_t session, handle, base, size, offset;
};
enum class AddressClass { outside, reserved_invalid, live };
class VirtualAddressSpace {
public:
  static constexpr std::uint64_t begin=0x0000400000000000ull;
  static constexpr std::uint64_t end=0x0000600000000000ull;
  static constexpr std::uint64_t alignment=65536;
  explicit VirtualAddressSpace(std::size_t max_live=1048576):max_live_(max_live){}
  // Configure once, before issuing any token. Caller owns the reservation.
  bool configure_reserved_range(std::uint64_t base,std::uint64_t bytes) noexcept;
  std::uint64_t range_begin() const noexcept{std::lock_guard lock(mutex_);return base_;}
  std::uint64_t range_end() const noexcept{std::lock_guard lock(mutex_);return limit_;}
  VirtualAddressSpace(const VirtualAddressSpace&)=delete;
  VirtualAddressSpace& operator=(const VirtualAddressSpace&)=delete;
  // Session identities must be unique for the lifetime of the proxy.
  std::optional<std::uint64_t> insert(std::uint64_t session,std::uint64_t handle,std::uint64_t size);
  std::optional<RemoteRange> resolve(std::uint64_t session,std::uint64_t address,std::uint64_t bytes) const;
  std::optional<RemoteRange> allocation(std::uint64_t session,std::uint64_t base) const;
  bool erase(std::uint64_t session,std::uint64_t base);
  void invalidate(std::uint64_t session) noexcept;
  AddressClass classify(std::uint64_t address) const noexcept;
  std::size_t live() const noexcept{std::lock_guard lock(mutex_);return ranges_.size();}
private:
  mutable std::mutex mutex_;
  std::uint64_t base_=begin,limit_=end,next_=begin;
  bool configured_=false,issued_=false;
  std::size_t max_live_;
  std::map<std::uint64_t,RemoteRange> ranges_;
};
}
