// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <cstddef>
#include <map>
#include <optional>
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
  VirtualAddressSpace(const VirtualAddressSpace&)=delete;
  VirtualAddressSpace& operator=(const VirtualAddressSpace&)=delete;
  // Session identities must be unique for the lifetime of the proxy.
  std::optional<std::uint64_t> insert(std::uint64_t session,std::uint64_t handle,std::uint64_t size);
  std::optional<RemoteRange> resolve(std::uint64_t session,std::uint64_t address,std::uint64_t bytes) const;
  std::optional<RemoteRange> allocation(std::uint64_t session,std::uint64_t base) const;
  bool erase(std::uint64_t session,std::uint64_t base);
  void invalidate(std::uint64_t session) noexcept;
  AddressClass classify(std::uint64_t address) const noexcept;
  std::size_t live() const noexcept{return ranges_.size();}
private:
  std::uint64_t next_=begin;
  std::size_t max_live_;
  std::map<std::uint64_t,RemoteRange> ranges_;
};
}
