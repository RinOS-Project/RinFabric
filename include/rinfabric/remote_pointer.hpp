// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/virtual_address.hpp>
#include <rinfabric/memory_rpc.hpp>
namespace rinfabric {
struct PointerReply {IoStatus io;MemoryStatus status;std::uint64_t pointer=0;};
// Single-owner adapter. Owns one connection and invalidates its tokens at destruction.
class RemotePointers {
public:
  RemotePointers(std::unique_ptr<RemoteMemory>,VirtualAddressSpace&,std::uint64_t session);
  ~RemotePointers();
  RemotePointers(const RemotePointers&)=delete;
  RemotePointers& operator=(const RemotePointers&)=delete;
  PointerReply allocate(std::uint64_t,TcpDeadline);
  MemoryReply free(std::uint64_t,TcpDeadline);
  TransferResult upload(std::uint64_t,std::span<const std::uint8_t>,TcpDeadline);
  TransferResult download(std::uint64_t,std::span<std::uint8_t>,TcpDeadline);
  MemoryReply copy(std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,TcpDeadline);
  std::optional<KernelArg> buffer_arg(std::uint64_t) const;
  MemoryReply close(TcpDeadline);
private:
  void invalidate() noexcept;
  std::unique_ptr<RemoteMemory> remote_;
  VirtualAddressSpace& space_;
  std::uint64_t session_;
};
}
