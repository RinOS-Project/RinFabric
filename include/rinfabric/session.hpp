// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/frame.hpp>
#include <rinfabric/tls.hpp>
#include <unordered_map>
namespace rinfabric {
inline constexpr std::uint32_t hello_opcode=1, welcome_opcode=2;
inline constexpr std::uint32_t protocol_version=1;
struct Capabilities {
  std::uint32_t version=protocol_version;
  std::uint32_t features=0;
  std::uint32_t frame_limit=max_payload;
};
struct Negotiation {
  IoStatus status=IoStatus::error;
  Capabilities agreed{};
};
Frame encode_capabilities(std::uint32_t opcode,Capabilities caps);
std::optional<Capabilities> decode_capabilities(const Frame&,std::uint32_t opcode);
std::optional<Capabilities> intersect_capabilities(Capabilities local,Capabilities peer,std::uint32_t required=0);
// Only authenticated TLS streams are accepted by the public negotiation API.
// On failure the caller must discard the connection.
Negotiation negotiate_client(TlsStream&,Capabilities local,std::uint32_t required,TcpDeadline);
Negotiation negotiate_server(TlsStream&,Capabilities local,std::uint32_t required,TcpDeadline);
// Connection-local bookkeeping, not a global GPU allocator. Single owner only.
class ResourceLedger {
public:
  ResourceLedger(std::uint64_t byte_limit,std::size_t object_limit);
  ResourceLedger(const ResourceLedger&)=delete;
  ResourceLedger& operator=(const ResourceLedger&)=delete;
  std::optional<std::uint64_t> reserve(std::uint64_t bytes);
  std::optional<std::uint64_t> reserve_object();
  bool release(std::uint64_t handle);
  void clear() noexcept{entries_.clear();used_=0;} // preserve monotonic handle sequence
  bool owns(std::uint64_t handle) const;
  std::uint64_t used_bytes() const noexcept {return used_;}
  std::uint64_t byte_limit() const noexcept{return limit_;}
  bool object_available() const noexcept{return next_!=0&&entries_.size()<object_limit_;}
  std::size_t objects() const noexcept {return entries_.size();}
private:
  std::optional<std::uint64_t> reserve_impl(std::uint64_t);
  std::uint64_t limit_,used_=0,next_=1;
  std::size_t object_limit_;
  std::unordered_map<std::uint64_t,std::uint64_t> entries_;
};
}
