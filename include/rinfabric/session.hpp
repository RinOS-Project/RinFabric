// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/frame.hpp>
#include <rinfabric/tls.hpp>
#include <unordered_map>
#include <array>
#include <utility>
namespace rinfabric {
inline constexpr std::uint32_t hello_opcode=1, welcome_opcode=2;
inline constexpr std::uint32_t protocol_version=1;
// The last legacy bit is an extension-handshake marker, not an operation.
inline constexpr std::uint32_t feature_capability_extensions=0x80000000u;
inline constexpr std::uint32_t extension_hello_opcode=3,extension_welcome_opcode=4,extension_version=1;
inline constexpr std::size_t extension_word_limit=8,extension_payload_limit=8+4*extension_word_limit;
struct CapabilityExtensions {
  std::array<std::uint32_t,extension_word_limit> words{};
  constexpr bool has(std::size_t bit)const noexcept{
    return bit<words.size()*32&&(words[bit/32]&(std::uint32_t{1}<<(bit%32)));
  }
  constexpr bool set(std::size_t bit)noexcept{
    if(bit>=words.size()*32)return false;
    words[bit/32]|=std::uint32_t{1}<<(bit%32);return true;
  }
  constexpr bool contains(const CapabilityExtensions& required)const noexcept{
    for(std::size_t i=0;i<words.size();++i)if((words[i]&required.words[i])!=required.words[i])return false;
    return true;
  }
  constexpr bool operator==(const CapabilityExtensions&)const noexcept=default;
};
constexpr CapabilityExtensions intersect_extensions(CapabilityExtensions a,const CapabilityExtensions& b)noexcept{
  for(std::size_t i=0;i<a.words.size();++i)a.words[i]&=b.words[i];
  return a;
}
struct Capabilities {
  std::uint32_t version=protocol_version;
  std::uint32_t features=0;
  std::uint32_t frame_limit=max_payload;
  CapabilityExtensions extensions{};
};
struct Negotiation {
  IoStatus status=IoStatus::error;
  Capabilities agreed{};
};
Frame encode_capabilities(std::uint32_t opcode,Capabilities caps);
std::optional<Capabilities> decode_capabilities(const Frame&,std::uint32_t opcode);
std::optional<Capabilities> intersect_capabilities(Capabilities local,Capabilities peer,std::uint32_t required=0);
Frame encode_extensions(std::uint32_t opcode,const CapabilityExtensions&);
std::optional<CapabilityExtensions> decode_extensions(const Frame&,std::uint32_t opcode);
// Only authenticated TLS streams are accepted by the public negotiation API.
// On failure the caller must discard the connection.
Negotiation negotiate_client(TlsStream&,Capabilities local,std::uint32_t required,TcpDeadline,CapabilityExtensions required_extensions={});
Negotiation negotiate_server(TlsStream&,Capabilities local,std::uint32_t required,TcpDeadline,CapabilityExtensions required_extensions={});
// Connection-local bookkeeping, not a global GPU allocator. Single owner only.
class ResourceLedger {
public:
  ResourceLedger(std::uint64_t byte_limit,std::size_t object_limit);
  ResourceLedger(const ResourceLedger&)=delete;
  ResourceLedger& operator=(const ResourceLedger&)=delete;
  std::optional<std::uint64_t> reserve(std::uint64_t bytes);
  std::optional<std::uint64_t> reserve_object();
  bool release(std::uint64_t handle);
  // Rotate a private cached allocation's identity without changing its
  // byte or object charge. The extracted node retains its allocation.
  std::optional<std::uint64_t> reissue(std::uint64_t handle){
    if(!next_)return {};
    auto node=entries_.extract(handle);if(node.empty())return {};
    const auto id=next_++;node.key()=id;
    entries_.insert(std::move(node));return id;
  }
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
