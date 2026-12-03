// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/protocol.hpp>
namespace rinfabric {
namespace {
void put(WireHeader& b, std::size_t p, std::uint32_t v) noexcept {
  for (unsigned i=0; i<4; ++i) b[p+i]=static_cast<std::uint8_t>(v >> (24-8*i));
}
std::uint32_t get(std::span<const std::uint8_t> b, std::size_t p) noexcept {
  std::uint32_t v=0; for (unsigned i=0; i<4; ++i) v=(v<<8)|b[p+i]; return v;
}
}
std::optional<WireHeader> encode(Header h) noexcept {
  if (!h.opcode || h.payload_size>max_payload) return std::nullopt;
  WireHeader b{}; put(b,0,magic); put(b,4,1); put(b,8,h.opcode); put(b,12,h.request_id); put(b,16,h.payload_size); return b;
}
std::optional<Header> decode(std::span<const std::uint8_t> b) noexcept {
  if (b.size()!=header_size || get(b,0)!=magic || get(b,4)!=1) return std::nullopt;
  Header h{get(b,8),get(b,12),get(b,16)};
  if (!h.opcode || h.payload_size>max_payload) return std::nullopt;
  return h;
}
}
