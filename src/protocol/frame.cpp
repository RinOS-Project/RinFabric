// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/frame.hpp>
#include <utility>
namespace rinfabric {
IoStatus read_frame(ByteStream& s, Frame& out, std::uint32_t limit) {
  WireHeader bytes{};
  auto status = s.read_exact(bytes);
  if (status != IoStatus::ok) return status;
  auto h = decode(bytes);
  if (!h || h->payload_size > limit) return IoStatus::invalid_frame;
  Frame next{*h, {}};
  next.payload.resize(h->payload_size);
  if (!next.payload.empty()) {
    status = s.read_exact(next.payload);
    if (status != IoStatus::ok) return status;
  }
  out = std::move(next);
  return IoStatus::ok;
}
IoStatus write_frame(ByteStream& s, const Frame& f, std::uint32_t limit) {
  if (f.payload.size() != f.header.payload_size || f.payload.size() > limit)
    return IoStatus::invalid_frame;
  auto bytes = encode(f.header);
  if (!bytes) return IoStatus::invalid_frame;
  auto status = s.write_exact(*bytes);
  if (status != IoStatus::ok || f.payload.empty()) return status;
  return s.write_exact(f.payload);
}
}
