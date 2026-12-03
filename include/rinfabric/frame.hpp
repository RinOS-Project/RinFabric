// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/protocol.hpp>
#include <vector>
namespace rinfabric {
struct Frame { Header header; std::vector<std::uint8_t> payload; };
enum class IoStatus { ok, closed, timeout, error, invalid_frame };
class ByteStream {
public:
  virtual ~ByteStream() = default;
  // Implementations must honor a single absolute deadline for the operation.
  virtual IoStatus read_exact(std::span<std::uint8_t>) = 0;
  virtual IoStatus write_exact(std::span<const std::uint8_t>) = 0;
};
// On any failure, the caller must close the stream; resynchronization is unsupported.
IoStatus read_frame(ByteStream&, Frame&, std::uint32_t limit = max_payload);
IoStatus write_frame(ByteStream&, const Frame&, std::uint32_t limit = max_payload);
}
