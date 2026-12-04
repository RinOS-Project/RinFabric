// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
namespace rinfabric {
inline constexpr std::size_t gdr_scratch_bytes=2*1024*1024;
// Local only. The descriptor and device VA never go on the wire.
// Owner must outlive any RdmaRecord referring to this region.
struct GdrRegion {
  std::uint64_t address=0;
  std::size_t capacity=0;
  int fd=-1;
  bool uncertain=false;
  std::array<std::uint8_t,32> token{};
};
}
