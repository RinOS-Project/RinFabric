// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <span>
#include <cstdint>
#include <cstddef>
namespace rinfabric {
enum class ImageKind:std::uint32_t { cubin=1, fatbin=2 };
inline constexpr std::size_t max_module_bytes=16u*1024u*1024u;
// Structural extent validation only, not a CUDA executable verifier.
bool valid_module_image(ImageKind,std::span<const std::uint8_t>) noexcept;
}
