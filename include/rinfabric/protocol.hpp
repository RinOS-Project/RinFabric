// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstdint>
#include <optional>
#include <span>
namespace rinfabric {
inline constexpr std::uint32_t magic = 0x52464142u;
inline constexpr std::uint32_t max_payload = 16u * 1024u * 1024u;
inline constexpr std::size_t header_size = 20;
struct Header { std::uint32_t opcode; std::uint32_t request_id; std::uint32_t payload_size; };
using WireHeader = std::array<std::uint8_t, header_size>;
std::optional<WireHeader> encode(Header h) noexcept;
std::optional<Header> decode(std::span<const std::uint8_t> bytes) noexcept;
}
