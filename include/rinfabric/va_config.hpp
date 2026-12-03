// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/virtual_address.hpp>
#include <charconv>
#include <string_view>
namespace rinfabric {
// Explicit opt-in: absent/empty means remote-only logical tokens.
// A nonempty value must specify an aligned reservation in bytes.
inline std::optional<std::uint64_t> parse_va_bytes(std::string_view text){
 if(text.empty())return std::uint64_t{0};
 std::uint64_t n=0;
 auto [end,ec]=std::from_chars(text.data(),text.data()+text.size(),n);
 constexpr auto align=VirtualAddressSpace::alignment;
 if(ec!=std::errc{}||end!=text.data()+text.size()||n<2*align||n%align||n>VirtualAddressSpace::end-VirtualAddressSpace::begin)return {};
 return n;
}
}
