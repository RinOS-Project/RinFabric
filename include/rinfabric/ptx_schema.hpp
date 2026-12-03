// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
namespace rinfabric {
// Conservative declaration parser, not a PTX verifier or data-flow analyzer.
std::optional<std::vector<ArgKind>> ptx_entry_schema(std::string_view,std::string_view);
}
