// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/stream_tokens.hpp>
#include <array>
#include <optional>
#include <span>
#include <cstddef>
namespace rinfabric {
template<std::size_t Limit> struct GroupStreamPlan {
  struct Entry {std::uintptr_t token=0;std::uint64_t remote=0;};
  std::array<Entry,Limit> entries{};
  std::size_t count=0;
  bool full_context=false;
};
// Resolve every explicit token, even if a special stream forces the
// conservative full-context fence. Never accept an invalid handle
// because another stream already required the fallback.
template<std::size_t Limit,class Resolve,class Scoped>
std::optional<GroupStreamPlan<Limit>> plan_group_streams(
    std::span<const std::uintptr_t> tokens,Resolve&& resolve,Scoped&& scoped,
    bool explicit_only=false){
  if(tokens.size()>Limit)return {};
  GroupStreamPlan<Limit> result{};
  result.full_context=tokens.empty();
  for(auto token:tokens){
    if(stream_token_kind(token)!=StreamTokenKind::explicit_object){
      if(explicit_only)return {};
      result.full_context=true;continue;
    }
    bool duplicate=false;
    for(std::size_t i=0;i<result.count;++i)duplicate|=result.entries[i].token==token;
    if(duplicate)continue;
    auto handle=resolve(token);
    if(!handle||!*handle)return {};
    result.entries[result.count++]={token,*handle};
    if(!scoped(token))result.full_context=true;
  }
  return result;
}
}
