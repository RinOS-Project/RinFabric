// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <map>
#include <optional>
namespace rinfabric {
// One hidden blocking stream per client thread and context generation.
// Externally serialized; no handle reuse or thread-exit RPC.
class ThreadStreams {
 std::map<std::uint64_t,std::uint64_t> entries_;
public:
 static constexpr std::size_t limit=64;
 std::optional<std::uint64_t> find(std::uint64_t thread)const{
   auto i=entries_.find(thread);if(i==entries_.end()||!i->second)return {};return i->second;
 }
 bool reserve(std::uint64_t thread){
   return thread&&entries_.size()<limit&&entries_.emplace(thread,0).second;
 }
 bool publish(std::uint64_t thread,std::uint64_t handle)noexcept{
   auto i=entries_.find(thread);if(i==entries_.end()||i->second||!handle)return false;
   i->second=handle;return true;
 }
 void cancel(std::uint64_t thread)noexcept{
   auto i=entries_.find(thread);if(i!=entries_.end()&&!i->second)entries_.erase(i);
 }
 void clear()noexcept{entries_.clear();}
};
}
