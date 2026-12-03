// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/session.hpp>
namespace rinfabric {
ResourceLedger::ResourceLedger(std::uint64_t byte_limit,std::size_t object_limit):limit_(byte_limit),object_limit_(object_limit){}
std::optional<std::uint64_t> ResourceLedger::reserve(std::uint64_t bytes){
  if(!bytes)return {};
  return reserve_impl(bytes);
}
std::optional<std::uint64_t> ResourceLedger::reserve_object(){return reserve_impl(0);}
std::optional<std::uint64_t> ResourceLedger::reserve_impl(std::uint64_t bytes){
  if(!next_ || entries_.size()>=object_limit_ || bytes>limit_-used_) return {};
  auto handle=next_;
  if(!entries_.emplace(handle,bytes).second) return {};
  ++next_;used_+=bytes;return handle;
}
bool ResourceLedger::release(std::uint64_t handle){
  auto it=entries_.find(handle);if(it==entries_.end()) return false;
  used_-=it->second;entries_.erase(it);return true;
}
bool ResourceLedger::owns(std::uint64_t handle) const{return entries_.contains(handle);}
}
