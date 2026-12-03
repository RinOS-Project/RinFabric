// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/virtual_address.hpp>
#include <limits>
#include <iterator>
namespace rinfabric {
// Tracks only allocations issued through the native proxy. Individual registry operations are internally serialized.
// Native addresses may be reused by the driver; no stale-pointer guarantee after reuse.
class NativeRanges {
 struct Range {std::uint64_t owner,bytes;};
 mutable std::mutex mutex_;
 std::map<std::uint64_t,Range> ranges_;
public:
 bool insert(std::uint64_t owner,std::uint64_t base,std::uint64_t bytes,const VirtualAddressSpace& remote){
   std::lock_guard lock(mutex_);
   if(!owner||!base||!bytes||bytes>std::numeric_limits<std::uint64_t>::max()-base)return false;
   const auto end=base+bytes;
   if(base<remote.range_end()&&end>remote.range_begin())return false;
   auto i=ranges_.lower_bound(base);
   if(i!=ranges_.end()&&i->first<end)return false;
   if(i!=ranges_.begin()){auto prev=std::prev(i);if(base-prev->first<prev->second.bytes)return false;}
   return ranges_.emplace(base,Range{owner,bytes}).second;
 }
 std::optional<std::uint64_t> resolve_base(std::uint64_t owner,std::uint64_t address,std::uint64_t bytes)const noexcept{
   std::lock_guard lock(mutex_);
   auto i=ranges_.upper_bound(address);if(i==ranges_.begin())return {};
   --i;auto offset=address-i->first;
   if(owner!=i->second.owner||offset>=i->second.bytes||bytes>i->second.bytes-offset)return {};
   return i->first;
 }
 bool has_owner(std::uint64_t owner)const noexcept{
   std::lock_guard lock(mutex_);
   for(const auto& [base,range]:ranges_)if(range.owner==owner)return true;
   return false;
 }
 bool contains(std::uint64_t owner,std::uint64_t address,std::uint64_t bytes)const noexcept{
   std::lock_guard lock(mutex_);
   auto i=ranges_.upper_bound(address);if(i==ranges_.begin())return false;
   --i;auto offset=address-i->first;
   return owner==i->second.owner&&offset<i->second.bytes&&bytes<=i->second.bytes-offset;
 }
 bool owns_base(std::uint64_t owner,std::uint64_t base)const noexcept{
   std::lock_guard lock(mutex_);
   auto i=ranges_.find(base);return i!=ranges_.end()&&i->second.owner==owner;
 }
 bool erase(std::uint64_t owner,std::uint64_t base){
   std::lock_guard lock(mutex_);
   auto i=ranges_.find(base);if(i==ranges_.end()||i->second.owner!=owner)return false;
   ranges_.erase(i);return true;
 }
 void invalidate(std::uint64_t owner)noexcept{
   std::lock_guard lock(mutex_);
   for(auto i=ranges_.begin();i!=ranges_.end();)if(i->second.owner==owner)i=ranges_.erase(i);else ++i;
 }
};
}
