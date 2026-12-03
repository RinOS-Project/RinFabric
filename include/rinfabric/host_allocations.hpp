// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
namespace rinfabric {
// Externally serialized. Reserve accounting before calling a backend.
// Fixed slots avoid allocation failure after a successful driver allocation.
class HostAllocations {
public:
 static constexpr std::size_t max_bytes=256ull*1024*1024,max_slots=256;
 struct Entry {std::uintptr_t owner=0;void* pointer=nullptr;std::size_t bytes=0;};
 Entry* reserve(std::uintptr_t owner,std::size_t bytes) noexcept{
   if(!owner||!bytes||bytes>max_bytes-used_)return nullptr;
   for(auto& e:entries_)if(!e.owner){e={owner,nullptr,bytes};used_+=bytes;return &e;}
   return nullptr;
 }
 Entry* find(void* p) noexcept{
   if(!p)return nullptr;
   for(auto& e:entries_)if(e.owner&&e.pointer==p)return &e;
   return nullptr;
 }
 bool contains(std::uintptr_t owner,const void* p,std::size_t bytes) const noexcept{
   auto address=reinterpret_cast<std::uintptr_t>(p);
   for(const auto& e:entries_)if(e.owner==owner&&owner&&e.pointer){
     auto base=reinterpret_cast<std::uintptr_t>(e.pointer);
     if(address>=base&&address-base<e.bytes&&bytes<=e.bytes-(address-base))return true;
   }
   return false;
 }
 bool has_owner(std::uintptr_t owner)const noexcept{
   if(!owner)return false;
   for(const auto& e:entries_)if(e.owner==owner)return true;
   return false;
 }
 void release(Entry& e) noexcept{if(e.owner){used_-=e.bytes;e={};}}
 std::size_t used()const noexcept{return used_;}
private:
 std::array<Entry,max_slots> entries_{};
 std::size_t used_=0;
};
}
