// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>
namespace rinfabric {
// Externally serialized. Reserve accounting before calling a backend.
// Fixed slots avoid allocation failure after a successful driver allocation.
class HostAllocations {
public:
 static constexpr std::size_t max_bytes=256ull*1024*1024,max_slots=256;
 enum class Kind {cuda_native,os_locked};
 struct Entry {std::uintptr_t owner=0;void* pointer=nullptr;std::size_t bytes=0;std::size_t leases=0;std::size_t charged=0;Kind kind=Kind::cuda_native;};
 // Move-only lease pins the accounting entry until confirmed completion.
 // The ledger must outlive leases. All methods (including destruction)
 // require the caller's ledger lock or exclusive process gate.
 class Lease {
   Entry* entry_=nullptr;
   explicit Lease(Entry* e) noexcept:entry_(e){}
   friend class HostAllocations;
 public:
   Lease()=default;
   ~Lease(){reset();}
   Lease(const Lease&)=delete;
   Lease& operator=(const Lease&)=delete;
   Lease(Lease&& other)noexcept:entry_(std::exchange(other.entry_,nullptr)){}
   Lease& operator=(Lease&& other)noexcept{
     if(this!=&other){reset();entry_=std::exchange(other.entry_,nullptr);}return *this;
   }
   explicit operator bool()const noexcept{return entry_!=nullptr;}
   void reset()noexcept{if(entry_){--entry_->leases;entry_=nullptr;}}
 };
 HostAllocations()=default;
 HostAllocations(const HostAllocations&)=delete;
 HostAllocations& operator=(const HostAllocations&)=delete;
 HostAllocations(HostAllocations&&)=delete;
 HostAllocations& operator=(HostAllocations&&)=delete;
 Entry* reserve(std::uintptr_t owner,std::size_t bytes,Kind kind=Kind::cuda_native,std::size_t charged=0) noexcept{
   if(!charged)charged=bytes;
   if(!owner||!bytes||charged<bytes||charged>max_bytes-used_)return nullptr;
   for(auto& e:entries_)if(!e.owner){e={owner,nullptr,bytes,0,charged,kind};used_+=charged;return &e;}
   return nullptr;
 }
 Entry* find(void* p) noexcept{
   if(!p)return nullptr;
   for(auto& e:entries_)if(e.owner&&e.pointer==p)return &e;
   return nullptr;
 }
 Lease acquire(std::uintptr_t owner,const void* p,std::size_t bytes) noexcept{
   if(!owner||!p||!bytes)return {};
   auto address=reinterpret_cast<std::uintptr_t>(p);
   for(auto& e:entries_)if(e.owner==owner&&e.pointer){
     auto base=reinterpret_cast<std::uintptr_t>(e.pointer);
     if(address>=base&&address-base<e.bytes&&bytes<=e.bytes-(address-base)){
       if(e.leases==std::numeric_limits<std::size_t>::max())return {};
       ++e.leases;return Lease(&e);
     }
   }
   return {};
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
 bool release(Entry& e) noexcept{if(!e.owner||e.leases)return false;used_-=e.charged;e={};return true;}
 std::size_t used()const noexcept{return used_;}
private:
 std::array<Entry,max_slots> entries_{};
 std::size_t used_=0;
};
}
