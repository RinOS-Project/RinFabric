// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>
#include <limits>
namespace rinfabric {
// One ledger per logical context; all calls and lease destruction must be
// serialized by that context's operation lock or the exclusive process gate.
// The resolver must validate the full range and return its allocation base.
// This ledger deliberately survives VA invalidation and uncertain completion.
class DeviceLeases {
 struct Slot {std::uint64_t base=0;std::size_t references=0;};
 std::array<Slot,256> slots_{};
public:
 class Lease {
   Slot* slot_=nullptr;
   explicit Lease(Slot* slot)noexcept:slot_(slot){}
   friend class DeviceLeases;
 public:
   Lease()=default;
   ~Lease(){reset();}
   Lease(const Lease&)=delete;
   Lease& operator=(const Lease&)=delete;
   Lease(Lease&& other)noexcept:slot_(std::exchange(other.slot_,nullptr)){}
   Lease& operator=(Lease&& other)noexcept{
     if(this!=&other){reset();slot_=std::exchange(other.slot_,nullptr);}return *this;
   }
   explicit operator bool()const noexcept{return slot_!=nullptr;}
   void reset()noexcept{
     if(slot_){if(!--slot_->references)slot_->base=0;slot_=nullptr;}
   }
 };
 DeviceLeases()=default;
 DeviceLeases(const DeviceLeases&)=delete;
 DeviceLeases& operator=(const DeviceLeases&)=delete;
 DeviceLeases(DeviceLeases&&)=delete;
 DeviceLeases& operator=(DeviceLeases&&)=delete;
 template<class Resolve> Lease acquire(std::uint64_t address,std::uint64_t bytes,Resolve&& resolve){
   if(!address||!bytes||bytes>std::numeric_limits<std::uint64_t>::max()-address)return {};
   const auto base=resolve(address,bytes);
   if(!base||!*base||*base>address)return {};
   Slot* empty=nullptr;
   for(auto& slot:slots_){
     if(slot.references&&slot.base==*base){
       if(slot.references==std::numeric_limits<std::size_t>::max())return {};
       ++slot.references;return Lease(&slot);
     }
     if(!slot.references&&!empty)empty=&slot;
   }
   if(!empty)return {};
   *empty={*base,1};return Lease(empty);
 }
 bool busy(std::uint64_t base)const noexcept{
   for(const auto& slot:slots_)if(slot.references&&slot.base==base)return true;
   return false;
 }
 bool empty()const noexcept{
   for(const auto& slot:slots_)if(slot.references)return false;
   return true;
 }
};
}
