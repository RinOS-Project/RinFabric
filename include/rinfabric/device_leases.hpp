// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>
#include <limits>
#include <exception>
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
// A bounded phase-local lease set. Move uncertain leases to the
// context's quarantine on scope exit without allocating or throwing.
// Only a positive context fence may clear the quarantine. Callers
// must not start another phase while the quarantine is occupied.
template<std::size_t Limit> class DeviceLeaseBatch {
  std::array<DeviceLeases::Lease,Limit> leases_{};
  std::size_t count_=0;
public:
  bool empty()const noexcept{return count_==0;}
  bool add(DeviceLeases::Lease lease)noexcept{
    if(!lease||count_==Limit)return false;
    leases_[count_++]=std::move(lease);return true;
  }
  void clear()noexcept{
    while(count_)leases_[--count_].reset();
  }
  DeviceLeaseBatch()=default;
  DeviceLeaseBatch(const DeviceLeaseBatch&)=delete;
  DeviceLeaseBatch& operator=(const DeviceLeaseBatch&)=delete;
  // Transfer only to an empty destination; no dropping prior leases.
  bool transfer_to(DeviceLeaseBatch& dst)noexcept{
    if(!dst.empty())return false;
    for(std::size_t i=0;i<count_;++i)dst.leases_[i]=std::move(leases_[i]);
    dst.count_=count_;count_=0;return true;
  }
};
template<std::size_t Limit> class DevicePhaseLeases {
  DeviceLeaseBatch<Limit>& quarantine_;
  DeviceLeaseBatch<Limit> owned_;
  bool uncertain_=false;
public:
  explicit DevicePhaseLeases(DeviceLeaseBatch<Limit>& quarantine)noexcept:quarantine_(quarantine){}
  bool add(DeviceLeases::Lease lease)noexcept{return quarantine_.empty()&&owned_.add(std::move(lease));}
  // Mark before a potentially submitting RPC, including exceptional exit.
  bool begin_io()noexcept{bool prior=uncertain_;uncertain_=true;return prior;}
  void restore_prior(bool prior)noexcept{uncertain_=prior;}
  void confirm_context()noexcept{uncertain_=false;}
  ~DevicePhaseLeases(){
    if(uncertain_){
      // Exclusive context ownership and empty-quarantine admission
      // guarantee this transfer; never overwrite an earlier quarantine.
      if(!owned_.transfer_to(quarantine_))std::terminate();
    }
  }
  DevicePhaseLeases(const DevicePhaseLeases&)=delete;
  DevicePhaseLeases& operator=(const DevicePhaseLeases&)=delete;
};
}
