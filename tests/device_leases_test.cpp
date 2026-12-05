// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device_leases.hpp>
#include <rinfabric/native_ranges.hpp>
#include <rinfabric/virtual_address.hpp>
using namespace rinfabric;
int main(){
 VirtualAddressSpace va;
 NativeRanges native;
 if(!native.insert(1,0x10000,4096,va))return 1;
 DeviceLeases ledger;
 auto resolve=[&](std::uint64_t p,std::uint64_t n){return native.resolve_base(1,p,n);};
 if(ledger.acquire(0x10000,0,resolve)||ledger.acquire(0x10fff,2,resolve)||ledger.acquire(0x20000,1,resolve))return 2;
 auto a=ledger.acquire(0x10010,16,resolve),b=ledger.acquire(0x10000,4096,resolve);
 if(!a||!b||!ledger.busy(0x10000)||ledger.busy(0x10010)||ledger.empty())return 3;
 auto moved=std::move(a);if(a||!moved)return 4;
 b=std::move(moved);if(moved||!b||!ledger.busy(0x10000))return 5;
 b.reset();if(!ledger.empty())return 6;
 auto remote=va.insert(2,1,1024);if(!remote)return 7;
 auto rr=[&](std::uint64_t p,std::uint64_t n)->std::optional<std::uint64_t>{
   auto x=va.resolve(2,p,n);return x?std::optional<std::uint64_t>(x->base):std::nullopt;
 };
 auto lease=ledger.acquire(*remote+10,10,rr);if(!lease)return 8;
 va.invalidate(2);
 if(ledger.acquire(*remote,1,rr)||!ledger.busy(*remote))return 9;
 lease.reset();if(!ledger.empty())return 10;
 auto identity=[](std::uint64_t p,std::uint64_t)->std::optional<std::uint64_t>{return p;};
 std::array<DeviceLeases::Lease,256> all;
 for(std::size_t i=0;i<all.size();++i){all[i]=ledger.acquire(i+1,1,identity);if(!all[i])return 11;}
 if(ledger.acquire(999,1,identity))return 12;
 all[0].reset();if(!ledger.acquire(999,1,identity))return 13;
 // Free existing capacity-test leases before testing phase quarantine.
 for(auto& item:all)item.reset();
 DeviceLeaseBatch<2> quarantine;
 {
   DevicePhaseLeases<2> phase(quarantine);
   if(!phase.add(ledger.acquire(1,1,identity))||!phase.add(ledger.acquire(2,1,identity))||
      phase.add(ledger.acquire(3,1,identity)))return 14;
   phase.begin_io(); // failed/uncertain device RPC
 }
 if(quarantine.empty()||!ledger.busy(1)||!ledger.busy(2)||ledger.busy(3))return 15;
 {
   DevicePhaseLeases<2> blocked(quarantine);
   if(blocked.add(ledger.acquire(3,1,identity)))return 16;
 }
 quarantine.clear();if(!ledger.empty())return 17;
 {
   DevicePhaseLeases<2> phase(quarantine);
   if(!phase.add(ledger.acquire(4,1,identity)))return 18;
   auto prior=phase.begin_io();phase.restore_prior(prior); // confirmed download
 }
 if(!quarantine.empty()||!ledger.empty())return 19;
 {
   DevicePhaseLeases<2> phase(quarantine);
   if(!phase.add(ledger.acquire(5,1,identity)))return 20;
   phase.begin_io();phase.confirm_context(); // positive full fence
 }
 if(!quarantine.empty()||!ledger.empty())return 21;
 {
   DevicePhaseLeases<2> phase(quarantine);
   if(!phase.add(ledger.acquire(6,1,identity)))return 22;
   phase.begin_io();auto prior=phase.begin_io();phase.restore_prior(prior);
 }
 if(!ledger.busy(6)||quarantine.empty())return 23;
 quarantine.clear();if(!ledger.empty())return 24;
 {
   DeviceRegistrations registrations;
   if(!registrations.insert(1,1,ledger.acquire(20,1,identity))||
      !registrations.insert(2,2,ledger.acquire(20,1,identity))||
      registrations.insert(2,1,ledger.acquire(21,1,identity)))return 25;
   if(registrations.erase(2,1)||registrations.erase(1,0)||!ledger.busy(20)||ledger.busy(21))return 26;
   registrations.retire(1);
   if(!ledger.busy(20)||registrations.erase(1,1)||!registrations.erase(2,2)||!ledger.empty())return 27;
   if(!registrations.insert(3,3,ledger.acquire(22,1,identity)))return 28;
   registrations.clear();if(!ledger.empty()||registrations.erase(3,3))return 29;
 }
 {
   DeviceRegistrations registrations;
   RemoteRange range{7,11,0x10000,4096,32};
   if(!registrations.insert(1,100,ledger.acquire(0x10020,128,resolve),range,128))return 30;
   auto view=registrations.resolve(1,7,0x10030,112);
   if(!view||view->offset!=48||view->handle!=11)return 31;
   if(registrations.resolve(2,7,0x10030,1)||registrations.resolve(1,8,0x10030,1)||
      registrations.resolve(1,7,0x1001f,1)||registrations.resolve(1,7,0x10030,113)||
      registrations.resolve(1,7,0x100a0,1)||registrations.resolve(1,7,0x10020,0))return 32;
   registrations.retire(1);if(registrations.resolve(1,7,0x10030,1)||!ledger.empty())return 33;
 }
 return 0;
}
