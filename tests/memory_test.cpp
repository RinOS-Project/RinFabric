// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory.hpp>
#include <array>
#include <algorithm>
using namespace rinfabric;
struct Fake final:MemoryBackend{
  std::array<std::uint8_t,128> data{};unsigned& frees;bool fail=false;DeviceAddress next=1;
  explicit Fake(unsigned& f):frees(f){}
  MemoryStatus allocate(std::size_t n,DeviceAddress& p)override{if(fail)return MemoryStatus::driver_error;p=next;next+=n;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{++frees;return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress p,std::span<const std::uint8_t> b)override{std::copy(b.begin(),b.end(),data.begin()+p);return MemoryStatus::ok;}
  MemoryStatus download(DeviceAddress p,std::span<std::uint8_t> b)override{std::copy_n(data.begin()+p,b.size(),b.begin());return MemoryStatus::ok;}
  MemoryStatus copy(DeviceAddress d,DeviceAddress s,std::size_t n)override{std::copy_n(data.begin()+s,n,data.begin()+d);return MemoryStatus::ok;}
};
int main(){
  unsigned frees=0;
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();MemorySession m(std::move(f),32,2);
    raw->fail=true;if(m.allocate(8).status!=MemoryStatus::driver_error||m.used_bytes())return 1;
    raw->fail=false;auto a=m.allocate(16),b=m.allocate(16);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok||m.allocate(1).status!=MemoryStatus::limit)return 2;
    std::array<std::uint8_t,4> in{1,2,3,4},out{};
    if(m.upload(a.handle,12,in)!=MemoryStatus::ok||m.copy(b.handle,0,a.handle,12,4)!=MemoryStatus::ok||m.download(b.handle,0,out)!=MemoryStatus::ok||in!=out)return 3;
    if(m.upload(a.handle,13,in)!=MemoryStatus::invalid||m.download(999,0,out)!=MemoryStatus::invalid||m.copy(a.handle,13,a.handle,12,3)!=MemoryStatus::invalid)return 4;
    if(m.free(a.handle)!=MemoryStatus::ok||m.free(a.handle)!=MemoryStatus::invalid||m.used_bytes()!=16)return 5;
  }
  return frees==2?0:6;
}
