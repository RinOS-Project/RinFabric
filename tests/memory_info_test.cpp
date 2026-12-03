// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../src/protocol/memory_wire.hpp"
using namespace rinfabric;
using namespace rinfabric::memory_wire;
struct Fake:MemoryBackend{
 MemoryStatus memory_info(MemoryInfo& i)override{i={80,100};return MemoryStatus::ok;}
 MemoryStatus allocate(std::size_t,DeviceAddress& p)override{p=1;return MemoryStatus::ok;}
 MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
 MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::ok;}
 MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::ok;}
 MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::ok;}
};
int main(){
 auto factory=[](std::uint32_t,MemoryStatus& s){s=MemoryStatus::ok;return std::make_unique<Fake>();};
 MemoryDispatcher d({1,feature_memory|feature_memory_info,1024},factory,60,1);
 std::uint32_t id=2;
 auto send=[&](MemoryOp op,std::vector<std::uint8_t> b={}){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
 auto check=[&](std::uint64_t free){auto r=send(MemoryOp::memory_info);return r&&r->payload.size()==20&&get(r->payload,0,4)==0&&get(r->payload,4)==free&&get(r->payload,12)==60;};
 auto pre=send(MemoryOp::memory_info);if(!pre||get(pre->payload,0,4)!=static_cast<unsigned>(MemoryStatus::invalid))return 1;
 if(!send(MemoryOp::open,{0,0,0,0})||!check(60))return 2;
 auto a=send(MemoryOp::allocate,words({10}));if(!a||a->payload.size()!=12||!check(0))return 3;
 if(!send(MemoryOp::free,words({get(a->payload,4)}))||!check(60))return 4;
 MemoryDispatcher denied({1,feature_memory,1024},factory,60,1);
 if(denied.dispatch({{31,2,0},{}}))return 5;
 MemorySession direct(std::make_unique<Fake>(),90,2);MemoryInfo info{};
 if(direct.allocate(20).status!=MemoryStatus::ok||direct.memory_info(info)!=MemoryStatus::ok||info.free_bytes!=70||info.total_bytes!=90)return 6;
 return 0;
}
