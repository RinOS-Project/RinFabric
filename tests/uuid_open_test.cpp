// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../src/protocol/memory_wire.hpp"
using namespace rinfabric;
using namespace rinfabric::memory_wire;
struct Fake:MemoryBackend{
 DeviceUuid uuid{1};bool change=false;
 MemoryStatus context_uuid(DeviceUuid& out)override{out=uuid;return MemoryStatus::ok;}
 MemoryStatus reset_context()override{if(change)uuid[0]=2;return MemoryStatus::ok;}
 MemoryStatus allocate(std::size_t,DeviceAddress& p)override{p=1;return MemoryStatus::ok;}
 MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
 MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::ok;}
 MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::ok;}
 MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::ok;}
};
int main(){
 Fake* backend=nullptr;int calls=0;
 auto factory=[&](std::uint32_t,MemoryStatus& s){++calls;auto p=std::make_unique<Fake>();backend=p.get();s=MemoryStatus::ok;return p;};
 MemoryDispatcher d({1,feature_memory|feature_uuid_open|feature_context_reset,1024},factory,64,4);
 std::uint32_t id=2;
 auto send=[&](MemoryOp op,std::vector<std::uint8_t> b={}){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
 auto ok=[](const std::optional<Frame>& f){return f&&f->payload.size()>=4&&get(f->payload,0,4)==0;};
 if(send(MemoryOp::open,{0,0,0,0})||calls)return 1;
 std::vector<std::uint8_t> b(20);if(ok(send(MemoryOp::open,b))||calls)return 2;
 b[4]=2;if(ok(send(MemoryOp::open,b))||calls!=1)return 3;
 if(ok(send(MemoryOp::allocate,words({1}))))return 4;
 b[4]=1;if(!ok(send(MemoryOp::open,b))||calls!=2)return 5;
 if(!ok(send(MemoryOp::context_reset)))return 6;
 backend->change=true;if(send(MemoryOp::context_reset)||send(MemoryOp::allocate,words({1})))return 7;
 MemoryDispatcher legacy({1,feature_memory,1024},factory,64,4);
 if(!ok(legacy.dispatch({{32,2,4},{0,0,0,0}})))return 8;
 return 0;
}
