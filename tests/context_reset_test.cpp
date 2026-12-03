// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../src/protocol/memory_wire.hpp"
using namespace rinfabric;
using namespace rinfabric::memory_wire;
struct Fake:MemoryBackend{
 bool fail=false;int resets=0;
 MemoryStatus reset_context()override{++resets;return fail?MemoryStatus::driver_error:MemoryStatus::ok;}
 MemoryStatus allocate(std::size_t,DeviceAddress& p)override{p=100;return MemoryStatus::ok;}
 MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
 MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::ok;}
 MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::ok;}
 MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::ok;}
};
int main(){
 Fake* backend=nullptr;
 auto factory=[&](std::uint32_t,MemoryStatus& s){auto p=std::make_unique<Fake>();backend=p.get();s=MemoryStatus::ok;return p;};
 MemoryDispatcher d({1,feature_memory|feature_context_reset,1024},factory,64,4);
 std::uint32_t id=2;
 auto send=[&](MemoryOp op,std::vector<std::uint8_t> b={}){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
 auto ok=[](const std::optional<Frame>& f){return f&&get(f->payload,0,4)==0;};
 if(ok(send(MemoryOp::context_reset)))return 1;
 if(!ok(send(MemoryOp::open,{0,0,0,0})))return 2;
 auto first=send(MemoryOp::allocate,words({64}));if(!ok(first))return 3;
 auto old=get(first->payload,4);
 if(!ok(send(MemoryOp::context_reset))||backend->resets!=1)return 4;
 auto second=send(MemoryOp::allocate,words({64}));if(!ok(second)||get(second->payload,4)==old)return 5;
 if(ok(send(MemoryOp::free,words({old}))))return 6;
 backend->fail=true;if(send(MemoryOp::context_reset)||send(MemoryOp::allocate,words({1})))return 7;
 MemoryDispatcher denied({1,feature_memory,1024},factory,64,4);
 if(denied.dispatch({{30,2,0},{}}))return 8;
 return 0;
}
