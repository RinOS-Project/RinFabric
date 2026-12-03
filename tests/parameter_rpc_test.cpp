// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../src/protocol/memory_wire.hpp"
using namespace rinfabric;
using namespace rinfabric::memory_wire;
struct Fake:MemoryBackend{
 MemoryStatus allocate(std::size_t,DeviceAddress&)override{return MemoryStatus::unavailable;}
 MemoryStatus free(DeviceAddress)override{return MemoryStatus::unavailable;}
 MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::unavailable;}
 MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::unavailable;}
 MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::unavailable;}
 MemoryStatus load_ptx(std::string_view,NativeObject& o)override{o=1;return MemoryStatus::ok;}
 MemoryStatus get_function(NativeObject,std::string_view,NativeObject& o)override{o=2;return MemoryStatus::ok;}
 MemoryStatus parameter_info(NativeObject,std::size_t i,ParameterInfo& o)override{o=i==0?ParameterInfo{0,8}:i==1?ParameterInfo{8,4}:ParameterInfo{};return MemoryStatus::ok;}
};
int main(){
 MemoryDispatcher d({1,feature_memory|feature_sync|feature_kernel|feature_param_info,1024},[](std::uint32_t,MemoryStatus& s){s=MemoryStatus::ok;return std::make_unique<Fake>();},1024,8);
 std::uint32_t id=2;
 auto send=[&](MemoryOp op,std::vector<std::uint8_t> b){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
 auto ok=[](const std::optional<Frame>& f,std::size_t n){return f&&f->payload.size()==n&&get(f->payload,0,4)==0;};
 if(!ok(send(MemoryOp::open,{0,0,0,0}),4))return 1;
 auto m=send(MemoryOp::module_load,{'x'});if(!ok(m,12))return 2;
 auto b=words({get(m->payload,4)});b.push_back('f');
 auto fn=send(MemoryOp::function_get,b);if(!ok(fn,12))return 3;
 auto h=get(fn->payload,4);auto a=send(MemoryOp::function_param_info,words({h,1}));
 if(!ok(a,20)||get(a->payload,4)!=8||get(a->payload,12)!=4)return 4;
 auto end=send(MemoryOp::function_param_info,words({h,2}));
 if(!ok(end,20)||get(end->payload,4)||get(end->payload,12))return 5;
 if(send(MemoryOp::function_param_info,words({h,65})))return 6;
 return 0;
}
