// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../src/protocol/memory_wire.hpp"
using namespace rinfabric::memory_wire;
using namespace rinfabric;
struct Fake final:MemoryBackend{
  bool launched=false;
  MemoryStatus allocate(std::size_t,DeviceAddress& p)override{p=4096;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::ok;}
  MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::ok;}
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::ok;}
  MemoryStatus create_sync(SyncKind,NativeObject& n)override{n=1;return MemoryStatus::ok;}
  MemoryStatus destroy_sync(SyncKind,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus synchronize_context()override{return MemoryStatus::ok;}
  MemoryStatus load_ptx(std::string_view,NativeObject& n)override{n=2;return MemoryStatus::ok;}
  MemoryStatus unload_module(NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus get_function(NativeObject,std::string_view,NativeObject& n)override{n=3;return MemoryStatus::ok;}
  MemoryStatus launch(NativeObject f,NativeObject s,LaunchShape,std::span<const KernelArg>a)override{
    launched=f==3&&s==1&&a.size()==2&&a[0].value==4100&&a[1].value==7;
    return launched?MemoryStatus::ok:MemoryStatus::driver_error;
  }
};
int main(){
  auto b=std::make_unique<Fake>();auto* raw=b.get();MemorySession m(std::move(b),1024,8);
  auto a=m.allocate(16),s=m.create_sync(SyncKind::stream),mod=m.load_ptx("test");
  auto f=m.get_function(mod.handle,"test");
  if(a.status!=MemoryStatus::ok||s.status!=MemoryStatus::ok||mod.status!=MemoryStatus::ok||f.status!=MemoryStatus::ok)return 1;
  LaunchShape shape{{1,1,1},{32,1,1},0};
  std::array<KernelArg,2> args{{{ArgKind::buffer,a.handle,4},{ArgKind::u32,7,0}}};
  if(m.launch(f.handle,s.handle,shape,args)!=MemoryStatus::ok||!raw->launched)return 2;
  args[0].offset=16;if(m.launch(f.handle,s.handle,shape,args)!=MemoryStatus::invalid)return 3;
  if(m.unload_module(mod.handle)!=MemoryStatus::invalid||m.release_function(f.handle)!=MemoryStatus::ok||m.unload_module(mod.handle)!=MemoryStatus::ok)return 4;
  // Validate the entire v2 envelope, including malformed suffixes.
  Fake* backend=nullptr;
  constexpr auto features=feature_memory|feature_kernel|submission_batch_features|feature_submission_batch_v2;
  MemoryDispatcher dispatch({1,features,4096},[&](auto,MemoryStatus& status){
    status=MemoryStatus::ok;auto b=std::make_unique<Fake>();backend=b.get();return b;
  },1024,8);
  unsigned id=2;
  auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
    return dispatch.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
  };
  if(!send(MemoryOp::open,{0,0,0,0}))return 5;
  auto buf=send(MemoryOp::allocate,words({16})),stream=send(MemoryOp::stream_create),module=send(MemoryOp::module_load,{'x'});
  if(!buf||!stream||!module||buf->payload.size()!=12||stream->payload.size()!=12||module->payload.size()!=12)return 6;
  auto name=words({get(module->payload,4)});name.push_back('x');
  auto fn=send(MemoryOp::function_get,name);
  if(!fn||fn->payload.size()!=12)return 7;
  auto encode=[&](std::uint64_t offset){
    std::vector<std::uint8_t> b;put(b,static_cast<std::uint32_t>(MemoryOp::kernel_launch),4);put(b,88,4);
    put(b,get(fn->payload,4));put(b,get(stream->payload,4));
    for(auto x:shape.grid)put(b,x,4);for(auto x:shape.block)put(b,x,4);
    put(b,0,4);put(b,2,4);
    put(b,static_cast<unsigned>(ArgKind::buffer),4);put(b,get(buf->payload,4));put(b,offset);
    put(b,static_cast<unsigned>(ArgKind::u32),4);put(b,7);put(b,0);
    return b;
  };
  auto good=encode(4),bad=good;bad.push_back(0);
  if(send(MemoryOp::submission_batch_v2,bad)||backend->launched)return 8;
  if(send(MemoryOp::submission_batch,good)||backend->launched)return 9;
  auto invalid=encode(16);auto batch=good;batch.insert(batch.end(),invalid.begin(),invalid.end());batch.insert(batch.end(),good.begin(),good.end());
  auto result=send(MemoryOp::submission_batch_v2,batch);
  if(!result||result->payload.size()!=40||!backend->launched||get(result->payload,4,4)||get(result->payload,8)||
     get(result->payload,16,4)!=static_cast<unsigned>(MemoryStatus::invalid)||get(result->payload,28,4)!=submission_skipped)return 10;
  return 0;
}
