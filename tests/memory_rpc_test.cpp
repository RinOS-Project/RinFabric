// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../src/protocol/memory_wire.hpp"
#include <array>
#include <algorithm>
using namespace rinfabric;
using namespace rinfabric::memory_wire;
struct Fake:MemoryBackend{
  unsigned& frees;std::array<std::uint8_t,128> data{};DeviceAddress next=1;
  explicit Fake(unsigned& f):frees(f){}
  MemoryStatus allocate(std::size_t n,DeviceAddress& p)override{if(n>data.size()-next)return MemoryStatus::limit;p=next;next+=n;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{++frees;return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress p,std::span<const std::uint8_t>b)override{std::copy(b.begin(),b.end(),data.begin()+p);return MemoryStatus::ok;}
  MemoryStatus download(DeviceAddress p,std::span<std::uint8_t>b)override{std::copy_n(data.begin()+p,b.size(),b.begin());return MemoryStatus::ok;}
  MemoryStatus copy(DeviceAddress d,DeviceAddress s,std::size_t n)override{std::copy_n(data.begin()+s,n,data.begin()+d);return MemoryStatus::ok;}
};
int main(){
  unsigned frees=0;
  {
    MemoryDispatcher m({1,feature_memory,64},[&](std::uint32_t ordinal,MemoryStatus& s)->std::unique_ptr<MemoryBackend>{
      if(ordinal){s=MemoryStatus::invalid;return {};}s=MemoryStatus::ok;return std::make_unique<Fake>(frees);
    },32,2);
    std::uint32_t id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t>b){return m.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
    auto ok=[](const std::optional<Frame>& f,MemoryStatus s){return f&&f->payload.size()>=4&&get(f->payload,0,4)==static_cast<unsigned>(s);};
    if(!ok(send(MemoryOp::allocate,words({8})),MemoryStatus::invalid))return 1;
    if(!ok(send(MemoryOp::open,{0,0,0,0}),MemoryStatus::ok))return 2;
    auto a=send(MemoryOp::allocate,words({16})),b=send(MemoryOp::allocate,words({16}));
    if(!ok(a,MemoryStatus::ok)||!ok(b,MemoryStatus::ok))return 3;
    auto x=get(a->payload,4),y=get(b->payload,4);
    if(!ok(send(MemoryOp::allocate,words({1})),MemoryStatus::limit))return 4;
    auto data=words({x,12});data.insert(data.end(),{1,2,3,4});
    if(!ok(send(MemoryOp::upload,data),MemoryStatus::ok)||!ok(send(MemoryOp::copy,words({y,0,x,12,4})),MemoryStatus::ok))return 5;
    auto out=send(MemoryOp::download,words({y,0,4}));
    if(!ok(out,MemoryStatus::ok)||out->payload!=std::vector<std::uint8_t>{0,0,0,0,1,2,3,4})return 6;
    if(!ok(send(MemoryOp::download,words({y,15,4})),MemoryStatus::invalid))return 7;
    if(send(MemoryOp::download,words({y,0,61})))return 8;
    if(!ok(send(MemoryOp::free,words({x})),MemoryStatus::ok))return 9;
    if(m.dispatch({{static_cast<std::uint32_t>(MemoryOp::free),id-1,8},words({y})}))return 10;
  }
  if(frees!=2)return 11;
  const auto features=feature_memory|submission_batch_features|feature_legacy_stream|feature_capability_extensions;
  for(bool negotiated:{false,true}){
    MemoryDispatcher m({1,features,64,negotiated?memory_extensions():CapabilityExtensions{}},
      [&](std::uint32_t,MemoryStatus& status)->std::unique_ptr<MemoryBackend>{
        status=MemoryStatus::ok;return std::make_unique<Fake>(frees);
      },32,2);
    std::uint32_t id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> b){return m.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
    auto opened=send(MemoryOp::open,{0,0,0,0});if(!opened||get(opened->payload,0,4))return 12;
    auto alloc=send(MemoryOp::allocate,words({8}));if(!alloc||get(alloc->payload,0,4))return 13;
    auto x=get(alloc->payload,4);
    auto request=[&](unsigned count,unsigned index,std::uint64_t handle){
      std::vector<std::uint8_t> b;put(b,count,4);put(b,index,4);
      for(auto word:SubmissionCommand::copy(handle,0,x,0,4,0).words)put(b,word);
      return b;
    };
    auto first=send(MemoryOp::copy_window,request(3,0,x));
    if(!negotiated){if(first)return 14;continue;}
    auto status=[](const std::optional<Frame>& f,std::uint32_t s){
      return f&&f->payload.size()==16&&!get(f->payload,0,4)&&get(f->payload,4,4)==s&&!get(f->payload,8);
    };
    if(!status(first,0))return 15; // same-address no-op, no receipt
    if(!status(send(MemoryOp::copy_window,request(3,1,x+100)),static_cast<std::uint32_t>(MemoryStatus::invalid)))return 16;
    if(!status(send(MemoryOp::copy_window,request(3,2,x)),submission_skipped))return 17;
    if(!status(send(MemoryOp::copy_window,request(2,0,x)),0))return 18;
    if(send(MemoryOp::free,words({x})))return 19; // no interleaving
  }
  return 0;
}
