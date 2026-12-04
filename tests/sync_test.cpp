// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../src/protocol/memory_wire.hpp"
using namespace rinfabric;
using namespace rinfabric::memory_wire;
struct Fake final:MemoryBackend{
  unsigned& destroyed;NativeObject next=10;
  explicit Fake(unsigned& d):destroyed(d){}
  DeviceAddress address=4096;
  MemoryStatus allocate(std::size_t n,DeviceAddress& p)override{p=address;address+=n+4096;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
  unsigned sync_writes=0,fail_write=0;
  MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{++sync_writes;return sync_writes==fail_write?MemoryStatus::limit:MemoryStatus::ok;}
  MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::ok;}
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::ok;}
  std::uint64_t pending_download=0;bool ready=false;
  MemoryStatus download_async(DeviceAddress,std::size_t,NativeObject,std::uint64_t t)override{pending_download=t;ready=false;return MemoryStatus::ok;}
  MemoryStatus collect_download(std::uint64_t t,std::span<std::uint8_t> b)override{if(t!=pending_download)return MemoryStatus::invalid;if(!ready){ready=true;return MemoryStatus::not_ready;}for(auto& byte:b)byte=0x5a;pending_download=0;return MemoryStatus::ok;}
  bool auto_reap=false;
  unsigned maintenance_calls=0;
  MemoryStatus maintain_idle_staging()override{++maintenance_calls;return MemoryStatus::ok;}
  std::uint64_t tracked_upload=0;
  MemoryStatus upload_tracked(DeviceAddress p,std::span<const std::uint8_t> b,NativeObject stream,std::uint64_t ticket)override{
    auto rc=upload_async(p,b,stream);if(auto_reap&&rc==MemoryStatus::ok)tracked_upload=ticket;return rc;
  }
  MemoryStatus reap_uploads(std::array<std::uint64_t,8>& ids)override{ids={};if(auto_reap){ids[0]=tracked_upload;tracked_upload=0;}return MemoryStatus::ok;}
  unsigned reserved_upload=0,reserved_download=0,cancel_calls=0;
  MemoryStatus reservation_status=MemoryStatus::ok;
  MemoryStatus reserve_staging(bool download,std::uint64_t count)override{
    if(reservation_status!=MemoryStatus::ok)return reservation_status;
    (download?reserved_download:reserved_upload)=static_cast<unsigned>(count);return MemoryStatus::ok;
  }
  void cancel_staging_wait()noexcept override{++cancel_calls;}
  unsigned wave_begins=0,wave_ends=0,wave_granted=0,upload_calls=0;
  MemoryStatus wave_status=MemoryStatus::ok;
  MemoryStatus begin_staging_wave(bool download,std::uint64_t count)override{
    ++wave_begins;wave_granted=static_cast<unsigned>(count);
    return wave_status==MemoryStatus::ok?reserve_staging(download,count):wave_status;
  }
  void end_staging_wave()noexcept override{++wave_ends;}
  bool zero_credits=false;
  MemoryStatus transfer_credits(TransferCredits& c)override{c=zero_credits?TransferCredits{}:TransferCredits{8,8};return MemoryStatus::ok;}
  MemoryStatus upload_async(DeviceAddress,std::span<const std::uint8_t>,NativeObject)override{++upload_calls;return MemoryStatus::ok;}
  MemoryStatus copy_async(DeviceAddress,DeviceAddress,std::size_t,NativeObject)override{return MemoryStatus::ok;}
  std::uint64_t tracked_copy=0;bool copy_ready=true,copy_query_error=false;
  MemoryStatus copy_tracked(DeviceAddress dst,DeviceAddress src,std::size_t bytes,NativeObject stream,std::uint64_t ticket)override{
    auto rc=copy_async(dst,src,bytes,stream);if(auto_reap&&rc==MemoryStatus::ok)tracked_copy=ticket;return rc;
  }
  MemoryStatus reap_copies(std::array<std::uint64_t,32>& ids)override{
    ids={};if(copy_query_error)return MemoryStatus::driver_error;
    if(auto_reap&&copy_ready){ids[0]=tracked_copy;tracked_copy=0;}return MemoryStatus::ok;
  }
  MemoryStatus create_sync(SyncKind,NativeObject& o)override{o=next++;return MemoryStatus::ok;}
  MemoryStatus destroy_sync(SyncKind,NativeObject)override{++destroyed;return MemoryStatus::ok;}
  MemoryStatus synchronize(SyncKind,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus query(SyncKind kind,NativeObject o)override{return kind==SyncKind::stream&&o?MemoryStatus::not_ready:MemoryStatus::ok;}
  unsigned record_calls=0,wait_calls=0;
  MemoryStatus record(NativeObject,NativeObject)override{++record_calls;return MemoryStatus::ok;}
  MemoryStatus wait_event(NativeObject,NativeObject)override{++wait_calls;return MemoryStatus::ok;}
  MemoryStatus synchronize_context()override{return MemoryStatus::ok;}
};
int main(){
  unsigned destroyed=0;
  // The new wire status and cancel opcode are strictly capability-gated.
  for(bool control:{false,true}){
    Fake* fake=nullptr;
    const auto features=feature_memory|feature_sync|feature_sync_query|feature_async_d2d|feature_async_h2d|feature_transfer_credits|feature_staging_reserve|(control?feature_staging_control:0u);
    MemoryDispatcher dispatcher({1,features,64},[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;auto backend=std::make_unique<Fake>(destroyed);fake=backend.get();return backend;
    },64,8);
    std::uint32_t request=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
      return dispatcher.dispatch({{static_cast<std::uint32_t>(op),request++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
    };
    auto is=[](const std::optional<Frame>& r,MemoryStatus status){
      return r&&r->payload.size()==4&&get(r->payload,0,4)==static_cast<unsigned>(status);
    };
    if(!is(send(MemoryOp::open,{0,0,0,0}),MemoryStatus::ok)||!fake)return 81;
    fake->reservation_status=MemoryStatus::staging_busy;
    if(!is(send(MemoryOp::staging_reserve,words({0,1})),control?MemoryStatus::staging_busy:MemoryStatus::limit))return 82;
    if(send(MemoryOp::staging_cancel,{1})||fake->cancel_calls)return 83;
    auto cancelled=send(MemoryOp::staging_cancel);
    if(control){
      if(!is(cancelled,MemoryStatus::ok)||fake->cancel_calls!=1)return 84;
      if(!is(send(MemoryOp::staging_cancel),MemoryStatus::ok)||fake->cancel_calls!=2)return 85;
      fake->reservation_status=MemoryStatus::limit;
      if(!is(send(MemoryOp::staging_reserve,words({0,1})),MemoryStatus::limit))return 86;
    }else if(cancelled||fake->cancel_calls)return 87;
    fake->reservation_status=MemoryStatus::ok;
    if(!is(send(MemoryOp::staging_reserve,words({0,1})),MemoryStatus::ok)||fake->reserved_upload!=1)return 88;
    if(!is(send(MemoryOp::close),MemoryStatus::ok))return 89;
  }
  {
    auto backend=std::make_unique<Fake>(destroyed);auto* fake=backend.get();fake->zero_credits=true;
    MemorySession session(std::move(backend),64,8,true,true);
    if(session.reserve_staging(false,1)!=MemoryStatus::ok||fake->reserved_upload!=1)return 80;
  }
  {
    MemoryDispatcher d({1,feature_memory|feature_sync,64},[&](std::uint32_t,MemoryStatus& s){s=MemoryStatus::ok;return std::make_unique<Fake>(destroyed);},16,2);
    std::uint32_t id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> b={}){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
    auto is=[](const std::optional<Frame>& r,MemoryStatus s){return r&&r->payload.size()>=4&&get(r->payload,0,4)==static_cast<unsigned>(s);};
    if(!is(send(MemoryOp::open,{0,0,0,0}),MemoryStatus::ok))return 1;
    auto s=send(MemoryOp::stream_create),e=send(MemoryOp::event_create);
    if(!is(s,MemoryStatus::ok)||!is(e,MemoryStatus::ok)||s->payload.size()!=12||e->payload.size()!=12)return 2;
    auto sh=get(s->payload,4),eh=get(e->payload,4);
    if(sh==eh||!is(send(MemoryOp::allocate,words({1})),MemoryStatus::limit))return 3;
    if(!is(send(MemoryOp::event_record,words({eh,sh})),MemoryStatus::ok)||!is(send(MemoryOp::stream_wait_event,words({sh,eh})),MemoryStatus::ok))return 4;
    if(!is(send(MemoryOp::stream_sync,words({eh})),MemoryStatus::invalid)||!is(send(MemoryOp::event_destroy,words({sh})),MemoryStatus::invalid))return 5;
    if(!is(send(MemoryOp::event_sync,words({eh})),MemoryStatus::ok)||!is(send(MemoryOp::context_sync),MemoryStatus::ok))return 6;
    if(!is(send(MemoryOp::stream_destroy,words({sh})),MemoryStatus::ok)||!is(send(MemoryOp::stream_destroy,words({sh})),MemoryStatus::invalid))return 7;
    if(!is(send(MemoryOp::close),MemoryStatus::ok))return 8;
    if(send(MemoryOp::open,{0,0,0,0}))return 9;
  }
  if(destroyed!=2)return 10;
  for(bool enabled:{false,true}){
    MemoryDispatcher d({1,feature_memory|feature_sync|(enabled?feature_legacy_stream:0u),64},[&](std::uint32_t,MemoryStatus& s){s=MemoryStatus::ok;return std::make_unique<Fake>(destroyed);},16,1);
    std::uint32_t id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> b={}){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
    auto is=[](const std::optional<Frame>& r,MemoryStatus s){return r&&r->payload.size()>=4&&get(r->payload,0,4)==static_cast<unsigned>(s);};
    if(!is(send(MemoryOp::open,{0,0,0,0}),MemoryStatus::ok))return 11;
    auto e=send(MemoryOp::event_create);if(!is(e,MemoryStatus::ok))return 12;
    auto eh=get(e->payload,4);auto expected=enabled?MemoryStatus::ok:MemoryStatus::invalid;
    if(!is(send(MemoryOp::stream_sync,words({0})),expected)||!is(send(MemoryOp::event_record,words({eh,0})),expected)||!is(send(MemoryOp::stream_wait_event,words({0,eh})),expected))return 13;
    if(!is(send(MemoryOp::stream_destroy,words({0})),MemoryStatus::invalid)||!is(send(MemoryOp::event_sync,words({0})),MemoryStatus::invalid))return 14;
    if(!is(send(MemoryOp::close),MemoryStatus::ok))return 15;
  }
  if(destroyed!=4)return 16;
  for(bool enabled:{false,true}){
    MemoryDispatcher d({1,feature_memory|feature_sync|feature_legacy_stream|(enabled?feature_sync_query:0u),64},[&](std::uint32_t,MemoryStatus& s){s=MemoryStatus::ok;return std::make_unique<Fake>(destroyed);},16,2);
    std::uint32_t id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> b={}){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
    auto is=[](const std::optional<Frame>& r,MemoryStatus s){return r&&r->payload.size()==4&&get(r->payload,0,4)==static_cast<unsigned>(s);};
    if(!is(send(MemoryOp::open,{0,0,0,0}),MemoryStatus::ok))return 17;
    auto s=send(MemoryOp::stream_create),e=send(MemoryOp::event_create);
    if(!s||!e||s->payload.size()!=12||e->payload.size()!=12)return 18;
    auto sh=get(s->payload,4),eh=get(e->payload,4);
    auto query=send(MemoryOp::stream_query,words({sh}));
    if(!enabled){if(query)return 19;continue;}
    if(!is(query,MemoryStatus::not_ready)||!is(send(MemoryOp::event_query,words({eh})),MemoryStatus::ok))return 20;
    if(!is(send(MemoryOp::stream_query,words({0})),MemoryStatus::ok)||!is(send(MemoryOp::event_query,words({sh})),MemoryStatus::invalid))return 21;
    if(send(MemoryOp::stream_query,{}))return 22;
    if(!is(send(MemoryOp::close),MemoryStatus::ok))return 23;
  }
  if(destroyed!=8)return 24;
  MemoryDispatcher d({1,feature_memory|feature_sync|feature_sync_query|feature_async_d2d|feature_async_h2d|feature_async_d2h|feature_dependency_retire|feature_transfer_credits|feature_staging_reserve|feature_legacy_stream,64},[&](std::uint32_t,MemoryStatus& s){s=MemoryStatus::ok;return std::make_unique<Fake>(destroyed);},64,8);
  std::uint32_t id=2;
  auto send=[&](MemoryOp op,std::vector<std::uint8_t> b={}){return d.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(b.size())},std::move(b)});};
  auto is=[](const std::optional<Frame>& r,MemoryStatus s){return r&&r->payload.size()>=4&&get(r->payload,0,4)==static_cast<unsigned>(s);};
  if(!is(send(MemoryOp::open,{0,0,0,0}),MemoryStatus::ok))return 25;
  auto a=send(MemoryOp::allocate,words({16})),b=send(MemoryOp::allocate,words({16})),stream=send(MemoryOp::stream_create),event=send(MemoryOp::event_create);
  if(!is(a,MemoryStatus::ok)||!is(b,MemoryStatus::ok)||!is(stream,MemoryStatus::ok)||!is(event,MemoryStatus::ok))return 26;
  auto ah=get(a->payload,4),bh=get(b->payload,4),sh=get(stream->payload,4),eh=get(event->payload,4);
  if(!is(send(MemoryOp::copy_async,words({bh,0,ah,0,17,sh})),MemoryStatus::invalid))return 27;
  if(!is(send(MemoryOp::copy_async,words({bh,0,ah,0,16,sh})),MemoryStatus::ok))return 28;
  if(!is(send(MemoryOp::free,words({ah})),MemoryStatus::not_ready)||!is(send(MemoryOp::stream_destroy,words({sh})),MemoryStatus::not_ready))return 29;
  if(!is(send(MemoryOp::stream_query,words({sh})),MemoryStatus::not_ready)||!is(send(MemoryOp::event_record,words({eh,sh})),MemoryStatus::ok)||!is(send(MemoryOp::event_query,words({eh})),MemoryStatus::ok))return 30;
  if(!is(send(MemoryOp::free,words({ah})),MemoryStatus::ok)||!is(send(MemoryOp::free,words({bh})),MemoryStatus::ok)||!is(send(MemoryOp::stream_destroy,words({sh})),MemoryStatus::ok))return 31;
  auto target=send(MemoryOp::allocate,words({16}));if(!is(target,MemoryStatus::ok))return 33;
  auto th=get(target->payload,4);
  auto upload=words({th,0,0});upload.insert(upload.end(),16,0x5a);
  if(!is(send(MemoryOp::upload_async,upload),MemoryStatus::ok)||!is(send(MemoryOp::free,words({th})),MemoryStatus::not_ready))return 34;
  if(!is(send(MemoryOp::context_sync),MemoryStatus::ok)||!is(send(MemoryOp::free,words({th})),MemoryStatus::ok))return 35;
  if(!is(send(MemoryOp::staging_reserve,words({0,8})),MemoryStatus::ok)||!is(send(MemoryOp::staging_reserve,words({1,8})),MemoryStatus::ok))return 52;
  auto credits=send(MemoryOp::transfer_credits);
  if(!is(credits,MemoryStatus::ok)||credits->payload.size()!=20||get(credits->payload,4)!=8||get(credits->payload,12)!=8)return 49;
  auto source=send(MemoryOp::allocate,words({16}));if(!is(source,MemoryStatus::ok))return 36;
  auto dh=get(source->payload,4);
  auto enqueue=send(MemoryOp::download_async,words({dh,0,16,0}));
  if(!is(enqueue,MemoryStatus::ok)||enqueue->payload.size()!=12)return 37;
  auto ticket=get(enqueue->payload,4);
  credits=send(MemoryOp::transfer_credits);if(!is(credits,MemoryStatus::ok)||get(credits->payload,12)!=7)return 50;
  if(!is(send(MemoryOp::staging_reserve,words({1,8})),MemoryStatus::limit)||!is(send(MemoryOp::staging_reserve,words({1,7})),MemoryStatus::ok))return 53;
  if(!is(send(MemoryOp::free,words({dh})),MemoryStatus::not_ready)||!is(send(MemoryOp::download_collect,words({ticket,15})),MemoryStatus::invalid))return 38;
  if(!is(send(MemoryOp::download_collect,words({ticket,16})),MemoryStatus::not_ready))return 39;
  auto result=send(MemoryOp::download_collect,words({ticket,16}));
  if(!is(result,MemoryStatus::ok)||result->payload.size()!=20)return 40;
  for(unsigned i=4;i<20;++i)if(result->payload[i]!=0x5a)return 41;
  credits=send(MemoryOp::transfer_credits);if(!is(credits,MemoryStatus::ok)||get(credits->payload,12)!=8)return 51;
  if(!is(send(MemoryOp::download_collect,words({ticket,16})),MemoryStatus::invalid)||!is(send(MemoryOp::free,words({dh})),MemoryStatus::ok))return 42;
  auto a2=send(MemoryOp::allocate,words({16})),b2=send(MemoryOp::allocate,words({16})),s2=send(MemoryOp::stream_create),s3=send(MemoryOp::stream_create);
  if(!is(a2,MemoryStatus::ok)||!is(b2,MemoryStatus::ok)||!is(s2,MemoryStatus::ok)||!is(s3,MemoryStatus::ok))return 43;
  auto a2h=get(a2->payload,4),b2h=get(b2->payload,4),s2h=get(s2->payload,4),s3h=get(s3->payload,4);
  if(!is(send(MemoryOp::copy_async,words({b2h,0,a2h,0,16,s2h})),MemoryStatus::ok)||!is(send(MemoryOp::event_record,words({eh,s2h})),MemoryStatus::ok)||!is(send(MemoryOp::stream_wait_event,words({s3h,eh})),MemoryStatus::ok))return 44;
  if(!is(send(MemoryOp::stream_sync,words({s3h})),MemoryStatus::ok)||!is(send(MemoryOp::free,words({a2h})),MemoryStatus::ok)||!is(send(MemoryOp::free,words({b2h})),MemoryStatus::ok))return 45;
  auto target2=send(MemoryOp::allocate,words({16}));if(!is(target2,MemoryStatus::ok))return 46;
  auto target2h=get(target2->payload,4);
  auto pending=words({target2h,0,0});pending.insert(pending.end(),16,0x3c);
  if(!is(send(MemoryOp::upload_async,pending),MemoryStatus::ok))return 47;
  auto synchronous=words({target2h,0});synchronous.insert(synchronous.end(),16,0x7a);
  if(!is(send(MemoryOp::upload,synchronous),MemoryStatus::ok)||!is(send(MemoryOp::free,words({target2h})),MemoryStatus::ok))return 48;
  if(send(MemoryOp::staging_reserve,words({2,1}))||send(MemoryOp::staging_reserve,words({0,9})))return 54;
  if(!is(send(MemoryOp::close),MemoryStatus::ok))return 32;
  {
    auto backend=std::make_unique<Fake>(destroyed);auto* fake=backend.get();fake->auto_reap=true;
    MemorySession session(std::move(backend),64,8,true,true);
    auto a=session.allocate(16);if(a.status!=MemoryStatus::ok)return 55;
    std::array<std::uint8_t,16> bytes{};
    // Exceed the 128-ticket tracker limit without any context fence.
    for(unsigned i=0;i<300;++i)if(session.upload_async(a.handle,0,bytes,0)!=MemoryStatus::ok)return 56;
    if(session.free(a.handle)!=MemoryStatus::not_ready)return 57;
    TransferCredits credits{};
    if(session.transfer_credits(credits)!=MemoryStatus::ok||credits.upload!=8||session.free(a.handle)!=MemoryStatus::ok)return 58;
    // An event/fence can retire a ticket before the private event is reaped.
    // Its stale completion must not retire a subsequent allocation.
    auto b=session.allocate(16);if(b.status!=MemoryStatus::ok)return 59;
    if(session.upload_async(b.handle,0,bytes,0)!=MemoryStatus::ok||session.synchronize_context()!=MemoryStatus::ok)return 60;
    if(session.upload_async(b.handle,0,bytes,0)!=MemoryStatus::ok||session.free(b.handle)!=MemoryStatus::not_ready)return 61;
    if(session.transfer_credits(credits)!=MemoryStatus::ok||session.free(b.handle)!=MemoryStatus::ok)return 62;
  }
  {
    auto backend=std::make_unique<Fake>(destroyed);auto* fake=backend.get();fake->auto_reap=true;
    MemorySession session(std::move(backend),64,8,true,true);
    auto a=session.allocate(16),b=session.allocate(16);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok)return 63;
    for(unsigned i=0;i<300;++i)if(session.copy_async(b.handle,0,a.handle,0,16,0)!=MemoryStatus::ok)return 64;
    if(session.free(a.handle)!=MemoryStatus::not_ready||session.free(b.handle)!=MemoryStatus::not_ready)return 65;
    TransferCredits credits{};
    fake->copy_ready=false;
    if(session.transfer_credits(credits)!=MemoryStatus::ok||session.free(a.handle)!=MemoryStatus::not_ready)return 66;
    fake->copy_query_error=true;
    if(session.transfer_credits(credits)!=MemoryStatus::driver_error||session.free(b.handle)!=MemoryStatus::not_ready)return 67;
    fake->copy_query_error=false;fake->copy_ready=true;
    if(session.synchronize_context()!=MemoryStatus::ok||session.transfer_credits(credits)!=MemoryStatus::ok)return 68;
    if(session.copy_async(b.handle,0,a.handle,0,16,0)!=MemoryStatus::ok)return 69;
    if(session.transfer_credits(credits)!=MemoryStatus::ok||session.free(a.handle)!=MemoryStatus::ok||session.free(b.handle)!=MemoryStatus::ok)return 70;
  }
  {
    auto backend=std::make_unique<Fake>(destroyed);auto* fake=backend.get();fake->auto_reap=true;
    MemorySession session(std::move(backend),64,8,true,true);
    auto a=session.allocate(16),b=session.allocate(16),c=session.allocate(16);
    std::array<std::uint8_t,16> bytes{};
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok||c.status!=MemoryStatus::ok)return 71;
    if(session.copy_async(b.handle,0,a.handle,0,16,0)!=MemoryStatus::ok)return 72;
    fake->copy_ready=false;
    if(session.upload_async(c.handle,0,bytes,0)!=MemoryStatus::ok)return 73;
    auto download=session.download_async(a.handle,0,16,0);
    if(download.status!=MemoryStatus::ok)return 74;
    if(session.maintain_idle_staging()!=MemoryStatus::ok||fake->maintenance_calls!=1)return 75;
    if(session.free(c.handle)!=MemoryStatus::ok||session.free(b.handle)!=MemoryStatus::not_ready)return 76;
    fake->copy_ready=true;
    if(session.maintain_idle_staging()!=MemoryStatus::ok||session.free(b.handle)!=MemoryStatus::ok||session.free(a.handle)!=MemoryStatus::not_ready)return 77;
    if(session.collect_download(download.handle,bytes)!=MemoryStatus::not_ready||session.collect_download(download.handle,bytes)!=MemoryStatus::ok||session.free(a.handle)!=MemoryStatus::ok)return 78;
    fake->copy_query_error=true;
    if(session.maintain_idle_staging()!=MemoryStatus::driver_error||fake->maintenance_calls!=2)return 79;
  }
  {
    Fake* fake=nullptr;
    constexpr auto base=feature_memory|feature_sync|feature_sync_query|feature_async_d2d|
                        feature_async_h2d|feature_legacy_stream|feature_dependency_retire;
    for(bool receipts:{false,true}){
      MemoryDispatcher dispatcher({1,base|(receipts?(feature_transfer_receipts|feature_transfer_query_batch):0u),64},
        [&](std::uint32_t,MemoryStatus& status){
          status=MemoryStatus::ok;auto b=std::make_unique<Fake>(destroyed);
          fake=b.get();fake->auto_reap=true;fake->copy_ready=false;return b;
        },64,8);
      std::uint32_t id=2;
      auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
        return dispatcher.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
      };
      auto is=[](const std::optional<Frame>& frame,MemoryStatus status,std::size_t size=4){
        return frame&&frame->payload.size()==size&&get(frame->payload,0,4)==static_cast<unsigned>(status);
      };
      if(!is(send(MemoryOp::open,{0,0,0,0}),MemoryStatus::ok))return 90;
      auto a=send(MemoryOp::allocate,words({16})),b=send(MemoryOp::allocate,words({16})),c=send(MemoryOp::allocate,words({16}));
      if(!is(a,MemoryStatus::ok,12)||!is(b,MemoryStatus::ok,12)||!is(c,MemoryStatus::ok,12))return 91;
      auto ah=get(a->payload,4),bh=get(b->payload,4),ch=get(c->payload,4);
      auto copy=send(MemoryOp::copy_async,words({bh,0,ah,0,16,0}));
      auto data=words({ch,0,0});data.insert(data.end(),16,0x2a);
      auto upload=send(MemoryOp::upload_async,data);
      const auto size=receipts?12u:4u;
      if(!is(copy,MemoryStatus::ok,size)||!is(upload,MemoryStatus::ok,size))return 92;
      if(receipts){
        auto ct=get(copy->payload,4),ut=get(upload->payload,4);
        if(!ct||!ut||ct==ut)return 93;
        auto batch=send(MemoryOp::transfer_query_batch,words({ct,ut,ut+1,ut}));
        if(!is(batch,MemoryStatus::ok,20)||
           get(batch->payload,4,4)!=static_cast<unsigned>(MemoryStatus::not_ready)||
           get(batch->payload,8,4)!=static_cast<unsigned>(MemoryStatus::ok)||
           get(batch->payload,12,4)!=static_cast<unsigned>(MemoryStatus::invalid)||
           get(batch->payload,16,4)!=static_cast<unsigned>(MemoryStatus::ok))return 106;
        if(send(MemoryOp::transfer_query_batch)||send(MemoryOp::transfer_query_batch,{1})||
           send(MemoryOp::transfer_query_batch,words({0}))||
           send(MemoryOp::transfer_query_batch,std::vector<std::uint8_t>(72,1)))return 107;
        if(!is(send(MemoryOp::transfer_query,words({ut})),MemoryStatus::ok)||
           !is(send(MemoryOp::transfer_query,words({ct})),MemoryStatus::not_ready))return 94;
        if(!is(send(MemoryOp::free,words({ch})),MemoryStatus::ok)||
           !is(send(MemoryOp::free,words({bh})),MemoryStatus::not_ready))return 95;
        if(!is(send(MemoryOp::transfer_query,words({ut+1})),MemoryStatus::invalid)||
           send(MemoryOp::transfer_query,words({0}))||send(MemoryOp::transfer_query,{1}))return 96;
        fake->copy_query_error=true;
        if(!is(send(MemoryOp::transfer_query_batch,words({ut,ct})),MemoryStatus::driver_error))return 108;
        if(!is(send(MemoryOp::transfer_query,words({ct})),MemoryStatus::driver_error))return 97;
        fake->copy_query_error=false;fake->copy_ready=true;
        if(!is(send(MemoryOp::transfer_query,words({ct})),MemoryStatus::ok)||
           !is(send(MemoryOp::transfer_query,words({ct})),MemoryStatus::ok))return 98;
        auto noop=send(MemoryOp::copy_async,words({bh,0,bh,0,16,0}));
        if(!is(noop,MemoryStatus::ok,12)||get(noop->payload,4))return 99;
      }else if(send(MemoryOp::transfer_query,words({1}))||send(MemoryOp::transfer_query_batch,words({1})))return 100;
      if(!is(send(MemoryOp::close),MemoryStatus::ok))return 101;
    }
  }
  {
    auto backend=std::make_unique<Fake>(destroyed);backend->auto_reap=true;
    auto session=std::make_unique<MemorySession>(std::move(backend),64,8,true,true);
    auto a=session->allocate(16);std::array<std::uint8_t,16> data{};
    std::uint64_t first=0,last=0;
    if(a.status!=MemoryStatus::ok||session->upload_async(a.handle,0,data,0,&first)!=MemoryStatus::ok||!first)return 102;
    for(std::size_t i=0;i<MemorySession::completion_receipt_capacity;++i)
      if(session->upload_async(a.handle,0,data,0,&last)!=MemoryStatus::ok)return 103;
    if(last==first||session->query_transfer(first)!=MemoryStatus::invalid||
       session->query_transfer(last)!=MemoryStatus::ok||session->free(a.handle)!=MemoryStatus::ok)return 104;
    std::uint64_t rejected=99;
    if(session->upload_async(a.handle,0,data,0,&rejected)!=MemoryStatus::invalid||rejected)return 105;
  }
  // Validate the whole envelope before dispatch. A runtime error stops
  // the suffix but preserves the acknowledged prefix.
  for(bool enabled:{false,true}){
    Fake* fake=nullptr;
    constexpr auto base=feature_memory|feature_legacy_stream|(submission_batch_features&~feature_submission_batch);
    MemoryDispatcher dispatcher({1,base|(enabled?feature_submission_batch:0u),1024},
      [&](std::uint32_t,MemoryStatus& status){status=MemoryStatus::ok;auto b=std::make_unique<Fake>(destroyed);fake=b.get();return b;},64,8);
    std::uint32_t id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
      return dispatcher.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
    };
    auto encode=[](std::initializer_list<SubmissionCommand> list){
      std::vector<std::uint8_t> b;for(const auto& c:list){put(b,static_cast<std::uint32_t>(c.op),4);for(auto w:c.words)put(b,w);}return b;
    };
    if(!send(MemoryOp::open,{0,0,0,0}))return 109;
    auto a=send(MemoryOp::allocate,words({16})),b=send(MemoryOp::allocate,words({16})),ev=send(MemoryOp::event_create);
    if(!a||!b||!ev||a->payload.size()!=12||b->payload.size()!=12||ev->payload.size()!=12)return 110;
    auto ah=get(a->payload,4),bh=get(b->payload,4),eh=get(ev->payload,4);
    auto record=SubmissionCommand::record(eh,0),wait=SubmissionCommand::wait(0,eh);
    auto copy=SubmissionCommand::copy(bh,0,ah,0,16,0);
    auto malformed=wait;malformed.words[5]=1;
    if(send(MemoryOp::submission_batch,encode({record,malformed}))||fake->record_calls)return 111;
    if(!enabled){if(send(MemoryOp::submission_batch,encode({record}))||fake->record_calls)return 112;continue;}
    auto batch=send(MemoryOp::submission_batch,encode({copy,record,wait}));
    if(!batch||batch->payload.size()!=40||get(batch->payload,0,4)||get(batch->payload,4,4)||!get(batch->payload,8)||
       get(batch->payload,16,4)||get(batch->payload,20)||get(batch->payload,28,4)||get(batch->payload,32)||
       fake->record_calls!=1||fake->wait_calls!=1)return 113;
    auto invalid=SubmissionCommand::copy(bh,16,ah,0,16,0);
    auto stopped=send(MemoryOp::submission_batch,encode({record,invalid,wait}));
    if(!stopped||stopped->payload.size()!=40||get(stopped->payload,4,4)||
       get(stopped->payload,16,4)!=static_cast<unsigned>(MemoryStatus::invalid)||get(stopped->payload,20)||
       get(stopped->payload,28,4)!=submission_skipped||get(stopped->payload,32)||
       fake->record_calls!=2||fake->wait_calls!=1)return 114;
    if(send(MemoryOp::submission_batch)||send(MemoryOp::submission_batch,std::vector<std::uint8_t>(17*submission_command_bytes))||
       send(MemoryOp::submission_batch,encode({{MemoryOp::free,{ah}}})))return 115;
    auto noop=send(MemoryOp::submission_batch,encode({SubmissionCommand::copy(ah,0,ah,0,16,0)}));
    if(!noop||noop->payload.size()!=16||get(noop->payload,4,4)||get(noop->payload,8))return 116;
    if(!send(MemoryOp::context_sync)||!send(MemoryOp::close))return 117;
  }
  // Mixed single-chunk staged batch: validate all records, reserve each
  // chunk before DMA, keep download IDs separate, stop on staging contention.
  {
    Fake* fake=nullptr;
    constexpr auto features=feature_memory|feature_legacy_stream|submission_staging_features|feature_async_h2d|feature_async_d2h;
    MemoryDispatcher dispatcher({1,features,1024},[&](auto,MemoryStatus& s){
      s=MemoryStatus::ok;auto b=std::make_unique<Fake>(destroyed);fake=b.get();return b;
    },64,8);
    unsigned id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
      return dispatcher.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
    };
    if(!send(MemoryOp::open,{0,0,0,0}))return 118;
    auto a=send(MemoryOp::allocate,words({16})),b=send(MemoryOp::allocate,words({16}));
    if(!a||!b||a->payload.size()!=12||b->payload.size()!=12)return 119;
    auto ah=get(a->payload,4),bh=get(b->payload,4);
    std::vector<std::uint8_t> upload,download,copy;
    put(upload,static_cast<unsigned>(MemoryOp::upload_async),4);put(upload,32,4);
    for(auto w:{ah,std::uint64_t{0},std::uint64_t{0}})put(upload,w);
    upload.insert(upload.end(),8,7);
    put(download,static_cast<unsigned>(MemoryOp::download_async),4);put(download,32,4);
    for(auto w:{ah,std::uint64_t{0},std::uint64_t{8},std::uint64_t{0}})put(download,w);
    put(copy,static_cast<unsigned>(MemoryOp::copy_async),4);put(copy,48,4);
    for(auto w:{bh,std::uint64_t{0},ah,std::uint64_t{0},std::uint64_t{8},std::uint64_t{0}})put(copy,w);
    auto malformed=upload;malformed.push_back(0);
    if(send(MemoryOp::submission_batch_v2,malformed)||fake->reserved_upload)return 120;
    auto mixed=upload;mixed.insert(mixed.end(),download.begin(),download.end());mixed.insert(mixed.end(),copy.begin(),copy.end());
    auto batch=send(MemoryOp::submission_batch_v2,mixed);
    if(!batch||batch->payload.size()!=40||get(batch->payload,4,4)||!get(batch->payload,8)||
       get(batch->payload,16,4)||!get(batch->payload,20)||get(batch->payload,28,4)||get(batch->payload,32)<=get(batch->payload,8)||
       fake->reserved_upload!=1||fake->reserved_download!=1)return 121;
    auto download_id=get(batch->payload,20);
    if(!send(MemoryOp::context_sync))return 122;
    auto pending=send(MemoryOp::download_collect,words({download_id,8}));
    auto collected=send(MemoryOp::download_collect,words({download_id,8}));
    if(!pending||get(pending->payload,0,4)!=static_cast<unsigned>(MemoryStatus::not_ready)||
       !collected||collected->payload.size()!=12||collected->payload[4]!=0x5a)return 123;
    fake->reservation_status=MemoryStatus::staging_busy;
    auto stopped=send(MemoryOp::submission_batch_v2,mixed);
    if(!stopped||stopped->payload.size()!=40||get(stopped->payload,4,4)!=static_cast<unsigned>(MemoryStatus::limit)||
       get(stopped->payload,8)||get(stopped->payload,16,4)!=submission_skipped||
       get(stopped->payload,28,4)!=submission_skipped||!fake->cancel_calls||fake->pending_download)return 124;
    if(!send(MemoryOp::close))return 125;
  }
  // Full request validation must precede destructive collection.
  {
    Fake* fake=nullptr;
    constexpr auto features=feature_memory|feature_legacy_stream|download_collect_batch_features;
    MemoryDispatcher dispatcher({1,features,1024},[&](auto,MemoryStatus& s){
      s=MemoryStatus::ok;auto b=std::make_unique<Fake>(destroyed);fake=b.get();return b;
    },64,8);
    unsigned id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
      return dispatcher.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
    };
    if(!send(MemoryOp::open,{0,0,0,0}))return 126;
    auto a=send(MemoryOp::allocate,words({16}));if(!a||a->payload.size()!=12)return 127;
    auto d=send(MemoryOp::download_async,words({get(a->payload,4),0,8,0}));
    if(!d||d->payload.size()!=12)return 128;
    auto ticket=get(d->payload,4);
    if(send(MemoryOp::download_collect_batch,words({ticket,8,ticket,8}))||fake->ready)return 129;
    if(send(MemoryOp::download_collect_batch,words({ticket,8,ticket+1,1024}))||fake->ready)return 130;
    auto pending=send(MemoryOp::download_collect_batch,words({ticket,8,ticket+1,8}));
    if(!pending||pending->payload.size()!=28||get(pending->payload,4,4)!=static_cast<unsigned>(MemoryStatus::not_ready)||
       get(pending->payload,16,4)!=submission_skipped||get(pending->payload,8)||get(pending->payload,20))return 131;
    auto partial=send(MemoryOp::download_collect_batch,words({ticket,8,ticket+1,8,ticket+2,8}));
    if(!partial||partial->payload.size()!=40||get(partial->payload,4,4)||partial->payload[8]!=0x5a||
       get(partial->payload,16,4)!=static_cast<unsigned>(MemoryStatus::invalid)||get(partial->payload,28,4)!=submission_skipped||
       get(partial->payload,20)||get(partial->payload,32)||fake->pending_download)return 132;
    if(!send(MemoryOp::close))return 133;
  }
  // A homogeneous staged run gets one scoped grant before its first DMA.
  // Admission failure executes no part of that run; invalid later handles
  // release the unused grant without rolling back an accepted prefix.
  for(unsigned mode=0;mode<3;++mode){
    Fake* fake=nullptr;
    constexpr auto features=feature_memory|feature_legacy_stream|submission_staging_features|feature_async_h2d|feature_staging_wave;
    MemoryDispatcher dispatcher({1,features,1024},[&](auto,MemoryStatus& s){
      s=MemoryStatus::ok;auto b=std::make_unique<Fake>(destroyed);fake=b.get();return b;
    },64,8);
    unsigned id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
      return dispatcher.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
    };
    if(!send(MemoryOp::open,{0,0,0,0}))return 164;
    auto a=send(MemoryOp::allocate,words({16}));if(!a||a->payload.size()!=12)return 165;
    auto handle=get(a->payload,4);
    std::vector<std::uint8_t> payload;
    for(unsigned i=0;i<3;++i){
      put(payload,static_cast<unsigned>(MemoryOp::upload_async),4);put(payload,28,4);
      put(payload,handle);put(payload,mode==2&&i==1?16:i*4);put(payload,0);
      payload.insert(payload.end(),4,static_cast<std::uint8_t>(i));
    }
    if(mode==1)fake->wave_status=MemoryStatus::staging_busy;
    auto r=send(MemoryOp::submission_batch_v2,payload);
    if(!r||r->payload.size()!=40||get(r->payload,0,4)||fake->wave_begins!=1||fake->wave_granted!=3)return 166;
    if(mode==0){
      if(fake->upload_calls!=3||fake->wave_ends!=1||get(r->payload,4,4)||get(r->payload,16,4)||get(r->payload,28,4)||
         !get(r->payload,8)||get(r->payload,20)<=get(r->payload,8)||get(r->payload,32)<=get(r->payload,20))return 167;
    }else if(mode==1){
      if(fake->upload_calls||fake->wave_ends||!fake->cancel_calls||
         get(r->payload,4,4)!=static_cast<unsigned>(MemoryStatus::limit)||get(r->payload,16,4)!=submission_skipped||
         get(r->payload,28,4)!=submission_skipped)return 168;
    }else if(fake->upload_calls!=1||fake->wave_ends!=1||get(r->payload,4,4)||!get(r->payload,8)||
       get(r->payload,16,4)!=static_cast<unsigned>(MemoryStatus::invalid)||get(r->payload,28,4)!=submission_skipped)return 169;
    if(!send(MemoryOp::context_sync)||!send(MemoryOp::close))return 170;
  }
  // Upload windows are distinct from ordinary uploads: validate the
  // complete destination range, enforce record order, and skip the suffix.
  for(unsigned mode=0;mode<6;++mode){
    Fake* fake=nullptr;
    const auto features=feature_memory|(mode==5?0u:feature_write_pipeline);
    MemoryDispatcher dispatcher({1,features,1024},[&](auto,MemoryStatus& s){
      s=MemoryStatus::ok;auto b=std::make_unique<Fake>(destroyed);fake=b.get();return b;
    },4096,8);
    unsigned id=2;
    auto send=[&](MemoryOp op,std::vector<std::uint8_t> payload={}){
      return dispatcher.dispatch({{static_cast<std::uint32_t>(op),id++,static_cast<std::uint32_t>(payload.size())},std::move(payload)});
    };
    if(!send(MemoryOp::open,{0,0,0,0}))return 171;
    auto a=send(MemoryOp::allocate,words({4096}));if(!a||a->payload.size()!=12)return 172;
    const auto h=get(a->payload,4);
    auto record=[&](unsigned index,std::uint64_t base=0){
      auto b=words({h,base+index*992});put(b,3,4);put(b,index,4);put(b,1991);
      b.insert(b.end(),index==2?7:992,0x5a);return send(MemoryOp::upload_window,std::move(b));
    };
    if(mode==5){if(record(0)||fake->sync_writes)return 173;continue;}
    if(mode==1)fake->fail_write=2;
    const auto base=mode==2?3000:0;
    auto r=record(0,base);
    if(!r||r->payload.size()!=8||get(r->payload,0,4)||
       get(r->payload,4,4)!=static_cast<unsigned>(mode==2?MemoryStatus::invalid:MemoryStatus::ok))return 174;
    if(mode==3){if(send(MemoryOp::free,words({h}))||fake->sync_writes!=1)return 175;continue;}
    if(mode==4){if(record(2)||fake->sync_writes!=1)return 176;continue;}
    r=record(1,base);
    if(!r||get(r->payload,4,4)!=(mode==2?submission_skipped:static_cast<unsigned>(mode==1?MemoryStatus::limit:MemoryStatus::ok)))return 177;
    r=record(2,base);
    if(!r||get(r->payload,4,4)!=(mode?submission_skipped:0)||fake->sync_writes!=(mode==2?0:mode==1?2:3))return 178;
    if(!send(MemoryOp::free,words({h}))||!send(MemoryOp::close))return 179;
  }
  return 0;
}
