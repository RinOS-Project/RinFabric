// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "memory_wire.hpp"
#include <utility>
namespace rinfabric {
using namespace memory_wire;
MemoryDispatcher::MemoryDispatcher(Capabilities c,MemoryFactory f,std::uint64_t b,std::size_t n):caps_(c),factory_(std::move(f)),bytes_(b),objects_(n){}
std::optional<Frame> MemoryDispatcher::dispatch(const Frame& f){
  const auto& b=f.payload;const auto id=f.header.request_id;
  if(closed_||!enabled(caps_)||id<=last_id_||f.header.payload_size!=b.size()||b.size()>caps_.frame_limit)return {};
  auto op=static_cast<MemoryOp>(f.header.opcode);
  if(f.header.opcode>=40 && !(caps_.features&feature_sync))return {};
  switch(op){
    case MemoryOp::open:if(b.size()!=4)return {};break;
    case MemoryOp::allocate:case MemoryOp::free:if(b.size()!=8)return {};break;
    case MemoryOp::upload:if(b.size()<16)return {};break;
    case MemoryOp::download:if(b.size()!=24||get(b,16)>caps_.frame_limit-4)return {};break;
    case MemoryOp::copy:if(b.size()!=40)return {};break;
    case MemoryOp::close:case MemoryOp::stream_create:case MemoryOp::event_create:case MemoryOp::context_sync:if(!b.empty())return {};break;
    case MemoryOp::stream_destroy:case MemoryOp::stream_sync:case MemoryOp::event_destroy:case MemoryOp::event_sync:if(b.size()!=8)return {};break;
    case MemoryOp::event_record:case MemoryOp::stream_wait_event:if(b.size()!=16)return {};break;
    default:return {};
  }
  last_id_=id;
  if(op==MemoryOp::open){
    if(session_)return reply(id,MemoryStatus::invalid);
    MemoryStatus status=MemoryStatus::unavailable;
    auto backend=factory_?factory_(static_cast<std::uint32_t>(get(b,0,4)),status):nullptr;
    if(!backend)return reply(id,status==MemoryStatus::ok?MemoryStatus::driver_error:status);
    if(status!=MemoryStatus::ok)return reply(id,status);
    session_=std::make_unique<MemorySession>(std::move(backend),bytes_,objects_);
    return reply(id,MemoryStatus::ok);
  }
  if(!session_)return reply(id,MemoryStatus::invalid);
  switch(op){
    case MemoryOp::allocate:{
      auto a=session_->allocate(get(b,0));return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::free:return reply(id,session_->free(get(b,0)));
    case MemoryOp::upload:return reply(id,session_->upload(get(b,0),get(b,8),std::span<const std::uint8_t>(b).subspan(16)));
    case MemoryOp::download:{
      std::vector<std::uint8_t> data(static_cast<std::size_t>(get(b,16)));
      auto status=session_->download(get(b,0),get(b,8),data);return reply(id,status,std::move(data));
    }
    case MemoryOp::copy:return reply(id,session_->copy(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32)));
    case MemoryOp::stream_create:case MemoryOp::event_create:{
      auto a=session_->create_sync(op==MemoryOp::stream_create?SyncKind::stream:SyncKind::event);
      return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::stream_destroy:return reply(id,session_->destroy_sync(SyncKind::stream,get(b,0)));
    case MemoryOp::event_destroy:return reply(id,session_->destroy_sync(SyncKind::event,get(b,0)));
    case MemoryOp::stream_sync:return reply(id,session_->synchronize(SyncKind::stream,get(b,0)));
    case MemoryOp::event_sync:return reply(id,session_->synchronize(SyncKind::event,get(b,0)));
    case MemoryOp::event_record:return reply(id,session_->record(get(b,0),get(b,8)));
    case MemoryOp::stream_wait_event:return reply(id,session_->wait_event(get(b,0),get(b,8)));
    case MemoryOp::context_sync:return reply(id,session_->synchronize_context());
    case MemoryOp::close:session_.reset();closed_=true;return reply(id,MemoryStatus::ok);
    default:return {};
  }
}
}
