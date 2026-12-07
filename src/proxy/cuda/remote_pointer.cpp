// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/remote_pointer.hpp>
#include <rinfabric/collective.hpp>
#include <rinfabric/distributed_collective.hpp>
#include <utility>
#include <limits>
namespace rinfabric {
namespace {
constexpr bool is_narrow(unsigned format){return format>=1&&format<=4;}
constexpr bool is_integer(unsigned format){return format>=6&&format<=11;}
constexpr unsigned reduce_width(unsigned format){return is_integer(format)?(format<8?1u:format<10?4u:8u):format==5?8u:format>=3?1u:format?2u:4u;}
constexpr bool is_integer_average(unsigned format,unsigned op){return is_integer(format)&&op==4;}
constexpr std::size_t accum_bytes(unsigned format,std::size_t bytes,unsigned op=0){return is_integer_average(format,op)?bytes/reduce_width(format)*16:is_narrow(format)?bytes/reduce_width(format)*4:bytes;}
constexpr std::size_t partial_tile(unsigned format,unsigned op){return is_integer_average(format,op)?65536u*reduce_width(format):format>=3?distributed_fp8_partial_tile:distributed_narrow_partial_tile;}
constexpr IntegerAverage average_mode(unsigned format,unsigned phase){return static_cast<IntegerAverage>((format-6)*3+phase);}
MemoryReply add_native(RemoteMemory& memory,unsigned format,unsigned operation,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::size_t bytes,TcpDeadline d){
  if(is_integer(format))return memory.reduce_integer(static_cast<IntegerReduce>((format-6)*4+operation),dst,doff,src,soff,bytes,d);
  if(operation==1)return memory.reduce_arithmetic(format==5?NativeArithmetic::f64_product:NativeArithmetic::f32_product,dst,doff,src,soff,bytes,0,d);
  if(operation==2||operation==3)return memory.reduce_extrema(static_cast<NativeExtrema>((format==5?2u:0u)+(operation==3?1u:0u)),dst,doff,src,soff,bytes,d);
  return format==5?memory.reduce_add_f64(dst,doff,src,soff,bytes,d):memory.collective_add_f32(dst,doff,src,soff,bytes,d);
}
constexpr NarrowReduce reduce_mode(unsigned format,unsigned phase,unsigned operation=0){return static_cast<NarrowReduce>(phase==1&&operation==1?20+(format-1):phase==1&&(operation==2||operation==3)?12+(format-1)*2+(operation==3?1:0):(format-1)*3+phase);}
MemoryReply invalid(){return {IoStatus::ok,MemoryStatus::invalid};}
TransferResult invalid_transfer(){return {IoStatus::ok,MemoryStatus::invalid,0};}
}
RemotePointers::RemotePointers(std::unique_ptr<RemoteMemory> r,VirtualAddressSpace& s,std::uint64_t id):remote_(std::move(r)),space_(s),session_(id){
  if(!session_)remote_.reset();
}
RemotePointers::~RemotePointers(){invalidate();}
void RemotePointers::invalidate() noexcept{remote_.reset();space_.invalidate(session_);cycle_scratch_=0;cycle_scratch_bytes_=cycle_staged_bytes_=0;reduce_acc_=reduce_tmp_=0;reduce_capacity_=reduce_bytes_=ring_received_bytes_=0;reduce_narrow_format_=0;reduce_operation_=0;reduce_divisor_=0;reduce_wide_ready_=false;}
void RemotePointers::set_cancellation(std::shared_ptr<const IoCancellation> token)noexcept{
  if(remote_){if(!remote_->active()){invalidate();return;}remote_->set_cancellation(std::move(token));}
}
MemoryReply RemotePointers::reset_context(TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->reset_context(d);
  if(r.io!=IoStatus::ok)invalidate();
  else if(r.status==MemoryStatus::ok)space_.invalidate(session_);
  return r;
}
MemoryReply RemotePointers::memory_info(TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->memory_info(d);if(r.io!=IoStatus::ok)invalidate();return r;
}
PointerReply RemotePointers::allocate(std::uint64_t bytes,TcpDeadline d){
  if(!remote_||!bytes)return {IoStatus::ok,MemoryStatus::invalid};
  auto r=remote_->allocate(bytes,d);
  if(r.io!=IoStatus::ok){invalidate();return {r.io,r.status};}
  if(r.status!=MemoryStatus::ok)return {r.io,r.status};
  std::optional<std::uint64_t> ptr;
  try{ptr=space_.insert(session_,r.handle,bytes);}catch(...){invalidate();throw;}
  if(!ptr){
    auto cleanup=remote_->free(r.handle,d);
    if(cleanup.io!=IoStatus::ok||cleanup.status!=MemoryStatus::ok)invalidate();
    return {cleanup.io,MemoryStatus::limit};
  }
  return {IoStatus::ok,MemoryStatus::ok,*ptr};
}
MemoryReply RemotePointers::free(std::uint64_t ptr,TcpDeadline d){
  auto r=space_.allocation(session_,ptr);if(!remote_||!r)return invalid();
  auto reply=remote_->free(r->handle,d);
  if(reply.io!=IoStatus::ok)invalidate();
  else if(reply.status==MemoryStatus::ok)space_.erase(session_,ptr);
  return reply;
}
TransferResult RemotePointers::upload(std::uint64_t ptr,std::span<const std::uint8_t> b,TcpDeadline d){
  auto r=space_.resolve(session_,ptr,b.size());if(!remote_||!r)return invalid_transfer();
  auto reply=remote_->upload_all(r->handle,r->offset,b,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
TransferResult RemotePointers::download(std::uint64_t ptr,std::span<std::uint8_t> b,TcpDeadline d){
  auto r=space_.resolve(session_,ptr,b.size());if(!remote_||!r)return invalid_transfer();
  auto reply=remote_->download_all(r->handle,r->offset,b,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
namespace {
bool valid_resolved(const RemoteRange& r,std::uint64_t session,std::uint64_t extent,
    std::uint64_t off,std::size_t bytes)noexcept{
  return r.session==session&&r.handle&&r.offset<=r.size&&extent<=r.size-r.offset&&
    off<=extent&&bytes<=extent-off;
}
}
TransferResult RemotePointers::upload_resolved(const RemoteRange& r,std::uint64_t extent,
    std::uint64_t off,std::span<const std::uint8_t> b,TcpDeadline d){
  if(!active()||!valid_resolved(r,session_,extent,off,b.size()))return invalid_transfer();
  auto reply=remote_->upload_all(r.handle,r.offset+off,b,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
TransferResult RemotePointers::download_resolved(const RemoteRange& r,std::uint64_t extent,
    std::uint64_t off,std::span<std::uint8_t> b,TcpDeadline d){
  if(!active()||!valid_resolved(r,session_,extent,off,b.size()))return invalid_transfer();
  auto reply=remote_->download_all(r.handle,r.offset+off,b,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
TransferResult RemotePointers::transfer_strided_resolved(const RemoteRange& r,std::uint64_t extent,
    std::uint64_t off,std::uint64_t stride,std::size_t shard,std::span<const std::uint8_t> upload,
    std::span<std::uint8_t> download,TcpDeadline d){
  const auto total=download.empty()?upload.size():download.size();
  if(!active()||!shard||!total||total%shard||upload.empty()==download.empty()||
     stride<shard||off>extent||shard>extent-off||
     (total/shard-1)>(extent-off-shard)/stride||
     !valid_resolved(r,session_,extent,off,shard))return invalid_transfer();
  auto reply=remote_->transfer_strided(r.handle,r.offset+off,stride,shard,upload,download,d);
  if(reply.io!=IoStatus::ok||!remote_->active())invalidate();
  return reply;
}
MemoryReply RemotePointers::direct_directory(PeerDirectory& dir,unsigned& routes,TcpDeadline d){
  dir={};routes=0;if(!active()||!remote_->supports_peer_directory())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=remote_->peer_directory(dir,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return r;}
  if(r.status==MemoryStatus::ok)routes=(remote_->supports_peer_ipc_consent()?direct_ipc:0u)|
    (remote_->supports_peer_rdma()?direct_rdma:0u)|(remote_->supports_peer_gdr_aead()?direct_aead:0u)|
    (remote_->supports_peer_rdma_fragments()?direct_fragments:0u)|
    (remote_->supports_peer_reuse()&&remote_->supports_peer_recovery()?direct_reuse:0u)|
    (remote_->supports_peer_rdma_reuse()?direct_rdma_reuse:0u);
  return r;
}
MemoryReply RemotePointers::direct_channel(std::uint64_t peer,bool outgoing,bool reset,TcpDeadline d){
  if(!active()||!remote_->supports_peer_recovery())return invalid();
  auto r=reset?remote_->peer_channel_reset(peer,outgoing,d):remote_->peer_channel_probe(peer,outgoing,d);
  if(r.io!=IoStatus::ok||!remote_->active())invalidate();return r;
}
MemoryReply RemotePointers::direct_prepare(const RemoteRange& r,std::uint64_t extent,std::uint64_t off,std::size_t bytes,
    std::uint64_t source,unsigned routes,PeerTicket& ticket,TcpDeadline d,bool reuse){
  if(!active()||!valid_resolved(r,session_,extent,off,bytes))return invalid();
  auto reply=remote_->peer_prepare(r.handle,r.offset+off,bytes,ticket,d,source,reuse,
    routes&direct_ipc,routes&direct_rdma,reuse&&(routes&direct_rdma_reuse),false,false,routes&direct_aead,routes&direct_fragments);
  if(reply.io!=IoStatus::ok||!remote_->active())invalidate();return reply;
}
MemoryReply RemotePointers::direct_send(const RemoteRange& r,std::uint64_t extent,std::uint64_t off,std::size_t bytes,
    std::uint64_t destination,const PeerTicket& ticket,TcpDeadline d,bool reuse){
  if(!active()||!valid_resolved(r,session_,extent,off,bytes))return invalid();
  auto reply=remote_->peer_send(r.handle,r.offset+off,bytes,ticket,d,destination,reuse);
  if(reply.io!=IoStatus::ok||!remote_->active())invalidate();return reply;
}
MemoryReply RemotePointers::direct_receive(TcpDeadline d){
  if(!active())return invalid();auto r=remote_->peer_receive(d);
  if(r.io!=IoStatus::ok||!remote_->active())invalidate();return r;
}
MemoryReply RemotePointers::direct_cancel(TcpDeadline d){
  if(!active())return invalid();auto r=remote_->peer_cancel(d);
  if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||!remote_->active())invalidate();return r;
}
MemoryReply RemotePointers::reserve_cycle_scratch(std::size_t bytes,TcpDeadline d){
  if(!active()||cycle_scratch_||!bytes||bytes>peer_transfer_limit)return invalid();
  auto r=remote_->allocate(bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();if(r.io==IoStatus::ok)r.io=IoStatus::error;return r;}
  if(r.status==MemoryStatus::ok){
    if(!r.handle){invalidate();return {IoStatus::invalid_frame,MemoryStatus::invalid};}
    cycle_scratch_=r.handle;cycle_scratch_bytes_=bytes;
  }
  return r;
}
MemoryReply RemotePointers::stage_cycle_scratch(const RemoteRange& source,std::uint64_t extent,
    std::uint64_t off,std::size_t bytes,TcpDeadline d){
  if(!active()||!cycle_scratch_||!bytes||bytes>cycle_scratch_bytes_||
     !valid_resolved(source,session_,extent,off,bytes))return invalid();
  cycle_staged_bytes_=0;
  auto r=remote_->collective_copy(cycle_scratch_,0,source.handle,source.offset+off,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();if(r.io==IoStatus::ok)r.io=IoStatus::error;return r;}
  if(r.status!=MemoryStatus::ok)return r;
  // collective_copy may fall back to the original copy opcode. Require
  // positive completion even with a legacy memory server.
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();if(r.io==IoStatus::ok)r.io=IoStatus::error;return r;}
  if(r.status==MemoryStatus::ok)cycle_staged_bytes_=bytes;
  return r;
}
MemoryReply RemotePointers::send_cycle_scratch(std::size_t bytes,std::uint64_t destination,
    const PeerTicket& ticket,TcpDeadline d,bool reuse){
  if(!active()||!cycle_scratch_||!bytes||bytes!=cycle_staged_bytes_)return invalid();
  cycle_staged_bytes_=0;
  auto r=remote_->peer_send(cycle_scratch_,0,bytes,ticket,d,destination,reuse);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();if(r.io==IoStatus::ok)r.io=IoStatus::error;}
  return r;
}
MemoryReply RemotePointers::release_cycle_scratch(TcpDeadline d,bool completed) noexcept{
  if(!cycle_scratch_)return {IoStatus::ok,MemoryStatus::ok};
  if(!completed||!active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  try{
    auto r=remote_->free(cycle_scratch_,d);
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||!remote_->active()){
      const bool lost=!remote_->active();invalidate();if(lost&&r.io==IoStatus::ok)r.io=IoStatus::error;
    }
    else {cycle_scratch_=0;cycle_scratch_bytes_=cycle_staged_bytes_=0;}
    return r;
  }catch(...){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
}
MemoryReply RemotePointers::reserve_gpu_reduce(std::size_t bytes,TcpDeadline d,unsigned narrow_format,bool partial,unsigned operation,unsigned divisor){
  if(!active()||reduce_acc_||reduce_tmp_||narrow_format>11||(operation>4)||(operation==4?(!divisor||divisor>arithmetic_max_divisor):divisor!=0)||!bytes||bytes%reduce_width(narrow_format)||bytes>((narrow_format==3||narrow_format==4)?distributed_fp8_reduce_tile:distributed_gpu_reduce_tile))return invalid();
  if(is_integer_average(narrow_format,operation)&&bytes/reduce_width(narrow_format)>integer_average_max_elements)return invalid();
  if((narrow_format==3||narrow_format==4)&&!remote_->supports_fp8_reduce())return {IoStatus::ok,MemoryStatus::unavailable};
  if((operation==1||operation==4)&&is_narrow(narrow_format)&&!remote_->supports_narrow_arithmetic())return {IoStatus::ok,MemoryStatus::unavailable};
  if((operation==2||operation==3)&&is_narrow(narrow_format)&&!remote_->supports_narrow_extrema())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!is_integer(narrow_format)&&(operation==1||operation==4)){
    auto prepared=remote_->prepare_arithmetic(d);
    if(prepared.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
    if(prepared.status!=MemoryStatus::ok)return prepared;
  }
  auto r=is_integer_average(narrow_format,operation)?remote_->prepare_integer_average(d):is_integer(narrow_format)?remote_->prepare_integer_reduce(d):is_narrow(narrow_format)?remote_->prepare_narrow_reduce(d):operation==1?MemoryReply{IoStatus::ok,MemoryStatus::ok}:(operation==2||operation==3)?remote_->prepare_extrema(d):narrow_format==5?remote_->prepare_reduce_f64(d):remote_->prepare_reduce_f32(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  partial=partial&&(is_narrow(narrow_format)||(is_integer_average(narrow_format,operation)&&remote_->supports_integer_average_partial()));
  if(partial&&!is_integer_average(narrow_format,operation)){
    auto prepared=operation==1?remote_->prepare_arithmetic(d):(operation==2||operation==3)?remote_->prepare_extrema(d):remote_->prepare_reduce_f32(d);
    if(prepared.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
    if(prepared.status==MemoryStatus::unavailable)partial=false;
    else if(prepared.status!=MemoryStatus::ok)return prepared;
  }
  auto a=remote_->collective_acquire(accum_bytes(narrow_format,bytes,operation),d);
  if(a.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(a.status!=MemoryStatus::ok)return a;
  if(!a.handle){invalidate();return {IoStatus::invalid_frame,MemoryStatus::invalid};}
  reduce_acc_=a.handle;
  try{
    auto b=remote_->collective_acquire(partial?std::min<std::size_t>(accum_bytes(narrow_format,bytes,operation),distributed_gpu_reduce_tile):bytes,d);
    if(partial&&b.io==IoStatus::ok&&b.status==MemoryStatus::limit&&remote_->active()){
      partial=false;b=remote_->collective_acquire(bytes,d);
    }
    if(b.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
    if(b.status!=MemoryStatus::ok){
      auto cleanup=release_gpu_reduce(d,true);
      return cleanup.io==IoStatus::ok&&cleanup.status==MemoryStatus::ok?b:cleanup;
    }
    if(!b.handle||b.handle==reduce_acc_){invalidate();return {IoStatus::invalid_frame,MemoryStatus::invalid};}
    reduce_tmp_=b.handle;reduce_capacity_=bytes;reduce_narrow_format_=narrow_format;reduce_operation_=operation;reduce_divisor_=divisor;reduce_wide_ready_=partial;return b;
  }catch(...){invalidate();throw;}
}
MemoryReply RemotePointers::begin_gpu_reduce(const RemoteRange& source,std::uint64_t extent,
    std::uint64_t off,std::size_t bytes,TcpDeadline d){
  if(!active()||!reduce_acc_||!reduce_tmp_||!bytes||bytes%reduce_width(reduce_narrow_format_)||bytes>reduce_capacity_||
     !valid_resolved(source,session_,extent,off,bytes))return invalid();
  reduce_bytes_=0;
  auto r=is_integer_average(reduce_narrow_format_,reduce_operation_)?remote_->integer_average(average_mode(reduce_narrow_format_,0),reduce_acc_,0,source.handle,source.offset+off,bytes/reduce_width(reduce_narrow_format_),0,d):is_narrow(reduce_narrow_format_)?remote_->narrow_reduce(reduce_mode(reduce_narrow_format_,0),reduce_acc_,0,source.handle,source.offset+off,bytes/reduce_width(reduce_narrow_format_),d):
    remote_->collective_copy(reduce_acc_,0,source.handle,source.offset+off,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status==MemoryStatus::ok)reduce_bytes_=bytes;
  return r;
}
MemoryReply RemotePointers::add_gpu_reduce(std::span<const std::uint8_t> bytes,TcpDeadline d){
  if(!active()||!reduce_acc_||!reduce_tmp_||bytes.empty()||bytes.size()!=reduce_bytes_)return invalid();
  auto up=remote_->collective_upload_all(reduce_tmp_,0,bytes,d);
  if(up.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(up.status!=MemoryStatus::ok||up.completed!=bytes.size())return {IoStatus::error,MemoryStatus::driver_error};
  auto r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=is_integer_average(reduce_narrow_format_,reduce_operation_)?remote_->integer_average(average_mode(reduce_narrow_format_,1),reduce_acc_,0,reduce_tmp_,0,bytes.size()/reduce_width(reduce_narrow_format_),0,d):is_narrow(reduce_narrow_format_)?remote_->narrow_reduce(reduce_mode(reduce_narrow_format_,1,reduce_operation_),reduce_acc_,0,reduce_tmp_,0,bytes.size()/reduce_width(reduce_narrow_format_),d):
    add_native(*remote_,reduce_narrow_format_,reduce_operation_,reduce_acc_,0,reduce_tmp_,0,bytes.size(),d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  return r;
}
MemoryReply RemotePointers::read_gpu_reduce(std::span<std::uint8_t> bytes,TcpDeadline d){
  if(!active()||!reduce_acc_||bytes.empty()||bytes.size()!=reduce_bytes_)return invalid();
  if(reduce_operation_==4&&!is_integer(reduce_narrow_format_)){
    auto divided=remote_->reduce_arithmetic(reduce_narrow_format_==5?NativeArithmetic::f64_divide:NativeArithmetic::f32_divide,reduce_acc_,0,0,0,accum_bytes(reduce_narrow_format_,reduce_bytes_),reduce_divisor_,d);
    if(divided.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
    if(divided.status!=MemoryStatus::ok)return divided;
  }
  if(is_integer_average(reduce_narrow_format_,reduce_operation_)){
    auto converted=remote_->integer_average(average_mode(reduce_narrow_format_,2),reduce_tmp_,0,reduce_acc_,0,bytes.size()/reduce_width(reduce_narrow_format_),reduce_divisor_,d);
    if(converted.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
    if(converted.status!=MemoryStatus::ok)return converted;
  }else if(is_narrow(reduce_narrow_format_)){
    auto converted=remote_->narrow_reduce(reduce_mode(reduce_narrow_format_,2),reduce_tmp_,0,reduce_acc_,0,bytes.size()/reduce_width(reduce_narrow_format_),d);
    if(converted.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
    if(converted.status!=MemoryStatus::ok)return converted;
  }
  auto r=remote_->collective_download_all((is_narrow(reduce_narrow_format_)||is_integer_average(reduce_narrow_format_,reduce_operation_))?reduce_tmp_:reduce_acc_,0,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok||r.completed!=bytes.size())return {IoStatus::error,MemoryStatus::driver_error};
  reduce_bytes_=0;return {IoStatus::ok,MemoryStatus::ok};
}
MemoryReply RemotePointers::release_gpu_reduce(TcpDeadline d,bool completed) noexcept{
  if(!reduce_acc_&&!reduce_tmp_)return {IoStatus::ok,MemoryStatus::ok};
  if(!completed||!active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  try{
    for(auto h:{reduce_tmp_,reduce_acc_})if(h){
      auto r=remote_->collective_release(h,d);
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||!remote_->active()){
        invalidate();return {IoStatus::error,MemoryStatus::driver_error};
      }
    }
    reduce_acc_=reduce_tmp_=0;reduce_capacity_=reduce_bytes_=ring_received_bytes_=0;reduce_narrow_format_=0;reduce_operation_=0;reduce_divisor_=0;reduce_wide_ready_=false;
    return {IoStatus::ok,MemoryStatus::ok};
  }catch(...){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
}
MemoryReply RemotePointers::local_gpu_scatter(const RemoteRange& input,std::uint64_t extent,
    std::uint64_t off,std::size_t bytes,bool first,TcpDeadline d){
  if(first)return begin_gpu_reduce(input,extent,off,bytes,d);
  if(!active()||!reduce_acc_||!bytes||bytes!=reduce_bytes_||!valid_resolved(input,session_,extent,off,bytes))return invalid();
  auto r=is_integer_average(reduce_narrow_format_,reduce_operation_)?remote_->integer_average(average_mode(reduce_narrow_format_,1),reduce_acc_,0,input.handle,input.offset+off,bytes/reduce_width(reduce_narrow_format_),0,d):is_narrow(reduce_narrow_format_)?remote_->narrow_reduce(reduce_mode(reduce_narrow_format_,1,reduce_operation_),reduce_acc_,0,input.handle,input.offset+off,bytes/reduce_width(reduce_narrow_format_),d):
    add_native(*remote_,reduce_narrow_format_,reduce_operation_,reduce_acc_,0,input.handle,input.offset+off,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  return r;
}
MemoryReply RemotePointers::prepare_gpu_scatter(std::size_t bytes,std::uint64_t source,unsigned routes,PeerTicket& ticket,TcpDeadline d,bool reuse){
  if(!active()||!reduce_acc_||!reduce_tmp_||!bytes||bytes%reduce_width(reduce_narrow_format_)||bytes>reduce_capacity_||(routes&~(reuse?direct_mask:direct_legacy_mask)))return invalid();
  auto r=remote_->peer_prepare(reduce_tmp_,0,bytes,ticket,d,source,reuse,
    routes&direct_ipc,routes&direct_rdma,reuse&&(routes&direct_rdma_reuse),false,false,routes&direct_aead,routes&direct_fragments);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  return r;
}
MemoryReply RemotePointers::receive_gpu_scatter(std::size_t bytes,bool first,TcpDeadline d){
  if(!active()||!reduce_acc_||!reduce_tmp_||!bytes||bytes%reduce_width(reduce_narrow_format_)||bytes>reduce_capacity_||(!first&&bytes!=reduce_bytes_))return invalid();
  auto r=remote_->peer_receive(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  if(is_integer_average(reduce_narrow_format_,reduce_operation_)){
    r=remote_->integer_average(average_mode(reduce_narrow_format_,first?0:1),reduce_acc_,0,reduce_tmp_,0,bytes/reduce_width(reduce_narrow_format_),0,d);
  }else if(is_narrow(reduce_narrow_format_)){
    const auto mode=reduce_mode(reduce_narrow_format_,first?0:1,reduce_operation_);
    r=remote_->narrow_reduce(mode,reduce_acc_,0,reduce_tmp_,0,bytes/reduce_width(reduce_narrow_format_),d);
  }else r=first?remote_->collective_copy(reduce_acc_,0,reduce_tmp_,0,bytes,d):
    add_native(*remote_,reduce_narrow_format_,reduce_operation_,reduce_acc_,0,reduce_tmp_,0,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status==MemoryStatus::ok)reduce_bytes_=bytes;
  return r;
}
MemoryReply RemotePointers::prepare_gpu_partial(std::size_t bytes,std::uint64_t source,unsigned routes,PeerTicket& ticket,TcpDeadline d,bool reuse){
  if(!active()||!reduce_wide_ready_||!reduce_acc_||!reduce_tmp_||!bytes||bytes%reduce_width(reduce_narrow_format_)||
     bytes>reduce_capacity_||bytes>partial_tile(reduce_narrow_format_,reduce_operation_)||(routes&~(reuse?direct_mask:direct_legacy_mask)))return invalid();
  auto r=remote_->peer_prepare(reduce_tmp_,0,accum_bytes(reduce_narrow_format_,bytes,reduce_operation_),ticket,d,source,reuse,
    routes&direct_ipc,routes&direct_rdma,reuse&&(routes&direct_rdma_reuse),false,false,routes&direct_aead,routes&direct_fragments);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  return r;
}
MemoryReply RemotePointers::receive_gpu_partial(std::size_t bytes,TcpDeadline d){
  if(!active()||!reduce_wide_ready_||!reduce_acc_||!reduce_tmp_||!bytes||bytes%reduce_width(reduce_narrow_format_)||
     bytes>partial_tile(reduce_narrow_format_,reduce_operation_)||bytes!=reduce_bytes_)return invalid();
  auto r=remote_->peer_receive(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=is_integer_average(reduce_narrow_format_,reduce_operation_)?remote_->integer_average(IntegerAverage::merge,reduce_acc_,0,reduce_tmp_,0,bytes/reduce_width(reduce_narrow_format_),0,d):add_native(*remote_,0,reduce_operation_,reduce_acc_,0,reduce_tmp_,0,accum_bytes(reduce_narrow_format_,bytes),d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  return r;
}
MemoryReply RemotePointers::send_gpu_ring(std::size_t bytes,std::uint64_t peer,const PeerTicket& ticket,TcpDeadline d,bool reuse){
  if(!active()||!reduce_acc_||!bytes||bytes!=reduce_bytes_||
     ((is_narrow(reduce_narrow_format_)||is_integer_average(reduce_narrow_format_,reduce_operation_))&&(!reduce_wide_ready_||bytes%reduce_width(reduce_narrow_format_)||bytes>partial_tile(reduce_narrow_format_,reduce_operation_))))return invalid();
  auto r=remote_->peer_send(reduce_acc_,0,accum_bytes(reduce_narrow_format_,bytes,reduce_operation_),ticket,d,peer,reuse);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  return r;
}
MemoryReply RemotePointers::receive_gpu_ring(const RemoteRange& input,std::uint64_t extent,
    std::uint64_t off,std::size_t bytes,TcpDeadline d){
  if(!active()||!reduce_tmp_||!bytes||bytes%reduce_width(reduce_narrow_format_)||bytes>reduce_capacity_||ring_received_bytes_||
     ((is_narrow(reduce_narrow_format_)||is_integer_average(reduce_narrow_format_,reduce_operation_))&&(!reduce_wide_ready_||bytes>partial_tile(reduce_narrow_format_,reduce_operation_)))||
     !valid_resolved(input,session_,extent,off,bytes))return invalid();
  auto r=remote_->peer_receive(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=is_integer_average(reduce_narrow_format_,reduce_operation_)?remote_->integer_average(average_mode(reduce_narrow_format_,1),reduce_tmp_,0,input.handle,input.offset+off,bytes/reduce_width(reduce_narrow_format_),0,d):is_narrow(reduce_narrow_format_)?remote_->narrow_reduce(reduce_mode(reduce_narrow_format_,1,reduce_operation_),reduce_tmp_,0,input.handle,input.offset+off,bytes/reduce_width(reduce_narrow_format_),d):
    add_native(*remote_,reduce_narrow_format_,reduce_operation_,reduce_tmp_,0,input.handle,input.offset+off,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status==MemoryStatus::ok)ring_received_bytes_=bytes;
  return r;
}
bool RemotePointers::advance_gpu_ring(std::size_t bytes) noexcept{
  if(!active()||!reduce_acc_||!reduce_tmp_||bytes!=ring_received_bytes_)return false;
  std::swap(reduce_acc_,reduce_tmp_);reduce_bytes_=bytes;ring_received_bytes_=0;return true;
}
MemoryReply RemotePointers::commit_gpu_scatter(const RemoteRange& output,std::uint64_t extent,
    std::uint64_t off,std::size_t bytes,TcpDeadline d){
  if(!active()||!reduce_acc_||!bytes||bytes!=reduce_bytes_||!valid_resolved(output,session_,extent,off,bytes))return invalid();
  if(reduce_operation_==4&&!is_integer(reduce_narrow_format_)){
    auto divided=remote_->reduce_arithmetic(reduce_narrow_format_==5?NativeArithmetic::f64_divide:NativeArithmetic::f32_divide,reduce_acc_,0,0,0,accum_bytes(reduce_narrow_format_,reduce_bytes_),reduce_divisor_,d);
    if(divided.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
    if(divided.status!=MemoryStatus::ok)return divided;
  }
  auto r=is_integer_average(reduce_narrow_format_,reduce_operation_)?remote_->integer_average(average_mode(reduce_narrow_format_,2),output.handle,output.offset+off,reduce_acc_,0,bytes/reduce_width(reduce_narrow_format_),reduce_divisor_,d):is_narrow(reduce_narrow_format_)?remote_->narrow_reduce(reduce_mode(reduce_narrow_format_,2),output.handle,output.offset+off,reduce_acc_,0,bytes/reduce_width(reduce_narrow_format_),d):
    remote_->collective_copy(output.handle,output.offset+off,reduce_acc_,0,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status==MemoryStatus::ok)reduce_bytes_=0;
  return r;
}
MemoryReply RemotePointers::direct_local_copy(const RemoteRange& dst,std::uint64_t dst_extent,std::uint64_t dst_off,
    const RemoteRange& src,std::uint64_t src_extent,std::uint64_t src_off,std::size_t bytes,TcpDeadline d){
  if(!active()||!bytes||!valid_resolved(dst,session_,dst_extent,dst_off,bytes)||
     !valid_resolved(src,session_,src_extent,src_off,bytes))return invalid();
  const auto a=dst.offset+dst_off,b=src.offset+src_off;
  if(dst.handle==src.handle){
    if(a==b)return {IoStatus::ok,MemoryStatus::ok};
    if((a>b?a-b:b-a)<bytes)return invalid();
  }
  auto r=remote_->collective_copy(dst.handle,a,src.handle,b,bytes,d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  if(r.status!=MemoryStatus::ok)return r;
  r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok||!remote_->active()){invalidate();return {IoStatus::error,MemoryStatus::driver_error};}
  return r;
}
MemoryReply RemotePointers::copy(std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,TcpDeadline d){
  auto a=space_.resolve(session_,dst,bytes),b=space_.resolve(session_,src,bytes);
  if(!remote_||!a||!b)return invalid();
  auto reply=remote_->copy(a->handle,a->offset,b->handle,b->offset,bytes,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
TransferResult RemotePointers::copy_from(RemotePointers& source,std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,TcpDeadline d){
  if(this==&source||!remote_||!source.remote_||!bytes)return invalid_transfer();
  auto a=space_.resolve(session_,dst,bytes),b=source.space_.resolve(source.session_,src,bytes);
  if(!a||!b)return invalid_transfer();
  auto r=Collective{}.copy_between({source.remote_.get(),b->handle,b->offset,bytes},
                                    {remote_.get(),a->handle,a->offset,bytes},d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error||r.write_uncertain){
    // Either control session may have disconnected or have ambiguous
    // state. Invalidate both namespaces rather than retain stale tokens.
    invalidate();source.invalidate();
  }
  return {r.io,r.status,r.common_prefix};
}
CollectiveResult RemotePointers::collective(CollectiveOp op,std::span<const CollectiveRank> ranks,std::uint64_t bytes,std::size_t root,TcpDeadline d){
  const auto n=ranks.size();
  if(!n||n>collective_rank_limit||!bytes||root>=n||bytes>std::numeric_limits<std::uint64_t>::max()/n)return {};
  if(op!=CollectiveOp::broadcast&&op!=CollectiveOp::allgather&&op!=CollectiveOp::allreduce_f32&&op!=CollectiveOp::reduce_scatter_f32)return {};
  std::array<TensorView,collective_rank_limit> in{},out{};
  for(std::size_t i=0;i<n;++i){
    const auto& rank=ranks[i];auto* p=rank.owner;
    if(!p||!p->remote_)return {};
    for(std::size_t j=0;j<i;++j)if(ranks[j].owner==p)return {};
    const auto send_bytes=op==CollectiveOp::reduce_scatter_f32?bytes*n:bytes;
    const auto recv_bytes=op==CollectiveOp::allgather?bytes*n:bytes;
    auto dst=p->space_.resolve(p->session_,rank.recv,recv_bytes);
    if(!dst)return {};
    out[i]={p->remote_.get(),dst->handle,dst->offset,recv_bytes};
    if(op==CollectiveOp::broadcast){
      if(i==root&&rank.send!=rank.recv)return {}; // V1 in-place root only
      in[i]=out[i];continue;
    }
    auto src=p->space_.resolve(p->session_,rank.send,send_bytes);
    if(!src)return {};
    in[i]={p->remote_.get(),src->handle,src->offset,send_bytes};
  }
  auto input=std::span(in).first(n),output=std::span(out).first(n);
  Collective coordinator;
  CollectiveResult result{};
  switch(op){
    case CollectiveOp::broadcast:result=coordinator.broadcast(input,root,d);break;
    case CollectiveOp::allgather:result=coordinator.allgather(input,output,d);break;
    case CollectiveOp::allreduce_f32:result=coordinator.allreduce_sum_f32(input,output,d);break;
    case CollectiveOp::reduce_scatter_f32:result=coordinator.reduce_scatter_sum_f32(input,output,d);break;
  }
  // After execution has started, even an acknowledged failure may
  // leave partial output or an outstanding peer receipt. Retire all
  // namespaces rather than allowing a caller to replay with stale tokens.
  if(result.io!=IoStatus::ok||(result.status!=MemoryStatus::ok&&result.phase!=CollectivePhase::validation)||result.write_uncertain)
    for(const auto& rank:ranks)rank.owner->invalidate();
  return result;
}
MemoryReply RemotePointers::transfer_credits(TransferCredits& out,TcpDeadline d){
  if(!remote_){out={};return invalid();}
  auto reply=remote_->transfer_credits(out,d);if(reply.io!=IoStatus::ok)invalidate();return reply;
}
MemoryReply RemotePointers::query_transfer(std::uint64_t receipt,TcpDeadline d){
  if(!remote_)return invalid();
  auto reply=remote_->query_transfer(receipt,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
MemoryReply RemotePointers::query_transfers(std::span<const std::uint64_t> ids,std::span<MemoryStatus> out,TcpDeadline d){
  if(!remote_){std::fill(out.begin(),out.end(),MemoryStatus::invalid);return invalid();}
  auto r=remote_->query_transfers(ids,out,d);
  if(r.io!=IoStatus::ok)invalidate();return r;
}
MemoryReply RemotePointers::reserve_staging(bool download,std::uint64_t count,TcpDeadline d){
  if(!remote_)return invalid();
  auto reply=remote_->reserve_staging(download,count,d);
  if(reply.io!=IoStatus::ok)invalidate();
  return reply;
}
MemoryReply RemotePointers::download_async(std::uint64_t src,std::uint64_t bytes,std::uint64_t stream,TcpDeadline d){
  auto a=space_.resolve(session_,src,bytes);
  if(!remote_||!a)return invalid();
  auto reply=remote_->download_async(a->handle,a->offset,bytes,stream,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
TransferResult RemotePointers::collect_download_batch(std::span<const DownloadRequest> requests,std::span<std::uint8_t> scratch,TcpDeadline d){
  if(!remote_)return {IoStatus::error,MemoryStatus::unavailable,0};
  auto result=remote_->collect_download_batch(requests,scratch,d);
  if(result.io!=IoStatus::ok)invalidate();
  return result;
}
MemoryReply RemotePointers::collect_download(std::uint64_t ticket,std::uint64_t bytes,TcpDeadline d){
  if(!remote_)return invalid();
  auto reply=remote_->collect_download(ticket,bytes,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
TransferResult RemotePointers::upload_async_all(std::uint64_t dst,std::span<const std::uint8_t> data,std::uint64_t stream,TcpDeadline d,std::span<std::uint64_t> receipts){
  auto a=space_.resolve(session_,dst,data.size());
  if(!remote_||!a)return {IoStatus::ok,MemoryStatus::invalid,0};
  auto result=remote_->upload_async_all(a->handle,a->offset,data,stream,d,receipts);
  if(result.io!=IoStatus::ok)invalidate();return result;
}
MemoryReply RemotePointers::upload_async(std::uint64_t dst,std::span<const std::uint8_t> data,std::uint64_t stream,TcpDeadline d){
  auto a=space_.resolve(session_,dst,data.size());
  if(!remote_||!a)return invalid();
  auto reply=remote_->upload_async(a->handle,a->offset,data,stream,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
MemoryReply RemotePointers::submit_batch(std::span<const SubmissionCommand> commands,std::span<SubmissionResult> results,TcpDeadline d){
  if(!remote_)return invalid();
  auto reply=remote_->submit_batch(commands,results,d);
  if(reply.io!=IoStatus::ok)invalidate();
  return reply;
}
MemoryReply RemotePointers::copy_async(std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,std::uint64_t stream,TcpDeadline d){
  auto a=space_.resolve(session_,dst,bytes),b=space_.resolve(session_,src,bytes);
  if(!remote_||!a||!b)return invalid();
  auto reply=remote_->copy_async(a->handle,a->offset,b->handle,b->offset,bytes,stream,d);
  if(reply.io!=IoStatus::ok)invalidate();return reply;
}
std::optional<KernelArg> RemotePointers::buffer_arg(std::uint64_t ptr) const{
  auto r=space_.resolve(session_,ptr,1);if(!remote_||!r)return {};
  return KernelArg{ArgKind::buffer,r->handle,r->offset};
}
MemoryReply RemotePointers::close(TcpDeadline d){
  if(!remote_)return invalid();
  auto reply=remote_->close(d);invalidate();return reply;
}
MemoryReply RemotePointers::stream_create(TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->stream_create(d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::stream_destroy(std::uint64_t a,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->stream_destroy(a,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::stream_sync(std::uint64_t a,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->stream_sync(a,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::stream_query(std::uint64_t a,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->stream_query(a,d);if(r.io!=IoStatus::ok)invalidate();return r;
}
MemoryReply RemotePointers::event_query(std::uint64_t a,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->event_query(a,d);if(r.io!=IoStatus::ok)invalidate();return r;
}
MemoryReply RemotePointers::event_create(TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->event_create(d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::event_destroy(std::uint64_t a,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->event_destroy(a,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::event_sync(std::uint64_t a,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->event_sync(a,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::event_record(std::uint64_t a,std::uint64_t b,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->event_record(a,b,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::stream_wait_event(std::uint64_t a,std::uint64_t b,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->stream_wait_event(a,b,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::context_sync(TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->context_sync(d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::load_image(ImageKind kind,std::span<const std::uint8_t> image,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->load_image(kind,image,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::load_ptx(std::string_view text,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->load_ptx(text,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::unload_module(std::uint64_t m,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->unload_module(m,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::get_function(std::uint64_t m,std::string_view name,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->get_function(m,name,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::parameter_info(std::uint64_t fn,std::uint64_t index,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->parameter_info(fn,index,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::release_function(std::uint64_t fn,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->release_function(fn,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
MemoryReply RemotePointers::launch(std::uint64_t fn,std::uint64_t stream,LaunchShape shape,std::span<const KernelArg> args,TcpDeadline d){
  if(!remote_)return invalid();
  auto r=remote_->launch(fn,stream,shape,args,d);
  if(r.io!=IoStatus::ok)invalidate();
  return r;
}
}
