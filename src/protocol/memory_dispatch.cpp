// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "memory_wire.hpp"
#include <utility>
#include <limits>
namespace rinfabric {
using namespace memory_wire;
MemoryDispatcher::MemoryDispatcher(Capabilities c,MemoryFactory f,std::uint64_t b,std::size_t n,DeviceBackend* devices,std::unique_ptr<PeerTransfer> peer):devices_(devices),caps_(c),factory_(std::move(f)),bytes_(b),objects_(n),peer_(std::move(peer)){}
std::optional<Frame> MemoryDispatcher::dispatch_upload_window(const Frame& f){
  const auto& b=f.payload;const auto id=f.header.request_id;
  const auto chunk=upload_window_chunk(caps_.frame_limit);
  const bool scoped=f.header.opcode==static_cast<std::uint32_t>(MemoryOp::collective_upload_window);
  if((scoped&&!collective_host_window_enabled(caps_))||!(caps_.features&feature_write_pipeline)||!session_||!chunk||b.size()<=upload_window_header)return {};
  const auto h=get(b,0),offset=get(b,8),count=get(b,16,4),index=get(b,20,4),total=get(b,24);
  const auto bytes=b.size()-upload_window_header;
  if(!h||!total||total>upload_window_limit*chunk||!count||count>upload_window_limit||
     count!=total/chunk+bool(total%chunk)||index>=count)return {};
  auto& w=upload_window_;
  if(!w.count){
    if(index||total>std::numeric_limits<std::uint64_t>::max()-offset||
       count-1>std::numeric_limits<std::uint32_t>::max()-id)return {};
  }else if(id!=last_id_+1||h!=w.handle||count!=w.count||total!=w.total||
            index!=w.index||offset!=w.base+w.advanced||scoped!=w.scoped)return {};
  const auto advanced=w.count?w.advanced:0;
  if(bytes!=std::min<std::uint64_t>(chunk,total-advanced))return {};
  // Allocate the response before any write; its outer status is always OK
  // for a structurally valid record, with a separate execution status.
  Frame response{{memory_reply_opcode,id,8},std::vector<std::uint8_t>(8)};
  if(!w.count)w={h,offset,total,0,static_cast<std::uint32_t>(count),0,false,scoped};
  std::uint32_t status=submission_skipped;
  if(!w.stopped){
    // First record checks the entire logical window's allocation range.
    auto rc=w.index==0&&!session_->valid_transfer_range(h,w.base,w.total)?MemoryStatus::invalid:
      (scoped?session_->collective_upload(h,offset,std::span<const std::uint8_t>(b).subspan(upload_window_header)):
       session_->upload(h,offset,std::span<const std::uint8_t>(b).subspan(upload_window_header)));
    if(rc>MemoryStatus::limit)rc=MemoryStatus::driver_error;
    status=static_cast<std::uint32_t>(rc);w.stopped=rc!=MemoryStatus::ok;
  }
  for(unsigned j=0;j<4;++j)response.payload[4+j]=static_cast<std::uint8_t>(status>>(24-8*j));
  last_id_=id;w.advanced+=bytes;++w.index;
  if(w.index==w.count)w={};
  return response;
}
std::optional<Frame> MemoryDispatcher::dispatch_copy_window(const Frame& f){
  const auto& b=f.payload;const auto id=f.header.request_id;
  const bool mixed=f.header.opcode==static_cast<std::uint32_t>(MemoryOp::command_window);
  if(!(mixed?command_window_enabled(caps_):copy_window_enabled(caps_))||!session_||
     (mixed?b.size()<command_window_header+48:b.size()!=copy_window_request_bytes)||
     caps_.frame_limit<copy_window_reply_bytes)return {};
  const auto count=get(b,0,4),index=get(b,4,4);
  auto& w=copy_window_;
  if(!count||count>copy_window_limit||index>=count)return {};
  if(!w.count){
    if(index||count-1>std::numeric_limits<std::uint32_t>::max()-id)return {};
  }else if(id!=last_id_+1||count!=w.count||index!=w.index||mixed!=w.mixed)return {};
  SubmissionCommand cmd{};
  cmd.op=mixed?static_cast<MemoryOp>(get(b,8,4)):MemoryOp::copy_async;
  const auto pos=mixed?command_window_header:std::size_t{8};
  const auto size=b.size()-pos;
  if(mixed&&cmd.op==MemoryOp::kernel_launch){
    const auto n=get(b,pos+44,4);
    if(n>max_kernel_args||size!=48+20*n)return {};
    cmd.words[0]=get(b,pos);cmd.words[1]=get(b,pos+8);
    for(unsigned i=0;i<3;++i){
      cmd.shape.grid[i]=static_cast<std::uint32_t>(get(b,pos+16+4*i,4));
      cmd.shape.block[i]=static_cast<std::uint32_t>(get(b,pos+28+4*i,4));
    }
    cmd.shape.shared_bytes=static_cast<std::uint32_t>(get(b,pos+40,4));cmd.arg_count=static_cast<std::size_t>(n);
    for(std::size_t i=0;i<n;++i){auto at=pos+48+20*i;cmd.args[i]={static_cast<ArgKind>(get(b,at,4)),get(b,at+4),get(b,at+12)};}
  }else{
    if(size!=48)return {};
    for(std::size_t i=0;i<cmd.words.size();++i)cmd.words[i]=get(b,pos+8*i);
  }
  if(!command_window_valid(cmd,caps_.features))return {};
  // Reserve response bytes before attempting any mutation.
  Frame response{{memory_reply_opcode,id,copy_window_reply_bytes},std::vector<std::uint8_t>(copy_window_reply_bytes)};
  if(!w.count)w={static_cast<std::uint32_t>(count),0,0,false,mixed};
  std::uint32_t status=submission_skipped;std::uint64_t receipt=0;
  if(!w.stopped){
    const auto& a=cmd.words;
    MemoryStatus rc=MemoryStatus::driver_error;
    switch(cmd.op){
      case MemoryOp::copy_async:rc=session_->copy_async(a[0],a[1],a[2],a[3],a[4],a[5],&receipt);break;
      case MemoryOp::event_record:rc=session_->record(a[0],a[1]);break;
      case MemoryOp::stream_wait_event:rc=session_->wait_event(a[0],a[1]);break;
      case MemoryOp::kernel_launch:rc=session_->launch(a[0],a[1],cmd.shape,std::span(cmd.args).first(cmd.arg_count));break;
      default:return {};
    }
    if(rc>MemoryStatus::limit)rc=MemoryStatus::driver_error;
    if(rc==MemoryStatus::ok&&(bool(receipt)!=cmd.needs_receipt()||(receipt&&receipt<=w.last_receipt)))return {};
    if(rc!=MemoryStatus::ok){receipt=0;w.stopped=true;}
    if(receipt)w.last_receipt=receipt;
    status=static_cast<std::uint32_t>(rc);
  }
  for(unsigned j=0;j<4;++j)response.payload[4+j]=static_cast<std::uint8_t>(status>>(24-8*j));
  for(unsigned j=0;j<8;++j)response.payload[8+j]=static_cast<std::uint8_t>(receipt>>(56-8*j));
  last_id_=id;if(++w.index==w.count)w={};
  return response;
}
std::optional<Frame> MemoryDispatcher::dispatch_bulk_window(const Frame& f){
  const auto& b=f.payload;const auto id=f.header.request_id;
  if(!bulk_window_enabled(caps_)||!session_||b.size()<bulk_window_header)return {};
  const auto count=get(b,0,4),index=get(b,4,4);
  const auto op=static_cast<MemoryOp>(get(b,8,4));
  const bool download=op==MemoryOp::download;
  const auto h=get(b,12),offset=get(b,20),n=get(b,28);
  if((!download&&op!=MemoryOp::upload)||!count||count>bulk_window_limit||index>=count||
     !h||!n||n>read_pipeline_chunk||n>std::numeric_limits<std::uint64_t>::max()-offset||
     b.size()!=bulk_window_header+(download?0:n))return {};
  const auto reply_size=bulk_window_reply_header+(download?static_cast<std::size_t>(n):0);
  if(reply_size>caps_.frame_limit)return {};
  auto& w=bulk_window_;
  if(!w.count){
    if(index||count-1>std::numeric_limits<std::uint32_t>::max()-id)return {};
  }else if(count!=w.count||index!=w.index||id!=last_id_+1)return {};
  const auto tx=header_size+b.size(),rx=header_size+reply_size;
  if(tx>bulk_window_budget-w.tx||rx>bulk_window_budget-w.rx)return {};
  // Allocate the exact response before executing the operation. Failed
  // downloads are scrubbed, including a backend's partially written data.
  Frame response{{memory_reply_opcode,id,static_cast<std::uint32_t>(reply_size)},std::vector<std::uint8_t>(reply_size)};
  if(!w.count)w.count=static_cast<std::uint32_t>(count);
  w.tx+=tx;w.rx+=rx;
  std::uint32_t status=submission_skipped;
  auto output=std::span(response.payload).subspan(bulk_window_reply_header);
  if(!w.stopped){
    auto rc=download?session_->download(h,offset,output):
      session_->upload(h,offset,std::span<const std::uint8_t>(b).subspan(bulk_window_header));
    if(rc>MemoryStatus::limit)rc=MemoryStatus::driver_error;
    if(rc!=MemoryStatus::ok){w.stopped=true;std::fill(output.begin(),output.end(),0);}
    status=static_cast<std::uint32_t>(rc);
  }
  for(unsigned j=0;j<4;++j)response.payload[4+j]=static_cast<std::uint8_t>(status>>(24-8*j));
  last_id_=id;if(++w.index==w.count)w={};
  return response;
}
IoStatus MemoryDispatcher::execute_read_group(const Frame& f,const std::function<bool(Frame&&)>& emit){
  if(peer_&&peer_->pending())return IoStatus::invalid_frame;
  const auto& b=f.payload;const auto first=f.header.request_id;
  const bool streaming=f.header.opcode==static_cast<std::uint32_t>(MemoryOp::read_stream_window);
  if(!emit)return IoStatus::invalid_frame;
  if(closed_||!session_||!enabled(caps_)||!read_response_window_enabled(caps_)||
     upload_window_.count||copy_window_.count||bulk_window_.count||first<=last_id_||
     (streaming?!read_stream_window_enabled(caps_):f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::read_response_window))||
     f.header.payload_size!=b.size()||b.size()>caps_.frame_limit||
     b.size()<read_response_window_header)return IoStatus::invalid_frame;
  const auto op=static_cast<MemoryOp>(get(b,0,4));
  const auto count=get(b,4,4);
  const bool query=op==MemoryOp::transfer_query;
  const std::size_t record=query?8:24;
  const auto required=query?query_pipeline_features:feature_memory|feature_read_pipeline;
  const bool scoped=op==MemoryOp::collective_download;
  if((scoped&&!collective_host_window_enabled(caps_))||(!query&&!scoped&&op!=MemoryOp::download)||(caps_.features&required)!=required||
     !count||count>query_pipeline_window||count-1>std::numeric_limits<std::uint32_t>::max()-first||
     b.size()!=read_response_window_header+count*record||
     count*(header_size+record)>read_scheduler_request_budget)return IoStatus::invalid_frame;
  // Admit every record and its worst-case response before any backend
  // operation. No destructive collection, mutation or lifecycle opcode.
  std::size_t reply_budget=0;
  for(std::size_t i=0;i<count;++i){
    const auto pos=read_response_window_header+i*record;
    if(!get(b,pos))return IoStatus::invalid_frame;
    const auto n=query?0:get(b,pos+16);
    if(!query&&(!n||n>read_pipeline_chunk||n>caps_.frame_limit-4||
       n>std::numeric_limits<std::uint64_t>::max()-get(b,pos+8)))return IoStatus::invalid_frame;
    const auto charge=header_size+4+static_cast<std::size_t>(n);
    if(charge>read_scheduler_reply_budget-reply_budget)return IoStatus::invalid_frame;
    reply_budget+=charge;
  }
  // Query may retire receipts, and synchronous reads may synchronize
  // dependencies. Keep exact logical order and the CUDA owner thread.
  bool stopped=false;
  for(std::size_t i=0;i<count;++i){
    const auto pos=read_response_window_header+i*record;
    Frame req{{static_cast<std::uint32_t>(op),first+static_cast<std::uint32_t>(i),static_cast<std::uint32_t>(record)},
      std::vector<std::uint8_t>(b.begin()+pos,b.begin()+pos+record)};
    // Scoped read groups stop GPU access on first failure; emit error
    // records for reserved suffix IDs without executing them.
    if(stopped){
      last_id_=req.header.request_id;
      if(!emit(reply(last_id_,MemoryStatus::driver_error)))return IoStatus::error;
      continue;
    }
    auto response=dispatch(req);
    if(!response)return IoStatus::invalid_frame;
    if(scoped&&get(response->payload,0,4)!=0)stopped=true;
    if(!emit(std::move(*response)))return IoStatus::error;
  }
  return IoStatus::ok;
}
IoStatus MemoryDispatcher::stream_read_response_window(const Frame& f,const std::function<bool(Frame&&)>& emit){
  if(f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::read_stream_window))return IoStatus::invalid_frame;
  return execute_read_group(f,emit);
}
std::optional<std::vector<Frame>> MemoryDispatcher::dispatch_read_response_window(const Frame& f){
  if(f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::read_response_window))return {};
  std::vector<Frame> responses;responses.reserve(query_pipeline_window);
  if(execute_read_group(f,[&](Frame&& response){responses.push_back(std::move(response));return true;})!=IoStatus::ok)return {};
  // Only response emission may reorder. Short replies first; ties retain
  // the original request order. No later request enters until all drain.
  std::sort(responses.begin(),responses.end(),[](const Frame& x,const Frame& y){
    if(x.payload.size()!=y.payload.size())return x.payload.size()<y.payload.size();
    return x.header.request_id<y.header.request_id;
  });
  return responses;
}
std::optional<Frame> MemoryDispatcher::dispatch_copy_graph(const Frame& f){
  const auto& b=f.payload;const auto id=f.header.request_id;
  if(!session_||!copy_graph_enabled(caps_)||b.empty()||b.size()%copy_graph_record_bytes||
     b.size()/copy_graph_record_bytes>copy_graph_limit)return {};
  const auto count=b.size()/copy_graph_record_bytes;
  if(4+count*submission_result_bytes>caps_.frame_limit)return {};
  std::array<CopyGraphNode,copy_graph_limit> nodes{};
  for(std::size_t i=0;i<count;++i){
    const auto p=i*copy_graph_record_bytes;
    nodes[i]={get(b,p),get(b,p+8),get(b,p+16),get(b,p+24),get(b,p+32),get(b,p+40),static_cast<std::uint32_t>(get(b,p+48,4))};
  }
  const auto group=std::span(nodes).first(count);
  const auto plan=plan_copy_graph(group);
  if(!plan)return {};
  last_id_=id;
  // All logical ranges and explicit streams checked before allocating
  // dependency events or submitting any DMA.
  for(const auto& n:group)
    if(!session_->valid_explicit_stream(n.stream)||!session_->valid_transfer_range(n.dst,n.dst_offset,n.bytes)||
       !session_->valid_transfer_range(n.src,n.src_offset,n.bytes))return reply(id,MemoryStatus::invalid);
  Frame result{{memory_reply_opcode,id,static_cast<std::uint32_t>(4+count*submission_result_bytes)},
    std::vector<std::uint8_t>(4+count*submission_result_bytes)};
  std::array<std::uint64_t,copy_graph_limit> events{};
  auto cleanup=[&]{
    bool ok=true;
    for(auto event:events)if(event&&session_->destroy_sync(SyncKind::event,event)!=MemoryStatus::ok)ok=false;
    return ok;
  };
  // Reserve event handles before submitting copies. They remain owned by
  // the session ledger on failure; CUDA event destruction is deferred by
  // the driver until recorded/waiting work has released it.
  for(std::size_t i=0;i<count;++i)if(plan->event_mask&(std::uint32_t{1}<<i)){
    const auto event=session_->create_sync(SyncKind::event);
    if(event.status!=MemoryStatus::ok||!event.handle){
      auto status=event.status;
      if(!cleanup()||status==MemoryStatus::ok||status>MemoryStatus::limit)status=MemoryStatus::driver_error;
      return reply(id,status);
    }
    events[i]=event.handle;
  }
  std::array<SubmissionResult,copy_graph_limit> outcomes{};
  std::uint64_t last_receipt=0;
  for(std::size_t k=0;k<count;++k){
    const auto i=plan->order[k];const auto& n=nodes[i];
    for(std::size_t j=0;j<i;++j)if((plan->predecessors[i]&(std::uint32_t{1}<<j))&&nodes[j].stream!=n.stream){
      if(session_->wait_event(n.stream,events[j])!=MemoryStatus::ok){
        cleanup();return reply(id,MemoryStatus::driver_error);
      }
    }
    std::uint64_t receipt=0;
    auto status=session_->copy_async(n.dst,n.dst_offset,n.src,n.src_offset,n.bytes,n.stream,&receipt);
    if(status>MemoryStatus::limit)status=MemoryStatus::driver_error;
    if(status==MemoryStatus::driver_error||(status==MemoryStatus::ok?receipt<=last_receipt:receipt!=0)){
      cleanup();return reply(id,MemoryStatus::driver_error);
    }
    outcomes[i]={true,status,receipt};
    if(status!=MemoryStatus::ok)break;
    last_receipt=receipt;
    if(events[i]&&session_->record(events[i],n.stream)!=MemoryStatus::ok){
      cleanup();return reply(id,MemoryStatus::driver_error);
    }
  }
  if(!cleanup())return reply(id,MemoryStatus::driver_error);
  // Report in original index order; the client verifies the attempted
  // prefix and monotonic receipts in the shared deterministic plan order.
  for(std::size_t i=0;i<count;++i){
    const auto p=4+i*submission_result_bytes;const auto& r=outcomes[i];
    const auto status=r.attempted?static_cast<std::uint32_t>(r.status):submission_skipped;
    for(unsigned j=0;j<4;++j)result.payload[p+j]=static_cast<std::uint8_t>(status>>(24-8*j));
    for(unsigned j=0;j<8;++j)result.payload[p+4+j]=static_cast<std::uint8_t>(r.receipt>>(56-8*j));
  }
  return result;
}
std::optional<Frame> MemoryDispatcher::execute_submission_graph(std::uint32_t id,std::span<const SubmissionCommand> commands,std::span<const std::uint32_t> after){
  const auto planned=plan_submission_graph(commands,after,caps_.features);
  if(!planned)return {};
  const auto& plan=planned->schedule;
  const auto count=commands.size();
  // All resource identities and ranges checked before any submission.
  for(const auto& c:commands){
    const auto& w=c.words;
    if(!session_->valid_explicit_stream(graph_stream(c)))return reply(id,MemoryStatus::invalid);
    switch(c.op){
      case MemoryOp::copy_async:
        if(!session_->valid_transfer_range(w[0],w[1],w[4])||!session_->valid_transfer_range(w[2],w[3],w[4]))return reply(id,MemoryStatus::invalid);break;
      case MemoryOp::upload_async:
        if(!session_->valid_transfer_range(w[0],w[1],c.upload_payload().size()))return reply(id,MemoryStatus::invalid);break;
      case MemoryOp::download_async:
        if(!session_->valid_transfer_range(w[0],w[1],w[2]))return reply(id,MemoryStatus::invalid);break;
      case MemoryOp::kernel_launch:
        if(!session_->valid_graph_function(w[0]))return reply(id,MemoryStatus::invalid);
        for(auto arg:std::span(c.args).first(c.arg_count))
          if(arg.kind==ArgKind::buffer&&!session_->valid_transfer_range(arg.value,arg.offset,1))return reply(id,MemoryStatus::invalid);
        break;
      default:return {};
    }
  }
  if(planned->uploads||planned->downloads){
    TransferCredits credits{};auto rc=session_->transfer_credits(credits);
    if(rc!=MemoryStatus::ok)return reply(id,rc<=MemoryStatus::limit?rc:MemoryStatus::driver_error);
    if(planned->uploads>credits.upload||planned->downloads>credits.download)return reply(id,MemoryStatus::limit);
  }
  // Preallocate all response and bridge events. Credit observation is
  // advisory; per-node wave grants below are the actual pinned admission.
  Frame result{{memory_reply_opcode,id,static_cast<std::uint32_t>(4+count*submission_result_bytes)},
    std::vector<std::uint8_t>(4+count*submission_result_bytes)};
  std::array<std::uint64_t,copy_graph_limit> events{};
  auto cleanup=[&]{
    bool ok=true;
    for(auto event:events)if(event&&session_->destroy_sync(SyncKind::event,event)!=MemoryStatus::ok)ok=false;
    return ok;
  };
  for(std::size_t i=0;i<count;++i)if(plan.event_mask&(std::uint32_t{1}<<i)){
    auto event=session_->create_sync(SyncKind::event);
    if(event.status!=MemoryStatus::ok||!event.handle){
      auto status=event.status;
      if(!cleanup()||status==MemoryStatus::ok||status>MemoryStatus::limit)status=MemoryStatus::driver_error;
      return reply(id,status);
    }
    events[i]=event.handle;
  }
  std::array<SubmissionResult,copy_graph_limit> outcomes{};
  std::uint64_t last_receipt=0,last_download=0;
  for(std::size_t k=0;k<count;++k){
    const auto i=plan.order[k];const auto& c=commands[i];const auto& w=c.words;
    const auto stream=graph_stream(c);
    struct Grant {
      MemorySession& session;bool active=false;
      void close()noexcept{if(active){session.end_staging_wave();active=false;}}
      ~Grant(){close();}
    } grant{*session_};
    auto status=MemoryStatus::ok;std::uint64_t receipt=0;
    if(c.staged()){
      status=session_->begin_staging_wave(c.download_id(),1);
      if(status==MemoryStatus::ok)grant.active=true;
      else{
        session_->cancel_staging_wait();
        if(status==MemoryStatus::staging_busy)status=MemoryStatus::limit;
      }
    }
    if(status==MemoryStatus::ok){
      for(std::size_t j=0;j<i;++j)if((plan.predecessors[i]&(std::uint32_t{1}<<j))&&graph_stream(commands[j])!=stream){
        if(session_->wait_event(stream,events[j])!=MemoryStatus::ok){
          grant.close();cleanup();return reply(id,MemoryStatus::driver_error);
        }
      }
      switch(c.op){
        case MemoryOp::copy_async:status=session_->copy_async(w[0],w[1],w[2],w[3],w[4],stream,&receipt);break;
        case MemoryOp::upload_async:status=session_->upload_async(w[0],w[1],c.upload_payload(),stream,&receipt);break;
        case MemoryOp::download_async:{auto r=session_->download_async(w[0],w[1],w[2],stream);status=r.status;receipt=r.handle;break;}
        case MemoryOp::kernel_launch:status=session_->launch(w[0],stream,c.shape,std::span(c.args).first(c.arg_count));break;
        default:status=MemoryStatus::driver_error;break;
      }
    }
    grant.close();
    auto& last=c.download_id()?last_download:last_receipt;
    if(status>MemoryStatus::limit||status==MemoryStatus::driver_error||
       (status==MemoryStatus::ok?(bool(receipt)!=c.needs_receipt()||(receipt&&receipt<=last)):receipt!=0)){
      cleanup();return reply(id,MemoryStatus::driver_error);
    }
    outcomes[i]={true,status,receipt};
    if(status!=MemoryStatus::ok)break;
    if(receipt)last=receipt;
    if(events[i]&&session_->record(events[i],stream)!=MemoryStatus::ok){
      cleanup();return reply(id,MemoryStatus::driver_error);
    }
  }
  if(!cleanup())return reply(id,MemoryStatus::driver_error);
  for(std::size_t i=0;i<count;++i){
    const auto p=4+i*submission_result_bytes;const auto& r=outcomes[i];
    const auto status=r.attempted?static_cast<std::uint32_t>(r.status):submission_skipped;
    for(unsigned j=0;j<4;++j)result.payload[p+j]=static_cast<std::uint8_t>(status>>(24-8*j));
    for(unsigned j=0;j<8;++j)result.payload[p+4+j]=static_cast<std::uint8_t>(r.receipt>>(56-8*j));
  }
  return result;
}
std::optional<Frame> MemoryDispatcher::dispatch(const Frame& f){
  return dispatch_impl(f,nullptr);
}
IoStatus MemoryDispatcher::stream_submission(const Frame& f,const ResponseSink& sink){
  if(!sink||f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::submission_stream))return IoStatus::invalid_frame;
  auto result=dispatch_impl(f,&sink);
  if(!result)return IoStatus::invalid_frame;
  // A zero opcode is an internal completion sentinel, never transmitted.
  if(!result->header.opcode)return IoStatus::ok;
  return sink(std::move(*result),ResponsePiece::frame)?IoStatus::ok:IoStatus::error;
}
IoStatus MemoryDispatcher::stream_collection(const Frame& f,const ResponseSink& sink){
  if(!sink||f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::collection_stream))return IoStatus::invalid_frame;
  auto result=dispatch_impl(f,&sink);
  if(!result)return IoStatus::invalid_frame;
  if(!result->header.opcode)return IoStatus::ok;
  return sink(std::move(*result),ResponsePiece::frame)?IoStatus::ok:IoStatus::error;
}
std::optional<Frame> MemoryDispatcher::dispatch_ordered_peer(const Frame& f,std::uint64_t stream,std::uint64_t event,const SidePump& pump){
  const auto op=static_cast<MemoryOp>(f.header.opcode);
  if(!peer_ordered_enabled(caps_)||!stream||!event||
     (op!=MemoryOp::peer_receive&&op!=MemoryOp::peer_send&&op!=MemoryOp::peer_send_to&&op!=MemoryOp::peer_send_reuse))return {};
  return dispatch_impl(f,nullptr,stream,event,pump?&pump:nullptr);
}
std::optional<Frame> MemoryDispatcher::dispatch_impl(const Frame& f,const ResponseSink* sink,std::uint64_t peer_stream,std::uint64_t peer_event,const SidePump* pump){
  const auto& b=f.payload;const auto id=f.header.request_id;
  if((session_&&session_->peer_quarantined())||closed_||!enabled(caps_)||id<=last_id_||f.header.payload_size!=b.size()||b.size()>caps_.frame_limit)return {};
  if(peer_&&peer_->pending()&&f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::peer_receive)&&
     f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::peer_cancel)&&f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::close))return {};
  // No ordinary command or discovery can interleave a write window.
  if(upload_window_.count&&f.header.opcode!=static_cast<std::uint32_t>(upload_window_.scoped?MemoryOp::collective_upload_window:MemoryOp::upload_window))return {};
  if(bulk_window_.count&&f.header.opcode!=static_cast<std::uint32_t>(MemoryOp::bulk_window))return {};
  if(copy_window_.count&&f.header.opcode!=static_cast<std::uint32_t>(copy_window_.mixed?MemoryOp::command_window:MemoryOp::copy_window))return {};
  if(f.header.opcode==static_cast<std::uint32_t>(MemoryOp::copy_window)||
     f.header.opcode==static_cast<std::uint32_t>(MemoryOp::command_window))return dispatch_copy_window(f);
  if(f.header.opcode==static_cast<std::uint32_t>(MemoryOp::upload_window)||f.header.opcode==static_cast<std::uint32_t>(MemoryOp::collective_upload_window))return dispatch_upload_window(f);
  if(f.header.opcode==static_cast<std::uint32_t>(MemoryOp::bulk_window))return dispatch_bulk_window(f);
  if(f.header.opcode==static_cast<std::uint32_t>(MemoryOp::copy_graph))return dispatch_copy_graph(f);
  if(f.header.opcode==list_devices_opcode){
    if(!devices_||session_||!(caps_.features&feature_device_list)||!b.empty())return {};
    last_id_=id;
    return dispatch_device_request(f,caps_,*devices_);
  }
  auto op=static_cast<MemoryOp>(f.header.opcode);
  const bool graph=op==MemoryOp::submission_graph;
  if(graph){
    if(sink||!submission_graph_enabled(caps_))return {};
    op=MemoryOp::submission_batch_v2;
  }else if(op==MemoryOp::submission_stream){
    if(!sink||!submission_stream_enabled(caps_))return {};
    op=MemoryOp::submission_batch_v2;
  }else if(op==MemoryOp::collection_stream){
    if(!sink||!collection_stream_enabled(caps_))return {};
    op=MemoryOp::download_collect_batch;
  }else if(sink)return {};
  if(op>=MemoryOp::peer_prepare&&op<=MemoryOp::peer_stats&&(!peer_transfer_enabled(caps_)||!peer_))return {};
  if(op>=MemoryOp::peer_directory&&op<=MemoryOp::peer_stats&&!peer_directory_enabled(caps_))return {};
  if(op>=MemoryOp::peer_prepare_reuse&&op<=MemoryOp::peer_stats&&!peer_reuse_enabled(caps_))return {};
  if((op==MemoryOp::reduce_f32_prepare||op==MemoryOp::reduce_f32_add)&&!reduce_f32_enabled(caps_))return {};
  if(op==MemoryOp::reduce_f32_async&&!reduce_f32_async_enabled(caps_))return {};
  if((op==MemoryOp::collective_copy||op==MemoryOp::collective_add_f32)&&!collective_scoped_enabled(caps_))return {};
  if(op==MemoryOp::collective_add_f32&&!reduce_f32_enabled(caps_))return {};
  if((op==MemoryOp::integer_average_prepare||op==MemoryOp::integer_average_apply)&&!integer_average_enabled(caps_))return {};
  if((op==MemoryOp::integer_reduce_prepare||op==MemoryOp::integer_reduce_apply)&&!integer_reduce_enabled(caps_))return {};
  if((op==MemoryOp::arithmetic_prepare||op==MemoryOp::arithmetic_apply)&&!arithmetic_enabled(caps_))return {};
  if((op==MemoryOp::extrema_prepare||op==MemoryOp::extrema_apply)&&!extrema_enabled(caps_))return {};
  if((op==MemoryOp::reduce_f64_prepare||op==MemoryOp::reduce_f64_add)&&!reduce_f64_enabled(caps_))return {};
  if((op==MemoryOp::narrow_reduce_prepare||op==MemoryOp::narrow_reduce_apply)&&!narrow_reduce_enabled(caps_))return {};
  if((op==MemoryOp::collective_upload||op==MemoryOp::collective_download)&&!collective_host_enabled(caps_))return {};
  if((op==MemoryOp::collective_acquire||op==MemoryOp::collective_release)&&!collective_scratch_enabled(caps_))return {};
  if((op==MemoryOp::peer_channel_probe||op==MemoryOp::peer_channel_reset)&&(!peer_||!peer_reuse_enabled(caps_)||!caps_.extensions.has(extension_peer_recovery)))return {};
  if(op==MemoryOp::peer_route_stats&&(!peer_||!peer_route_stats_enabled(caps_)))return {};
  if(op==MemoryOp::peer_route_stats_v2&&(!peer_||!peer_route_stats_v2_enabled(caps_)))return {};
  if(op==MemoryOp::peer_ipc_stats&&(!peer_||!peer_directory_enabled(caps_)||!caps_.extensions.has(extension_peer_ipc_stats)))return {};
  if(op==MemoryOp::peer_locality&&(!peer_||!peer_directory_enabled(caps_)||!caps_.extensions.has(extension_peer_locality)))return {};
  if(op==MemoryOp::peer_link_samples&&(!peer_||!peer_link_samples_enabled(caps_)))return {};
  if(op==MemoryOp::gpu_location&&!gpu_location_enabled(caps_))return {};
  if(op==MemoryOp::gpu_topology&&!gpu_topology_enabled(caps_))return {};
  if(op==MemoryOp::nvlink_topology&&!nvlink_topology_enabled(caps_))return {};
  if(op==MemoryOp::context_reset && !(caps_.features&feature_context_reset))return {};
  if(op==MemoryOp::memory_info && !(caps_.features&feature_memory_info))return {};
  if(f.header.opcode>=40 && !(caps_.features&feature_sync))return {};
  if(f.header.opcode>=49 && f.header.opcode<=55 && (caps_.features&(feature_sync|feature_kernel))!=(feature_sync|feature_kernel))return {};
  if((op==MemoryOp::stream_query||op==MemoryOp::event_query)&&!(caps_.features&feature_sync_query))return {};
  if((op==MemoryOp::download_async||op==MemoryOp::download_collect)&&(!(caps_.features&feature_async_d2h)||!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query)))return {};
  if(op==MemoryOp::staging_cancel&&(!(caps_.features&feature_staging_control)||!(caps_.features&feature_staging_reserve)))return {};
  if((op==MemoryOp::staging_reserve||op==MemoryOp::staging_cancel)&&(!(caps_.features&feature_staging_reserve)||!(caps_.features&feature_transfer_credits)||!(caps_.features&feature_sync_query)||!(caps_.features&feature_async_d2d)))return {};
  if(op==MemoryOp::transfer_credits&&(!(caps_.features&feature_transfer_credits)||!(caps_.features&feature_sync_query)||!(caps_.features&feature_async_d2d)||!(caps_.features&(feature_async_h2d|feature_async_d2h))))return {};
  if(op==MemoryOp::upload_async&&(!(caps_.features&feature_async_h2d)||!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query)))return {};
  if(op==MemoryOp::download_collect_batch&&(caps_.features&download_collect_batch_features)!=download_collect_batch_features)return {};
  if(op==MemoryOp::transfer_query_batch&&!(caps_.features&feature_transfer_query_batch))return {};
  if((op==MemoryOp::submission_batch||op==MemoryOp::submission_batch_v2)&&(caps_.features&submission_batch_features)!=submission_batch_features)return {};
  if(op==MemoryOp::submission_batch_v2&&!(caps_.features&feature_submission_batch_v2))return {};
  if((op==MemoryOp::transfer_query||op==MemoryOp::transfer_query_batch)&&(!(caps_.features&feature_transfer_receipts)||!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query)))return {};
  if(op==MemoryOp::copy_async&&(!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query)))return {};
  if(op==MemoryOp::function_param_info && !(caps_.features&feature_param_info))return {};
  if(op==MemoryOp::module_image_load && !(caps_.features&feature_binary_module))return {};
  std::array<SubmissionCommand,submission_batch_limit> commands{};
  std::size_t command_count=0;
  std::array<std::uint32_t,submission_batch_limit> graph_after{};
  std::array<DownloadRequest,download_collect_batch_limit> downloads{};
  std::size_t download_count=0,download_reply_size=0;
  switch(op){
    case MemoryOp::download_collect_batch:{
      if(b.empty()||b.size()%16||b.size()/16>downloads.size())return {};
      download_count=b.size()/16;
      for(std::size_t i=0;i<download_count;++i)downloads[i]={get(b,i*16),get(b,i*16+8)};
      download_reply_size=download_collect_reply_size(std::span(downloads).first(download_count),caps_.frame_limit);
      if(!download_reply_size)return {};
      break;
    }
    case MemoryOp::submission_batch:{
      if(b.empty()||b.size()%submission_command_bytes||b.size()/submission_command_bytes>submission_batch_limit)return {};
      command_count=b.size()/submission_command_bytes;
      if(4+command_count*submission_result_bytes>caps_.frame_limit)return {};
      for(std::size_t i=0;i<command_count;++i){
        auto pos=i*submission_command_bytes;
        auto& command=commands[i];command.op=static_cast<MemoryOp>(get(b,pos,4));
        for(std::size_t j=0;j<command.words.size();++j)command.words[j]=get(b,pos+4+j*8);
        if(command.op==MemoryOp::kernel_launch||command.staged()||!command.valid(caps_.features))return {};
      }
      break;
    }
    case MemoryOp::submission_batch_v2:{
      std::size_t pos=0;
      while(pos<b.size()){
        if(command_count==submission_batch_limit||b.size()-pos<(graph?12u:8u))return {};
        if(graph){graph_after[command_count]=static_cast<std::uint32_t>(get(b,pos,4));pos+=4;}
        auto& cmd=commands[command_count++];
        cmd.op=static_cast<MemoryOp>(get(b,pos,4));auto size=get(b,pos+4,4);pos+=8;
        if(size>b.size()-pos)return {};
        if(cmd.op==MemoryOp::upload_async){
          if((caps_.features&(submission_staging_features|feature_async_h2d))!=(submission_staging_features|feature_async_h2d)||size<=24||size-24>1024*1024)return {};
          for(std::size_t i=0;i<3;++i)cmd.words[i]=get(b,pos+8*i);
          cmd.upload_data=std::make_shared<const std::vector<std::uint8_t>>(b.begin()+pos+24,b.begin()+pos+size);
          cmd.upload_size=cmd.upload_data->size();
        }else if(cmd.op==MemoryOp::download_async){
          if(size!=32)return {};
          for(std::size_t i=0;i<4;++i)cmd.words[i]=get(b,pos+8*i);
          if(cmd.words[2]>caps_.frame_limit-4)return {};
        }else if(cmd.op==MemoryOp::kernel_launch){
          if(size<48)return {};
          auto n=get(b,pos+44,4);
          if(n>max_kernel_args||size!=48+20*n)return {};
          cmd.words[0]=get(b,pos);cmd.words[1]=get(b,pos+8);
          for(unsigned i=0;i<3;++i){cmd.shape.grid[i]=static_cast<std::uint32_t>(get(b,pos+16+4*i,4));cmd.shape.block[i]=static_cast<std::uint32_t>(get(b,pos+28+4*i,4));}
          cmd.shape.shared_bytes=static_cast<std::uint32_t>(get(b,pos+40,4));cmd.arg_count=static_cast<std::size_t>(n);
          for(std::size_t i=0;i<n;++i){auto at=pos+48+20*i;cmd.args[i]={static_cast<ArgKind>(get(b,at,4)),get(b,at+4),get(b,at+12)};}
        }else{
          if(size!=48)return {};
          for(std::size_t i=0;i<cmd.words.size();++i)cmd.words[i]=get(b,pos+8*i);
        }
        if(!cmd.valid(caps_.features))return {};
        pos+=static_cast<std::size_t>(size);
      }
      if(!command_count||4+command_count*submission_result_bytes>caps_.frame_limit)return {};
      break;
    }
    case MemoryOp::module_image_load:if(b.size()<=4||b.size()-4>max_module_bytes)return {};break;
    case MemoryOp::open:if(b.size()!=((caps_.features&feature_uuid_open)?20u:4u))return {};break;
    case MemoryOp::nvlink_topology:case MemoryOp::gpu_topology:if(b.size()!=16)return {};break;
    case MemoryOp::collective_acquire:case MemoryOp::collective_release:case MemoryOp::allocate:case MemoryOp::free:if(b.size()!=8)return {};break;
    case MemoryOp::collective_upload:case MemoryOp::upload:if(b.size()<16)return {};break;
    case MemoryOp::collective_download:case MemoryOp::download:if(b.size()!=24||get(b,16)>caps_.frame_limit-4)return {};break;
    case MemoryOp::reduce_f64_add:case MemoryOp::copy:case MemoryOp::reduce_f32_add:case MemoryOp::collective_copy:case MemoryOp::collective_add_f32:if(b.size()!=40)return {};break;
    case MemoryOp::peer_route_stats_v2:case MemoryOp::peer_route_stats:if(b.size()!=8||!peer_bit(get(b,0)))return {};break;
    case MemoryOp::peer_channel_probe:case MemoryOp::peer_channel_reset:if(b.size()!=16||!peer_bit(get(b,0))||get(b,8)>1)return {};break;
    case MemoryOp::peer_prepare:if(b.size()!=24)return {};break;
    case MemoryOp::peer_prepare_reuse:case MemoryOp::peer_prepare_from:
      // Independently negotiated consent bits, legacy 32-byte requests stay valid.
      if((b.size()!=32&&b.size()!=40)||!peer_bit(get(b,24)))return {};
      if(b.size()==40){
        const auto routes=get(b,32);
        if(!routes||(routes&~std::uint64_t{127})||
           ((routes&1)&&!caps_.extensions.has(extension_peer_ipc_consent))||
           ((routes&2)&&!caps_.extensions.has(extension_peer_rdma))||
           ((routes&4)&&(!(routes&2)||op!=MemoryOp::peer_prepare_reuse||!caps_.extensions.has(extension_peer_rdma_reuse)))||
           ((routes&8)&&(!(routes&2)||!caps_.extensions.has(extension_peer_gdr)))||
           ((routes&16)&&((routes&14)!=14||op!=MemoryOp::peer_prepare_reuse||!caps_.extensions.has(extension_peer_gdr_reuse)))||
           ((routes&32)&&(!(routes&2)||!caps_.extensions.has(extension_peer_gdr_aead)))||
           ((routes&64)&&(!(routes&2)||!caps_.extensions.has(extension_peer_rdma_fragments))))return {};
      }
      break;
    case MemoryOp::peer_send:if(b.size()!=58)return {};break;
    case MemoryOp::peer_send_reuse:case MemoryOp::peer_send_to:if(b.size()!=66||!peer_bit(get(b,58)))return {};break;
    case MemoryOp::staging_reserve:if(b.size()!=16||get(b,0)>1||!get(b,8)||get(b,8)>8)return {};break;
    case MemoryOp::transfer_query:if(b.size()!=8||!get(b,0))return {};break;
    case MemoryOp::transfer_query_batch:
      if(b.empty()||b.size()%8||b.size()/8>MemorySession::transfer_query_batch_limit||4+b.size()/2>caps_.frame_limit)return {};
      for(std::size_t i=0;i<b.size();i+=8)if(!get(b,i))return {};
      break;
    case MemoryOp::integer_average_apply:if(b.size()!=56||get(b,0)>18||get(b,48)>64||(get(b,0)==18&&!integer_average_partial_enabled(caps_)))return {};break;
    case MemoryOp::integer_reduce_apply:if(b.size()!=48||get(b,0)>23)return {};break;
    case MemoryOp::arithmetic_apply:if(b.size()!=56||get(b,0)>3||get(b,48)>arithmetic_max_divisor)return {};break;
    case MemoryOp::extrema_apply:if(b.size()!=48||get(b,0)>3)return {};break;
    case MemoryOp::narrow_reduce_apply:{
      if(b.size()!=48||get(b,0)>23)return {};
      const auto mode=static_cast<NarrowReduce>(get(b,0));
      if((narrow_fp8(mode)&&!fp8_reduce_enabled(caps_))||(narrow_extrema(mode)&&!narrow_extrema_enabled(caps_))||(narrow_product(mode)&&!narrow_arithmetic_enabled(caps_)))return {};
      break;
    }
    case MemoryOp::integer_average_prepare:case MemoryOp::integer_reduce_prepare:case MemoryOp::arithmetic_prepare:case MemoryOp::extrema_prepare:case MemoryOp::reduce_f64_prepare:case MemoryOp::narrow_reduce_prepare:if(!b.empty())return {};break;
    case MemoryOp::reduce_f32_async:case MemoryOp::copy_async:if(b.size()!=48)return {};break;
    case MemoryOp::download_async:if(b.size()!=32||!get(b,16)||get(b,16)>caps_.frame_limit-4||get(b,16)>1024*1024)return {};break;
    case MemoryOp::download_collect:if(b.size()!=16||!get(b,8)||get(b,8)>caps_.frame_limit-4||get(b,8)>1024*1024)return {};break;
    case MemoryOp::upload_async:if(b.size()<=24||b.size()-24>1024*1024)return {};break;
    case MemoryOp::peer_ipc_stats:case MemoryOp::peer_locality:case MemoryOp::gpu_location:case MemoryOp::peer_link_samples:case MemoryOp::peer_stats:case MemoryOp::peer_directory:case MemoryOp::peer_receive:case MemoryOp::peer_cancel:case MemoryOp::reduce_f32_prepare:case MemoryOp::staging_cancel:case MemoryOp::transfer_credits:case MemoryOp::context_reset:case MemoryOp::memory_info:case MemoryOp::close:case MemoryOp::stream_create:case MemoryOp::event_create:case MemoryOp::context_sync:if(!b.empty())return {};break;
    case MemoryOp::stream_destroy:case MemoryOp::stream_sync:case MemoryOp::event_destroy:case MemoryOp::event_sync:case MemoryOp::stream_query:case MemoryOp::event_query:if(b.size()!=8)return {};break;
    case MemoryOp::event_record:case MemoryOp::stream_wait_event:if(b.size()!=16)return {};break;
    case MemoryOp::module_load:if(b.empty()||b.size()>max_ptx_bytes)return {};break;
    case MemoryOp::module_unload:case MemoryOp::function_release:if(b.size()!=8)return {};break;
    case MemoryOp::function_param_info:if(b.size()!=16||get(b,8)>max_kernel_args)return {};break;
    case MemoryOp::function_get:if(b.size()<9||b.size()>263)return {};break;
    case MemoryOp::kernel_launch:if(b.size()<48||get(b,44,4)>max_kernel_args||b.size()!=48+20*get(b,44,4))return {};break;
    default:return {};
  }
  last_id_=id;
  if(op==MemoryOp::open){
    if(session_)return reply(id,MemoryStatus::invalid);
    std::optional<DeviceUuid> expected;
    if(caps_.features&feature_uuid_open){
      DeviceUuid uuid{};std::copy_n(b.begin()+4,16,uuid.begin());
      if(!valid_uuid(uuid))return reply(id,MemoryStatus::invalid);
      expected=uuid;
    }
    MemoryStatus status=MemoryStatus::unavailable;
    auto backend=factory_?factory_(static_cast<std::uint32_t>(get(b,0,4)),status):nullptr;
    if(!backend)return reply(id,status==MemoryStatus::ok?MemoryStatus::driver_error:status);
    if(status!=MemoryStatus::ok)return reply(id,status);
    if(expected){
      DeviceUuid actual{};auto checked=backend->context_uuid(actual);
      if(checked!=MemoryStatus::ok)return reply(id,checked);
      if(actual!=*expected)return reply(id,MemoryStatus::invalid);
    }
    expected_uuid_=expected;
    session_=std::make_unique<MemorySession>(std::move(backend),bytes_,objects_,(caps_.features&feature_legacy_stream)!=0,(caps_.features&feature_dependency_retire)!=0);
    return reply(id,MemoryStatus::ok);
  }
  if(!session_)return reply(id,MemoryStatus::invalid);
  // Fully validate local synchronization identities before touching
  // any peer socket or recording an event. Failed peer work never
  // records the completion event; its old generation is not evidence.
  if(peer_stream&&(!session_->valid_explicit_stream(peer_stream)||!session_->valid_event(peer_event)))
    return reply(id,MemoryStatus::invalid);
  auto ordered_peer=[&](auto&& transfer){
    if(peer_stream&&session_->synchronize(SyncKind::stream,peer_stream)!=MemoryStatus::ok)
      return MemoryStatus::driver_error;
    auto rc=transfer();
    if(rc==MemoryStatus::ok&&peer_stream&&session_->record(peer_event,peer_stream)!=MemoryStatus::ok)
      return MemoryStatus::driver_error; // data may already be published
    return rc;
  };
  auto side_progress=[&](std::uint64_t protected_handle){
    return (*pump)([&](const Frame& side){
      const auto sid=side.header.request_id;const auto& data=side.payload;
      if(side.header.opcode!=static_cast<std::uint32_t>(MemoryOp::peer_side_work)||sid<=last_id_||data.size()!=60||
         side.header.payload_size!=60||get(data,0)!=id)return reply(sid,MemoryStatus::invalid);
      last_id_=sid;
      const auto operation=static_cast<MemoryOp>(get(data,8,4));
      const auto dst=get(data,12),doff=get(data,20),src=get(data,28),soff=get(data,36),n=get(data,44),stream=get(data,52);
      if(!session_->peer_independent_work_allowed())return reply(sid,MemoryStatus::unavailable);
      if(!dst||!src||dst==src||dst==protected_handle||src==protected_handle||!n||n>peer_transfer_limit||
         stream==peer_stream||!session_->valid_explicit_stream(stream)||
         !session_->valid_transfer_range(dst,doff,n)||!session_->valid_transfer_range(src,soff,n))
        return reply(sid,MemoryStatus::invalid);
      if(operation!=MemoryOp::copy_async&&operation!=MemoryOp::reduce_f32_async)return reply(sid,MemoryStatus::invalid);
      if(operation==MemoryOp::reduce_f32_async&&!reduce_f32_async_enabled(caps_))return reply(sid,MemoryStatus::unavailable);
      // Allocate response before submission. Existing async lease
      // ledger protects both allocations until a positive fence.
      auto response=reply(sid,MemoryStatus::ok,words({0}));
      std::uint64_t receipt=0;
      auto rc=operation==MemoryOp::copy_async?session_->copy_async(dst,doff,src,soff,n,stream,&receipt):
        session_->reduce_add_f32_async(dst,doff,src,soff,n,stream,&receipt);
      if(rc!=MemoryStatus::ok||!receipt)return reply(sid,rc==MemoryStatus::ok?MemoryStatus::driver_error:rc);
      for(unsigned j=0;j<8;++j)response.payload[4+j]=static_cast<std::uint8_t>(receipt>>(56-8*j));
      return response;
    });
  };
  if(graph)return execute_submission_graph(id,std::span(commands).first(command_count),std::span(graph_after).first(command_count));
  switch(op){
    case MemoryOp::submission_batch:case MemoryOp::submission_batch_v2:{
      // Reserve the entire response before executing any command.
      Frame result{{memory_reply_opcode,id,0},{}};
      auto& data=result.payload;data.reserve(4+command_count*submission_result_bytes);
      put(data,static_cast<std::uint32_t>(MemoryStatus::ok),4);
      // Allocate every outgoing piece before the first side effect.
      std::array<Frame,submission_batch_limit> pieces{};
      if(sink){
        for(std::size_t i=0;i<command_count;++i)pieces[i].payload.reserve(submission_result_bytes);
        result.header.payload_size=static_cast<std::uint32_t>(4+command_count*submission_result_bytes);
        if(!(*sink)(std::move(result),ResponsePiece::begin))return {};
      }
      auto publish=[&](std::size_t i,std::uint32_t status,std::uint64_t receipt){
        if(!sink){put(data,status,4);put(data,receipt);return true;}
        auto& piece=pieces[i];put(piece.payload,status,4);put(piece.payload,receipt);
        return (*sink)(std::move(piece),ResponsePiece::body);
      };
      bool stopped=false;
      // The negotiated extension changes reservation granularity only.
      // A wave is a contiguous same-direction run (at most eight).
      // RAII releases unconsumed grants even on a failed command or exception.
      struct WaveGrant {
        MemorySession& session;
        std::size_t remaining=0;
        void close()noexcept{if(remaining){session.end_staging_wave();remaining=0;}}
        ~WaveGrant(){close();}
      } grant{*session_};
      const bool atomic_wave=op==MemoryOp::submission_batch_v2&&(caps_.features&feature_staging_wave);
      std::uint64_t last_receipt=0,last_download=0;
      for(std::size_t i=0;i<command_count;++i){
        if(stopped){if(!publish(i,submission_skipped,0))return {};continue;}
        const auto& cmd=commands[i];const auto& w=cmd.words;
        MemoryStatus status=MemoryStatus::driver_error;std::uint64_t receipt=0;
        switch(cmd.op){
          case MemoryOp::copy_async:status=session_->copy_async(w[0],w[1],w[2],w[3],w[4],w[5],&receipt);break;
          case MemoryOp::event_record:status=session_->record(w[0],w[1]);break;
          case MemoryOp::stream_wait_event:status=session_->wait_event(w[0],w[1]);break;
          case MemoryOp::upload_async:case MemoryOp::download_async:{
            // Legacy peers retain single-record admission. Negotiated
            // peers reserve the entire homogeneous run before its first DMA.
            if(atomic_wave){
              if(!grant.remaining){
                std::size_t count=1;
                while(count<8&&i+count<command_count&&commands[i+count].op==cmd.op)++count;
                status=session_->begin_staging_wave(cmd.download_id(),count);
                if(status==MemoryStatus::ok)grant.remaining=count;
              }else status=MemoryStatus::ok;
            }else status=session_->reserve_staging(cmd.download_id(),1);
            if(status!=MemoryStatus::ok){
              session_->cancel_staging_wait();
              if(status==MemoryStatus::staging_busy)status=MemoryStatus::limit;
              break;
            }
            if(cmd.download_id()){
              auto result=session_->download_async(w[0],w[1],w[2],w[3]);status=result.status;receipt=result.handle;
            }else status=session_->upload_async(w[0],w[1],cmd.upload_payload(),w[2],&receipt);
            if(atomic_wave&&grant.remaining){
              if(status!=MemoryStatus::ok||grant.remaining==1)grant.close();
              else --grant.remaining;
            }
            break;
          }
          case MemoryOp::kernel_launch:status=session_->launch(w[0],w[1],cmd.shape,std::span(cmd.args).first(cmd.arg_count));break;
          default:return {};
        }
        if(status>MemoryStatus::limit)status=MemoryStatus::driver_error;
        auto& last=cmd.download_id()?last_download:last_receipt;
        if(status==MemoryStatus::ok&&(bool(receipt)!=cmd.needs_receipt()||(receipt&&receipt<=last)))return {};
        if(status!=MemoryStatus::ok){receipt=0;stopped=true;}
        if(receipt)last=receipt;
        if(!publish(i,static_cast<std::uint32_t>(status),receipt))return {};
      }
      if(sink)return Frame{}; // complete streamed response
      result.header.payload_size=static_cast<std::uint32_t>(data.size());return result;
    }
    case MemoryOp::context_reset:{
      auto status=peer_?peer_->reclaim_direct(true):MemoryStatus::ok;
      if(status==MemoryStatus::ok)status=session_->reset_context();
      if(status==MemoryStatus::ok&&expected_uuid_){
        DeviceUuid actual{};status=session_->context_uuid(actual);
        if(status==MemoryStatus::ok&&actual!=*expected_uuid_)status=MemoryStatus::invalid;
      }
      if(status!=MemoryStatus::ok){session_.reset();closed_=true;return {};} // uncertain state: disconnect
      return reply(id,status);
    }
    case MemoryOp::staging_cancel:
      if(!(caps_.features&(feature_async_h2d|feature_async_d2h)))return reply(id,MemoryStatus::unavailable);
      return reply(id,session_->cancel_staging_wait());
    case MemoryOp::staging_reserve:{
      bool download=get(b,0)!=0;
      if(!(caps_.features&(download?feature_async_d2h:feature_async_h2d)))return reply(id,MemoryStatus::unavailable);
      auto status=session_->reserve_staging(download,get(b,8));
      if(status==MemoryStatus::staging_busy&&!(caps_.features&feature_staging_control))status=MemoryStatus::limit;
      return reply(id,status);
    }
    case MemoryOp::transfer_credits:{TransferCredits credits{};auto status=session_->transfer_credits(credits);if(!(caps_.features&feature_async_h2d))credits.upload=0;if(!(caps_.features&feature_async_d2h))credits.download=0;return reply(id,status,words({credits.upload,credits.download}));}
    case MemoryOp::memory_info:{MemoryInfo info{};auto status=session_->memory_info(info);return reply(id,status,words({info.free_bytes,info.total_bytes}));}
    case MemoryOp::allocate:{
      if(peer_&&session_->allocation_pressure(get(b,0))){auto rc=peer_->reclaim_direct(true);if(rc!=MemoryStatus::ok)return reply(id,rc);}
      auto a=session_->allocate(get(b,0));return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::collective_acquire:{
      if(peer_&&session_->allocation_pressure(get(b,0))){auto rc=peer_->reclaim_direct(true);if(rc!=MemoryStatus::ok)return reply(id,rc);}
      auto a=session_->collective_acquire(get(b,0),true);return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::collective_release:return reply(id,session_->collective_release(get(b,0)));
    case MemoryOp::free:return reply(id,session_->free(get(b,0)));
    case MemoryOp::upload:return reply(id,session_->upload(get(b,0),get(b,8),std::span<const std::uint8_t>(b).subspan(16)));
    case MemoryOp::collective_upload:return reply(id,session_->collective_upload(get(b,0),get(b,8),std::span<const std::uint8_t>(b).subspan(16)));
    case MemoryOp::collective_download:case MemoryOp::download:{
      // Allocate the final reply once, including status. This keeps a
      // scheduled group within its reserved payload budget.
      auto n=static_cast<std::size_t>(get(b,16));
      Frame result{{memory_reply_opcode,id,static_cast<std::uint32_t>(4+n)},std::vector<std::uint8_t>(4+n)};
      auto target=std::span(result.payload).subspan(4);
      auto rc=op==MemoryOp::collective_download?session_->collective_download(get(b,0),get(b,8),target):session_->download(get(b,0),get(b,8),target);
      if(rc!=MemoryStatus::ok){result.payload.resize(4);result.header.payload_size=4;}
      auto status=static_cast<std::uint32_t>(rc);
      for(unsigned j=0;j<4;++j)result.payload[j]=static_cast<std::uint8_t>(status>>(24-8*j));
      return result;
    }
    case MemoryOp::copy:return reply(id,session_->copy(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32)));
    case MemoryOp::collective_copy:return reply(id,session_->collective_copy(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32)));
    case MemoryOp::integer_average_prepare:return reply(id,session_->prepare_integer_average());
    case MemoryOp::integer_average_apply:return reply(id,session_->integer_average(static_cast<IntegerAverage>(get(b,0)),get(b,8),get(b,16),get(b,24),get(b,32),get(b,40),static_cast<unsigned>(get(b,48))));
    case MemoryOp::integer_reduce_prepare:return reply(id,session_->prepare_integer_reduce());
    case MemoryOp::integer_reduce_apply:return reply(id,session_->reduce_integer(static_cast<IntegerReduce>(get(b,0)),get(b,8),get(b,16),get(b,24),get(b,32),get(b,40)));
    case MemoryOp::arithmetic_prepare:return reply(id,session_->prepare_arithmetic());
    case MemoryOp::arithmetic_apply:return reply(id,session_->reduce_arithmetic(static_cast<NativeArithmetic>(get(b,0)),get(b,8),get(b,16),get(b,24),get(b,32),get(b,40),static_cast<unsigned>(get(b,48))));
    case MemoryOp::extrema_prepare:return reply(id,session_->prepare_extrema());
    case MemoryOp::extrema_apply:return reply(id,session_->reduce_extrema(static_cast<NativeExtrema>(get(b,0)),get(b,8),get(b,16),get(b,24),get(b,32),get(b,40)));
    case MemoryOp::reduce_f64_prepare:return reply(id,session_->prepare_reduce_f64());
    case MemoryOp::reduce_f64_add:return reply(id,session_->reduce_add_f64(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32)));
    case MemoryOp::narrow_reduce_prepare:return reply(id,session_->prepare_narrow_reduce());
    case MemoryOp::narrow_reduce_apply:return reply(id,session_->narrow_reduce(static_cast<NarrowReduce>(get(b,0)),get(b,8),get(b,16),get(b,24),get(b,32),get(b,40)));
    case MemoryOp::collective_add_f32:return reply(id,session_->collective_add_f32(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32)));
    case MemoryOp::download_async:{auto a=session_->download_async(get(b,0),get(b,8),get(b,16),get(b,24));return reply(id,a.status,words({a.handle}));}
    case MemoryOp::download_collect_batch:{
      // Reserve all response storage before the first destructive collect.
      // In streaming mode each record owns its final wire bytes; moving
      // it to the mailbox avoids a second large buffer or assembly copy.
      Frame result{{memory_reply_opcode,id,static_cast<std::uint32_t>(download_reply_size)},
        std::vector<std::uint8_t>(sink?4:download_reply_size)};
      std::array<Frame,download_collect_batch_limit> pieces{};
      if(sink){
        for(std::size_t i=0;i<download_count;++i)pieces[i].payload.resize(4+static_cast<std::size_t>(downloads[i].bytes));
        if(!(*sink)(std::move(result),ResponsePiece::collection_begin))return {};
      }
      std::size_t pos=4;bool stopped=false;
      for(std::size_t i=0;i<download_count;++i){
        auto req=downloads[i];auto n=static_cast<std::size_t>(req.bytes);
        auto record=sink?std::span(pieces[i].payload):std::span(result.payload).subspan(pos,4+n);
        auto part=record.subspan(4,n);
        std::uint32_t status=submission_skipped;
        if(!stopped){
          auto rc=session_->collect_download(req.id,part);
          if(rc>MemoryStatus::not_ready)rc=MemoryStatus::driver_error;
          status=static_cast<std::uint32_t>(rc);stopped=rc!=MemoryStatus::ok;
          if(stopped)std::fill(part.begin(),part.end(),0);
        }
        for(unsigned j=0;j<4;++j)record[j]=static_cast<std::uint8_t>(status>>(24-8*j));
        if(sink&&!(*sink)(std::move(pieces[i]),ResponsePiece::collection_body))return {};
        pos+=4+n;
      }
      if(sink)return Frame{};
      return result;
    }
    case MemoryOp::download_collect:{
      // Allocate the final wire body before consuming the one-shot ID.
      // Avoid the old second allocation/copy in reply().
      auto n=static_cast<std::size_t>(get(b,8));
      Frame result{{memory_reply_opcode,id,static_cast<std::uint32_t>(4+n)},std::vector<std::uint8_t>(4+n)};
      auto rc=session_->collect_download(get(b,0),std::span(result.payload).subspan(4));
      if(rc!=MemoryStatus::ok){result.payload.resize(4);result.header.payload_size=4;}
      auto status=static_cast<std::uint32_t>(rc);
      for(unsigned j=0;j<4;++j)result.payload[j]=static_cast<std::uint8_t>(status>>(24-8*j));
      return result;
    }
    case MemoryOp::transfer_query:return reply(id,session_->query_transfer(get(b,0)));
    case MemoryOp::transfer_query_batch:{
      std::array<std::uint64_t,MemorySession::transfer_query_batch_limit> ids{};
      std::array<MemoryStatus,MemorySession::transfer_query_batch_limit> results{};
      const auto count=b.size()/8;
      for(std::size_t i=0;i<count;++i)ids[i]=get(b,i*8);
      auto rc=session_->query_transfers(std::span(ids).first(count),std::span(results).first(count));
      std::vector<std::uint8_t> data;
      if(rc==MemoryStatus::ok)for(std::size_t i=0;i<count;++i)put(data,static_cast<std::uint32_t>(results[i]),4);
      return reply(id,rc,std::move(data));
    }
    case MemoryOp::upload_async:{
      std::uint64_t receipt=0;const bool tracked=(caps_.features&feature_transfer_receipts)!=0;
      auto status=session_->upload_async(get(b,0),get(b,8),std::span<const std::uint8_t>(b).subspan(24),get(b,16),tracked?&receipt:nullptr);
      return reply(id,status,tracked?words({receipt}):std::vector<std::uint8_t>{});
    }
    case MemoryOp::copy_async:{
      std::uint64_t receipt=0;const bool tracked=(caps_.features&feature_transfer_receipts)!=0;
      auto status=session_->copy_async(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32),get(b,40),tracked?&receipt:nullptr);
      return reply(id,status,tracked?words({receipt}):std::vector<std::uint8_t>{});
    }
    case MemoryOp::stream_create:case MemoryOp::event_create:{
      auto a=session_->create_sync(op==MemoryOp::stream_create?SyncKind::stream:SyncKind::event);
      return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::stream_destroy:return reply(id,session_->destroy_sync(SyncKind::stream,get(b,0)));
    case MemoryOp::event_destroy:return reply(id,session_->destroy_sync(SyncKind::event,get(b,0)));
    case MemoryOp::stream_sync:return reply(id,session_->synchronize(SyncKind::stream,get(b,0)));
    case MemoryOp::event_sync:return reply(id,session_->synchronize(SyncKind::event,get(b,0)));
    case MemoryOp::stream_query:return reply(id,session_->query(SyncKind::stream,get(b,0)));
    case MemoryOp::event_query:return reply(id,session_->query(SyncKind::event,get(b,0)));
    case MemoryOp::event_record:return reply(id,session_->record(get(b,0),get(b,8)));
    case MemoryOp::stream_wait_event:return reply(id,session_->wait_event(get(b,0),get(b,8)));
    case MemoryOp::context_sync:return reply(id,session_->synchronize_context());
    case MemoryOp::peer_channel_probe:return reply(id,peer_->probe_channel(get(b,0),get(b,8)==1));
    case MemoryOp::peer_channel_reset:return reply(id,peer_->reset_channel(get(b,0),get(b,8)==1));
    case MemoryOp::peer_ipc_stats:{auto s=peer_->ipc_stats();return reply(id,MemoryStatus::ok,words({s.exported_bytes,s.imported_bytes}));}
    case MemoryOp::peer_route_stats_v2:case MemoryOp::peer_route_stats:{
      auto target=get(b,0);
      if(!(peer_->directory().allowed&peer_bit(target)))return reply(id,MemoryStatus::invalid);
      auto stats=peer_->route_stats(target);
      const bool v2=op==MemoryOp::peer_route_stats_v2;
      std::vector<std::uint8_t> data;data.reserve(v2?peer_route_stats_v2_bytes:peer_route_stats_bytes);
      for(const auto* direction:{&stats.outgoing,&stats.incoming}){
        for(std::size_t j=0;j<(v2?peer_route_count:3);++j){auto sample=direction->routes[j];put(data,sample.transfers);put(data,sample.bytes);put(data,sample.elapsed_ns);}
        put(data,direction->rdma_fallbacks);put(data,direction->policy_tls);
        if(v2){put(data,direction->gdr_fallbacks);put(data,direction->policy_bypass_gdr);}
      }
      return reply(id,MemoryStatus::ok,std::move(data));
    }
    case MemoryOp::peer_locality:return reply(id,MemoryStatus::ok,words({peer_->local_members()}));
    case MemoryOp::peer_directory:{auto dir=peer_->directory();return reply(id,MemoryStatus::ok,words({dir.id,dir.allowed}));}
    case MemoryOp::peer_stats:{auto s=peer_->stats();return reply(id,MemoryStatus::ok,words({s.handshakes,s.reuses,s.bytes}));}
    case MemoryOp::peer_link_samples:{
      auto table=peer_->link_samples();std::vector<std::uint8_t> data;data.reserve(peer_link_table_bytes);
      for(auto s:table){put(data,s.samples);put(data,s.bytes);put(data,s.admission_ns);put(data,s.payload_ns);}
      return reply(id,MemoryStatus::ok,std::move(data));
    }
    case MemoryOp::nvlink_topology:{
      DeviceUuid target{};std::copy_n(b.begin(),target.size(),target.begin());NvlinkTopology value{};
      auto status=session_->nvlink_topology(target,value);if(status!=MemoryStatus::ok)return reply(id,status);
      std::vector<std::uint8_t> data;data.reserve(24);
      for(auto v:{value.inspected,value.active,value.classified,value.switch_links,value.peer_links,static_cast<std::uint32_t>(value.target_present)})put(data,v,4);
      return reply(id,status,std::move(data));
    }
    case MemoryOp::gpu_topology:{
      DeviceUuid target{};std::copy_n(b.begin(),target.size(),target.begin());GpuTopology value{};
      auto status=session_->gpu_topology(target,value);if(status!=MemoryStatus::ok)return reply(id,status);
      std::vector<std::uint8_t> data;data.reserve(24);
      for(auto v:{value.numa,value.pcie_width,value.pcie_mgtps,value.peer_access,value.performance_rank,value.native_atomics})put(data,v,4);
      return reply(id,status,std::move(data));
    }
    case MemoryOp::gpu_location:{
      GpuLocation location{};auto status=session_->gpu_location(location);
      if(status!=MemoryStatus::ok)return reply(id,status);
      std::vector<std::uint8_t> data(location.uuid.begin(),location.uuid.end());
      data.insert(data.end(),location.pci_bus_id.begin(),location.pci_bus_id.end());
      return reply(id,status,std::move(data));
    }
    case MemoryOp::peer_prepare_reuse:case MemoryOp::peer_prepare_from:case MemoryOp::peer_prepare:{
      // Reserve reply storage before creating the listening endpoint.
      std::vector<std::uint8_t> data;data.reserve(34);PeerTicket ticket{};
      auto status=peer_->prepare(*session_,get(b,0),get(b,8),get(b,16),ticket,op==MemoryOp::peer_prepare?0:get(b,24),op==MemoryOp::peer_prepare_reuse,b.size()==40&&(get(b,32)&1),b.size()==40&&(get(b,32)&2),b.size()==40&&(get(b,32)&4),b.size()==40&&(get(b,32)&8),b.size()==40&&(get(b,32)&16),b.size()==40&&(get(b,32)&32),b.size()==40&&(get(b,32)&64));
      if(status!=MemoryStatus::ok)return reply(id,status);
      put(data,ticket.port,2);data.insert(data.end(),ticket.token.begin(),ticket.token.end());
      return reply(id,status,std::move(data));
    }
    case MemoryOp::peer_receive:return reply(id,ordered_peer([&]{
      if(!pump||!peer_stream||!peer_side_work_enabled(caps_))return peer_->receive(*session_);
      return peer_->receive_with_progress(*session_,side_progress);
    }));
    case MemoryOp::peer_send_reuse:case MemoryOp::peer_send_to:case MemoryOp::peer_send:{
      PeerTicket ticket{};ticket.port=static_cast<std::uint16_t>(get(b,24,2));
      std::copy_n(b.begin()+26,ticket.token.size(),ticket.token.begin());
      return reply(id,ordered_peer([&]{
        const auto destination=op==MemoryOp::peer_send?0:get(b,58);
        const bool reuse=op==MemoryOp::peer_send_reuse;
        if(pump&&peer_stream&&peer_send_side_work_enabled(caps_))
          return peer_->send_with_progress(*session_,get(b,0),get(b,8),get(b,16),ticket,destination,reuse,side_progress);
        return peer_->send(*session_,get(b,0),get(b,8),get(b,16),ticket,destination,reuse);
      }));
    }
    case MemoryOp::peer_cancel:peer_->cancel();return reply(id,MemoryStatus::ok);
    case MemoryOp::reduce_f32_prepare:return reply(id,session_->prepare_reduce_f32());
    case MemoryOp::reduce_f32_add:return reply(id,session_->reduce_add_f32(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32)));
    case MemoryOp::reduce_f32_async:{
      std::uint64_t receipt=0;
      auto rc=session_->reduce_add_f32_async(get(b,0),get(b,8),get(b,16),get(b,24),get(b,32),get(b,40),&receipt);
      if(rc==MemoryStatus::ok&&!receipt)return {};
      return reply(id,rc,words({receipt}));
    }
    case MemoryOp::module_image_load:{
      auto a=session_->load_image(static_cast<ImageKind>(get(b,0,4)),std::span<const std::uint8_t>(b).subspan(4));return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::module_load:{
      auto a=session_->load_ptx({reinterpret_cast<const char*>(b.data()),b.size()});return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::module_unload:return reply(id,session_->unload_module(get(b,0)));
    case MemoryOp::function_get:{
      auto a=session_->get_function(get(b,0),{reinterpret_cast<const char*>(b.data()+8),b.size()-8});return reply(id,a.status,words({a.handle}));
    }
    case MemoryOp::function_param_info:{
      ParameterInfo info{};auto s=session_->parameter_info(get(b,0),static_cast<std::size_t>(get(b,8)),info);
      return reply(id,s,words({info.offset,info.size}));
    }
    case MemoryOp::function_release:return reply(id,session_->release_function(get(b,0)));
    case MemoryOp::kernel_launch:{
      LaunchShape shape{};for(unsigned i=0;i<3;++i){shape.grid[i]=static_cast<std::uint32_t>(get(b,16+4*i,4));shape.block[i]=static_cast<std::uint32_t>(get(b,28+4*i,4));}
      shape.shared_bytes=static_cast<std::uint32_t>(get(b,40,4));
      std::vector<KernelArg> args;
      for(std::size_t pos=48;pos<b.size();pos+=20)args.push_back({static_cast<ArgKind>(get(b,pos,4)),get(b,pos+4),get(b,pos+12)});
      for(auto a:args)if((a.kind==ArgKind::u8||a.kind==ArgKind::u16)&&!(caps_.features&feature_small_scalar))return {};
      return reply(id,session_->launch(get(b,0),get(b,8),shape,args));
    }
    case MemoryOp::close:{
      if(peer_){peer_->cancel();auto rc=peer_->reclaim_direct(true);if(rc!=MemoryStatus::ok)return {};}
      session_.reset();closed_=true;return reply(id,MemoryStatus::ok);
    }
    default:return {};
  }
}
}
