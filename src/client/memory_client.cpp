// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include <rinfabric/optimization_policy.hpp>
#include <rinfabric/async_upload_chunks.hpp>
#include "../protocol/memory_wire.hpp"
#include <utility>
#include <algorithm>
#include <limits>
#include <thread>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <cstdio>
#include <sstream>
#include <locale>
namespace rinfabric {
using namespace memory_wire;
std::string RpcMetrics::json()const{
  std::ostringstream out;out.imbue(std::locale::classic());
  out<<"{\"schema\":1";
  auto field=[&](const char* name,std::uint64_t value){out<<",\""<<name<<"\":"<<value;};
  field("requests",requests);field("tx_frames",tx_frames);field("rx_frames",rx_frames);
  field("tx_bytes",tx_bytes);field("rx_bytes",rx_bytes);
  field("io_errors",io_errors);field("status_errors",status_errors);field("invalid_batch_replies",invalid_batch_replies);
  field("total_ns",total_ns);field("max_ns",max_ns);
  field("submission_batches",submission_batches);field("submission_records",submission_records);
  field("submission_ok",submission_ok);field("submission_skipped",submission_skipped);
  field("collection_batches",collection_batches);field("collection_records",collection_records);
  field("collection_ok",collection_ok);field("collection_bytes",collection_bytes);
  field("collection_partial",collection_partial);field("collection_not_ready",collection_not_ready);
  field("pipeline_windows",pipeline_windows);field("pipeline_requests",pipeline_requests);
  field("pipeline_peak_inflight",pipeline_peak_inflight);field("pipeline_failures",pipeline_failures);
  field("upload_window_ok_bytes",upload_window_ok_bytes);field("upload_window_skipped",upload_window_skipped);
  field("read_scheduler_windows",read_scheduler_windows);field("read_scheduler_reordered",read_scheduler_reordered);
  field("read_scheduler_request_peak",read_scheduler_request_peak);field("read_scheduler_reply_peak",read_scheduler_reply_peak);
  field("read_response_groups",read_response_groups);field("read_response_records",read_response_records);
  field("read_stream_groups",read_stream_groups);
  field("tls_exchange_windows",tls_exchange_windows);field("tls_exchange_failures",tls_exchange_failures);
  field("staged_scatter_batches",staged_scatter_batches);field("staged_scatter_upload_bytes",staged_scatter_upload_bytes);
  field("submission_stream_batches",submission_stream_batches);
  field("copy_graph_batches",copy_graph_batches);field("copy_graph_nodes",copy_graph_nodes);field("copy_graph_waves",copy_graph_waves);
  field("submission_graph_batches",submission_graph_batches);field("submission_graph_nodes",submission_graph_nodes);field("submission_graph_waves",submission_graph_waves);
  field("collection_direct_batches",collection_direct_batches);field("collection_direct_bytes",collection_direct_bytes);
  field("collection_stream_batches",collection_stream_batches);
  field("bulk_windows",bulk_windows);field("bulk_upload_bytes",bulk_upload_bytes);field("bulk_download_bytes",bulk_download_bytes);
  field("bulk_skipped",bulk_skipped);field("bulk_tx_peak",bulk_tx_peak);field("bulk_rx_peak",bulk_rx_peak);
  out<<",\"latency_bins\":[";
  for(std::size_t i=0;i<latency_bins.size();++i){if(i)out<<',';out<<latency_bins[i];}
  out<<"]}";return out.str();
}
RemoteMemory::RemoteMemory(std::unique_ptr<TlsStream> s,Capabilities c,std::uint32_t first_request):stream_(std::move(s)),caps_(c),next_(first_request>=2?first_request:0){
  const auto* value=std::getenv("RINFABRIC_RPC_METRICS");report_metrics_=value&&std::strcmp(value,"1")==0;
  // Compact batch RPCs beat one frame per command/query in the ordinary
  // case. Those experimental alternatives are force-only; the default
  // chooses the smaller wire representation.
  prefer_query_pipeline_=optimization_enabled("RINFABRIC_RPC_QUERY_PIPELINE",false);
  prefer_read_pipeline_=optimization_enabled("RINFABRIC_RPC_READ_PIPELINE");
  prefer_write_pipeline_=optimization_enabled("RINFABRIC_RPC_WRITE_PIPELINE");
  prefer_copy_window_=optimization_enabled("RINFABRIC_RPC_COPY_WINDOW",false);
  prefer_command_window_=optimization_enabled("RINFABRIC_RPC_COMMAND_WINDOW",false);
  prefer_read_scheduler_=optimization_enabled("RINFABRIC_RPC_READ_SCHEDULER");
  prefer_tls_exchange_=optimization_enabled("RINFABRIC_RPC_TLS_EXCHANGE");
  prefer_submission_stream_=optimization_enabled("RINFABRIC_RPC_SUBMISSION_STREAM");
  prefer_collection_stream_=optimization_enabled("RINFABRIC_RPC_COLLECTION_STREAM");
  prefer_bulk_window_=optimization_enabled("RINFABRIC_RPC_BULK_WINDOW");
  force_bulk_window_=optimization_enabled("RINFABRIC_RPC_BULK_WINDOW",false);
}
void RemoteMemory::set_cancellation(std::shared_ptr<const IoCancellation> token)noexcept{
  if(stream_)stream_->set_cancellation(std::move(token));
}
RemoteMemory::~RemoteMemory(){
  if(report_metrics_)try{
    auto json=metrics_.json();std::fprintf(stderr,"RINFABRIC_RPC_METRICS %s\n",json.c_str());
  }catch(...){} // Diagnostics must never change teardown semantics.
}
MemoryReply RemoteMemory::call(MemoryOp op,std::vector<std::uint8_t> b,std::size_t expected,TcpDeadline deadline,std::size_t records){
  MemoryReply r;
  if(peer_receipt_&&op!=MemoryOp::peer_completion&&op!=MemoryOp::peer_side_work){r.io=IoStatus::ok;r.status=MemoryStatus::limit;return r;}
  if(!stream_||!enabled(caps_)||!next_||b.size()>caps_.frame_limit){r.io=IoStatus::invalid_frame;return r;}
  if(op==MemoryOp::context_reset && !(caps_.features&feature_context_reset)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::memory_info && !(caps_.features&feature_memory_info)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if((op==MemoryOp::stream_query||op==MemoryOp::event_query)&&!(caps_.features&feature_sync_query)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if((op==MemoryOp::download_async||op==MemoryOp::download_collect)&&(!(caps_.features&feature_async_d2h)||!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query))){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::staging_cancel&&(!(caps_.features&feature_staging_control)||!(caps_.features&feature_staging_reserve)||!(caps_.features&(feature_async_h2d|feature_async_d2h)))){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if((op==MemoryOp::staging_reserve||op==MemoryOp::staging_cancel)&&(!(caps_.features&feature_staging_reserve)||!(caps_.features&feature_transfer_credits)||!(caps_.features&feature_sync_query)||!(caps_.features&feature_async_d2d))){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::transfer_credits&&(!(caps_.features&feature_transfer_credits)||!(caps_.features&feature_sync_query)||!(caps_.features&feature_async_d2d)||!(caps_.features&(feature_async_h2d|feature_async_d2h)))){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::upload_async&&(!(caps_.features&feature_async_h2d)||!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query))){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::collection_stream&&!collection_stream_enabled(caps_)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::download_collect_batch&&(caps_.features&download_collect_batch_features)!=download_collect_batch_features){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::transfer_query_batch&&!(caps_.features&feature_transfer_query_batch)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::submission_graph&&!submission_graph_enabled(caps_)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::copy_graph&&!copy_graph_enabled(caps_)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::submission_stream&&!submission_stream_enabled(caps_)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if((op==MemoryOp::submission_batch||op==MemoryOp::submission_batch_v2)&&(caps_.features&submission_batch_features)!=submission_batch_features){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::submission_batch_v2&&!(caps_.features&feature_submission_batch_v2)){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if((op==MemoryOp::transfer_query||op==MemoryOp::transfer_query_batch)&&(!(caps_.features&feature_transfer_receipts)||!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query))){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(op==MemoryOp::copy_async&&(!(caps_.features&feature_async_d2d)||!(caps_.features&feature_sync_query))){r.io=IoStatus::ok;r.status=MemoryStatus::unavailable;return r;}
  if(static_cast<std::uint32_t>(op)>=40 && !(caps_.features&feature_sync)){r.io=IoStatus::invalid_frame;return r;}
  if(static_cast<std::uint32_t>(op)>=49 && static_cast<std::uint32_t>(op)<=55 && (caps_.features&(feature_sync|feature_kernel))!=(feature_sync|feature_kernel)){r.io=IoStatus::invalid_frame;return r;}
  if(op==MemoryOp::module_image_load && !(caps_.features&feature_binary_module)){r.io=IoStatus::invalid_frame;return r;}
  if(op==MemoryOp::function_param_info && !(caps_.features&feature_param_info)){r.io=IoStatus::invalid_frame;return r;}
  ++metrics_.requests;
  if(op==MemoryOp::submission_batch||op==MemoryOp::submission_batch_v2||op==MemoryOp::submission_stream){++metrics_.submission_batches;metrics_.submission_records+=records;}
  if(op==MemoryOp::submission_stream)++metrics_.submission_stream_batches;
  if(op==MemoryOp::download_collect_batch||op==MemoryOp::collection_stream){++metrics_.collection_batches;metrics_.collection_records+=records;}
  if(op==MemoryOp::collection_stream)++metrics_.collection_stream_batches;
  struct Sample {
    RpcMetrics& m;MemoryReply& r;
    std::chrono::steady_clock::time_point start=std::chrono::steady_clock::now();
    ~Sample(){
      auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count());
      m.total_ns+=ns;m.max_ns=std::max(m.max_ns,ns);
      ++m.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
      if(r.io!=IoStatus::ok)++m.io_errors;
      else if(r.status!=MemoryStatus::ok)++m.status_errors;
    }
  } sample{metrics_,r};
  auto id=next_++;stream_->set_deadline(deadline);
  Frame f{{static_cast<std::uint32_t>(op),id,static_cast<std::uint32_t>(b.size())},std::move(b)};
  r.io=write_frame(*stream_,f,caps_.frame_limit);
  if(r.io==IoStatus::ok){
    ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+f.payload.size();
    r.io=read_frame(*stream_,f,caps_.frame_limit);
    if(r.io==IoStatus::ok){++metrics_.rx_frames;metrics_.rx_bytes+=header_size+f.payload.size();}
  }
  if(r.io!=IoStatus::ok){stream_.reset();return r;}
  if(f.header.opcode!=memory_reply_opcode||f.header.request_id!=id||f.payload.size()<4||get(f.payload,0,4)>static_cast<unsigned>(MemoryStatus::staging_busy)){
    r.io=IoStatus::invalid_frame;stream_.reset();return r;
  }
  r.status=static_cast<MemoryStatus>(get(f.payload,0,4));
  if(r.status==MemoryStatus::staging_busy&&(op!=MemoryOp::staging_reserve||!(caps_.features&feature_staging_control))){r.io=IoStatus::invalid_frame;stream_.reset();return r;}
  if(r.status==MemoryStatus::not_ready&&op!=MemoryOp::peer_completion&&op!=MemoryOp::collective_release&&(!(caps_.features&feature_sync_query)||(op!=MemoryOp::stream_query&&op!=MemoryOp::event_query&&!(op==MemoryOp::transfer_query&&(caps_.features&feature_transfer_receipts))&&!(op==MemoryOp::download_collect&&(caps_.features&feature_async_d2h))&&(!(caps_.features&feature_async_d2d)||(op!=MemoryOp::free&&op!=MemoryOp::stream_destroy))))){r.io=IoStatus::invalid_frame;stream_.reset();return r;}
  if(f.payload.size()!=4+(r.status==MemoryStatus::ok?expected:0)){r.io=IoStatus::invalid_frame;stream_.reset();return r;}
  if(r.status==MemoryStatus::ok){
    if((op==MemoryOp::upload_async||op==MemoryOp::copy_async||op==MemoryOp::reduce_f32_async)&&(caps_.features&feature_transfer_receipts)){
      r.handle=get(f.payload,4);
      if(op!=MemoryOp::copy_async&&!r.handle){r.io=IoStatus::invalid_frame;stream_.reset();}
    }else if(op==MemoryOp::peer_side_work||op==MemoryOp::peer_start||op==MemoryOp::peer_start_ordered||op==MemoryOp::download_async||op==MemoryOp::collective_acquire||op==MemoryOp::allocate||op==MemoryOp::stream_create||op==MemoryOp::event_create||op==MemoryOp::module_load||op==MemoryOp::function_get||op==MemoryOp::module_image_load){r.handle=get(f.payload,4);if(!r.handle){r.io=IoStatus::invalid_frame;stream_.reset();}}
    else if(op==MemoryOp::peer_route_stats_v2||op==MemoryOp::peer_route_stats||op==MemoryOp::peer_ipc_stats||op==MemoryOp::peer_locality||op==MemoryOp::nvlink_topology||op==MemoryOp::gpu_topology||op==MemoryOp::gpu_location||op==MemoryOp::peer_link_samples||op==MemoryOp::peer_stats||op==MemoryOp::peer_prepare_reuse||op==MemoryOp::peer_directory||op==MemoryOp::peer_prepare_from||op==MemoryOp::peer_prepare||op==MemoryOp::submission_graph||op==MemoryOp::copy_graph||op==MemoryOp::collection_stream||op==MemoryOp::download_collect_batch||op==MemoryOp::download_collect||op==MemoryOp::download||op==MemoryOp::collective_download||op==MemoryOp::function_param_info||op==MemoryOp::memory_info||op==MemoryOp::transfer_credits||op==MemoryOp::transfer_query_batch||op==MemoryOp::submission_batch||op==MemoryOp::submission_batch_v2||op==MemoryOp::submission_stream)r.data.assign(f.payload.begin()+4,f.payload.end());
  }
  return r;
}
MemoryReply RemoteMemory::reset_context(TcpDeadline d){return call(MemoryOp::context_reset,{},0,d);}
MemoryReply RemoteMemory::cancel_staging_wait(TcpDeadline d){return call(MemoryOp::staging_cancel,{},0,d);}
MemoryReply RemoteMemory::query_transfer(std::uint64_t receipt,TcpDeadline d){
  if(!receipt)return {IoStatus::ok,MemoryStatus::invalid};
  return call(MemoryOp::transfer_query,words({receipt}),0,d);
}
// Called only after read_pipeline_window validates the entire logical window.
// A single TLS owner alternates bounded small writes with reads. This is
// not a full-duplex bulk transport: no large outgoing bodies are permitted.
MemoryReply RemoteMemory::read_credit_window(MemoryOp op,std::span<const ReadRequest> reads,TcpDeadline d,const ReadSink& sink){
  using Clock=std::chrono::steady_clock;
  const bool query=op==MemoryOp::transfer_query;
  struct Slot {
    Frame request{},response{};
    Clock::time_point start{};
    std::size_t tx=0,rx=0;
    bool sent=false,received=false;
  };
  std::array<Slot,query_pipeline_window> slots{};
  std::size_t issued=0,published=0,awaiting=0,tx_charge=0,rx_charge=0;
  auto sample=[&](Slot& slot,IoStatus io,MemoryStatus status){
    auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-slot.start).count());
    metrics_.total_ns+=ns;metrics_.max_ns=std::max(metrics_.max_ns,ns);
    ++metrics_.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
    if(io!=IoStatus::ok)++metrics_.io_errors;else if(status!=MemoryStatus::ok)++metrics_.status_errors;
  };
  auto fail=[&](IoStatus io,MemoryStatus status=MemoryStatus::driver_error)->MemoryReply{
    ++metrics_.pipeline_failures;
    for(auto& slot:slots)if(slot.sent&&!slot.received)sample(slot,io,status);
    stream_.reset();return {io,status};
  };
  try{
    if(Clock::now()>=d)return fail(IoStatus::timeout);
    const auto first=next_;
    for(std::size_t i=0;i<reads.size();++i){
      auto& slot=slots[i];auto w=reads[i].words;
      auto b=query?words({w[0]}):words({w[0],w[1],w[2]});
      slot.tx=header_size+b.size();slot.rx=header_size+4+reads[i].expected;
      if(slot.tx>read_scheduler_request_budget||slot.rx>read_scheduler_reply_budget)
        return {IoStatus::ok,MemoryStatus::invalid};
      slot.request={{static_cast<std::uint32_t>(op),first+static_cast<std::uint32_t>(i),static_cast<std::uint32_t>(b.size())},std::move(b)};
    }
    stream_->set_deadline(d);++metrics_.pipeline_windows;++metrics_.read_scheduler_windows;
    const bool grouped=read_response_window_enabled(caps_);
    const bool streaming=read_stream_window_enabled(caps_);
    while(published<reads.size()){
      if(grouped&&awaiting==0){
        if(issued!=published)return fail(IoStatus::invalid_frame);
        const auto base=issued;
        const std::size_t record=query?8:24;
        std::size_t count=0,tx=0,rx=0;
        while(base+count<reads.size()){
          const auto& slot=slots[base+count];
          if(slot.tx>read_scheduler_request_budget-tx||slot.rx>read_scheduler_reply_budget-rx||
             read_response_window_header+(count+1)*record>caps_.frame_limit)break;
          tx+=slot.tx;rx+=slot.rx;++count;
        }
        if(!count)return fail(IoStatus::invalid_frame);
        std::vector<std::uint8_t> payload;payload.reserve(read_response_window_header+count*record);
        put(payload,static_cast<std::uint32_t>(op),4);put(payload,count,4);
        for(std::size_t i=base;i<base+count;++i)
          payload.insert(payload.end(),slots[i].request.payload.begin(),slots[i].request.payload.end());
        Frame envelope{{static_cast<std::uint32_t>(streaming?MemoryOp::read_stream_window:MemoryOp::read_response_window),
          slots[base].request.header.request_id,static_cast<std::uint32_t>(payload.size())},std::move(payload)};
        tx_charge+=tx;rx_charge+=rx;
        metrics_.read_scheduler_request_peak=std::max(metrics_.read_scheduler_request_peak,static_cast<std::uint64_t>(tx_charge));
        metrics_.read_scheduler_reply_peak=std::max(metrics_.read_scheduler_reply_peak,static_cast<std::uint64_t>(rx_charge));
        const auto start=Clock::now();
        for(std::size_t i=base;i<base+count;++i){slots[i].start=start;slots[i].sent=true;}
        issued+=count;awaiting+=count;next_+=static_cast<std::uint32_t>(count);
        ++metrics_.requests;metrics_.pipeline_requests+=count;
        ++metrics_.read_response_groups;metrics_.read_response_records+=count;
        if(streaming)++metrics_.read_stream_groups;
        auto io=write_frame(*stream_,envelope,caps_.frame_limit);
        if(io!=IoStatus::ok)return fail(io);
        ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+envelope.payload.size();
        metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(awaiting));
      }
      while(!grouped&&issued<reads.size()){
        auto& slot=slots[issued];
        if(slot.tx>read_scheduler_request_budget-tx_charge||slot.rx>read_scheduler_reply_budget-rx_charge)break;
        tx_charge+=slot.tx;rx_charge+=slot.rx;
        metrics_.read_scheduler_request_peak=std::max(metrics_.read_scheduler_request_peak,static_cast<std::uint64_t>(tx_charge));
        metrics_.read_scheduler_reply_peak=std::max(metrics_.read_scheduler_reply_peak,static_cast<std::uint64_t>(rx_charge));
        slot.start=Clock::now();slot.sent=true;++issued;++awaiting;++next_;
        ++metrics_.requests;++metrics_.pipeline_requests;
        auto io=write_frame(*stream_,slot.request,caps_.frame_limit);
        if(io!=IoStatus::ok)return fail(io);
        ++metrics_.tx_frames;metrics_.tx_bytes+=slot.tx;
        metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(awaiting));
      }
      if(!awaiting)return fail(IoStatus::invalid_frame);
      // Route on the authenticated header before allocating a body.
      WireHeader header{};auto io=stream_->read_exact(header);
      if(io!=IoStatus::ok)return fail(io);
      auto decoded=decode(header);
      if(!decoded||decoded->opcode!=memory_reply_opcode||decoded->request_id<first)
        return fail(IoStatus::invalid_frame);
      const auto i=static_cast<std::size_t>(decoded->request_id-first);
      if(i>=issued||i<published||slots[i].received||decoded->payload_size<4||
         decoded->payload_size>4+reads[i].expected)return fail(IoStatus::invalid_frame);
      auto& slot=slots[i];
      slot.response.header=*decoded;slot.response.payload.resize(decoded->payload_size);
      io=stream_->read_exact(slot.response.payload);
      if(io!=IoStatus::ok)return fail(io);
      ++metrics_.rx_frames;metrics_.rx_bytes+=header_size+decoded->payload_size;
      auto raw=get(slot.response.payload,0,4);
      if(raw>static_cast<unsigned>(query?MemoryStatus::not_ready:MemoryStatus::limit))return fail(IoStatus::invalid_frame);
      auto status=static_cast<MemoryStatus>(raw);
      if(decoded->payload_size!=4+(status==MemoryStatus::ok?reads[i].expected:0))return fail(IoStatus::invalid_frame);
      if(i!=published)++metrics_.read_scheduler_reordered;
      sample(slot,IoStatus::ok,status);slot.received=true;--awaiting;
      // Keep credits charged for an out-of-order response until its prefix
      // can be committed. This bounds both inflight and buffered bytes.
      while(published<issued&&slots[published].received){
        auto& ready=slots[published];
        auto rc=static_cast<MemoryStatus>(get(ready.response.payload,0,4));
        if(rc!=MemoryStatus::ok&&(!query||(rc!=MemoryStatus::not_ready&&rc!=MemoryStatus::invalid)))
          return fail(IoStatus::error,rc);
        sink(published,rc,std::span<const std::uint8_t>(ready.response.payload).subspan(4));
        tx_charge-=ready.tx;rx_charge-=ready.rx;
        ready.response=Frame{};ready.request=Frame{};++published;
      }
    }
  }catch(...){return fail(IoStatus::error);}
  return {IoStatus::ok,MemoryStatus::ok};
}
// Shared bounded transport for read-only query/download requests. No
// mutating or destructive opcodes: a FIFO server may execute a sent suffix
// even if the first request fails. Only one connection owner enters here.
MemoryReply RemoteMemory::read_pipeline_window(MemoryOp op,std::span<const ReadRequest> reads,TcpDeadline d,const ReadSink& sink){
  const bool query=op==MemoryOp::transfer_query;
  const bool scoped=op==MemoryOp::collective_download;
  if((scoped&&!collective_host_window_enabled(caps_))||(!query&&!scoped&&op!=MemoryOp::download)||reads.empty()||reads.size()>query_pipeline_window||!sink||
     !stream_||!enabled(caps_)||!next_||reads.size()-1>std::numeric_limits<std::uint32_t>::max()-next_)
    return {IoStatus::invalid_frame,MemoryStatus::invalid};
  const auto feature=query?query_pipeline_features:feature_read_pipeline|feature_memory;
  if((caps_.features&feature)!=feature)return {IoStatus::ok,MemoryStatus::unavailable};
  std::size_t budget=0;
  for(auto req:reads){
    if(!req.words[0]||(query?(req.expected||req.words[1]||req.words[2]):
       (!req.expected||req.expected!=req.words[2]||req.expected>read_pipeline_chunk||
        req.expected>caps_.frame_limit-4||req.expected>std::numeric_limits<std::uint64_t>::max()-req.words[1]))||
       req.expected>read_pipeline_payload_budget-budget)return {IoStatus::ok,MemoryStatus::invalid};
    budget+=req.expected;
  }
  if(prefer_read_scheduler_&&read_scheduler_enabled(caps_))return read_credit_window(op,reads,d,sink);
  using Clock=std::chrono::steady_clock;
  std::array<Frame,query_pipeline_window> requests{};
  std::array<Clock::time_point,query_pipeline_window> starts{};
  std::size_t attempted=0,received=0;
  auto sample=[&](std::size_t i,IoStatus io,MemoryStatus status){
    auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-starts[i]).count());
    metrics_.total_ns+=ns;metrics_.max_ns=std::max(metrics_.max_ns,ns);
    ++metrics_.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
    if(io!=IoStatus::ok)++metrics_.io_errors;
    else if(status!=MemoryStatus::ok)++metrics_.status_errors;
  };
  auto fail=[&](IoStatus io,MemoryStatus status=MemoryStatus::driver_error)->MemoryReply{
    ++metrics_.pipeline_failures;
    for(std::size_t i=received;i<attempted;++i)sample(i,io,status);
    stream_.reset();return {io,status};
  };
  try{
    if(Clock::now()>=d)return fail(IoStatus::timeout);
    for(std::size_t i=0;i<reads.size();++i){
      auto w=reads[i].words;
      auto payload=query?words({w[0]}):words({w[0],w[1],w[2]});
      requests[i]={{static_cast<std::uint32_t>(op),next_+static_cast<std::uint32_t>(i),static_cast<std::uint32_t>(payload.size())},std::move(payload)};
    }
    // Small request side (<=352 application bytes). Response payload
    // budget <=8 MiB, but read one frame at a time, not a full window.
    stream_->set_deadline(d);++metrics_.pipeline_windows;
    for(std::size_t i=0;i<reads.size();++i){
      starts[i]=Clock::now();++attempted;++next_;++metrics_.requests;++metrics_.pipeline_requests;
      auto io=write_frame(*stream_,requests[i],caps_.frame_limit);
      if(io!=IoStatus::ok)return fail(io);
      ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+requests[i].payload.size();
      metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(i+1));
    }
    for(std::size_t i=0;i<reads.size();++i){
      Frame reply{};
      // Bound the actual allocation by this request, not just the
      // connection-wide maximum. A larger reply is a protocol error.
      auto io=read_frame(*stream_,reply,static_cast<std::uint32_t>(4+reads[i].expected));
      if(io!=IoStatus::ok)return fail(io);
      ++metrics_.rx_frames;metrics_.rx_bytes+=header_size+reply.payload.size();
      if(reply.header.opcode!=memory_reply_opcode||reply.header.request_id!=requests[i].header.request_id||
         reply.payload.size()<4)return fail(IoStatus::invalid_frame);
      auto raw=get(reply.payload,0,4);
      if(raw>static_cast<unsigned>(query?MemoryStatus::not_ready:MemoryStatus::limit))return fail(IoStatus::invalid_frame);
      auto status=static_cast<MemoryStatus>(raw);
      if(reply.payload.size()!=4+(status==MemoryStatus::ok?reads[i].expected:0))return fail(IoStatus::invalid_frame);
      sample(i,IoStatus::ok,status);++received;
      if(status!=MemoryStatus::ok&&(!query||(status!=MemoryStatus::not_ready&&status!=MemoryStatus::invalid)))
        return fail(IoStatus::error,status);
      sink(i,status,std::span<const std::uint8_t>(reply.payload).subspan(4));
    }
  }catch(...){return fail(IoStatus::error);}
  return {IoStatus::ok,MemoryStatus::ok};
}
MemoryReply RemoteMemory::query_transfers_pipelined(std::span<const std::uint64_t> ids,std::span<MemoryStatus> out,TcpDeadline d){
  std::fill(out.begin(),out.end(),MemoryStatus::invalid);
  if((caps_.features&query_pipeline_features)!=query_pipeline_features)return {IoStatus::ok,MemoryStatus::unavailable};
  if(ids.empty()||ids.size()>MemorySession::transfer_query_batch_limit||ids.size()!=out.size()||
     caps_.frame_limit<8||std::any_of(ids.begin(),ids.end(),[](auto id){return !id;}))
    return {IoStatus::ok,MemoryStatus::invalid};
  if(!stream_||!enabled(caps_)||!next_||ids.size()-1>std::numeric_limits<std::uint32_t>::max()-next_)
    return {IoStatus::invalid_frame,MemoryStatus::driver_error};
  std::array<MemoryStatus,MemorySession::transfer_query_batch_limit> parsed{};
  for(std::size_t base=0;base<ids.size();){
    std::array<ReadRequest,query_pipeline_window> reads{};
    auto count=std::min(reads.size(),ids.size()-base);
    for(std::size_t i=0;i<count;++i)reads[i].words[0]=ids[base+i];
    auto reply=read_pipeline_window(MemoryOp::transfer_query,std::span(reads).first(count),d,
      [&](std::size_t i,MemoryStatus status,std::span<const std::uint8_t>){parsed[base+i]=status;});
    if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return reply;
    base+=count;
  }
  std::copy_n(parsed.begin(),ids.size(),out.begin());
  return {IoStatus::ok,MemoryStatus::ok};
}
MemoryReply RemoteMemory::query_transfers(std::span<const std::uint64_t> ids,std::span<MemoryStatus> out,TcpDeadline d){
  if((caps_.features&query_pipeline_features)==query_pipeline_features&&
     (prefer_query_pipeline_||!(caps_.features&feature_transfer_query_batch)))
    return query_transfers_pipelined(ids,out,d);
  std::fill(out.begin(),out.end(),MemoryStatus::invalid);
  if(ids.empty()||ids.size()>MemorySession::transfer_query_batch_limit||ids.size()!=out.size()||
     ids.size()*8>caps_.frame_limit||4+ids.size()*4>caps_.frame_limit)
    return {IoStatus::ok,MemoryStatus::invalid};
  std::vector<std::uint8_t> payload;
  for(auto id:ids){if(!id)return {IoStatus::ok,MemoryStatus::invalid};put(payload,id);}
  auto r=call(MemoryOp::transfer_query_batch,std::move(payload),ids.size()*4,d);
  if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
  // Validate the entire response before publishing any completion evidence.
  for(std::size_t i=0;i<ids.size();++i){
    auto value=get(r.data,i*4,4);
    if(value!=static_cast<unsigned>(MemoryStatus::ok)&&value!=static_cast<unsigned>(MemoryStatus::not_ready)&&value!=static_cast<unsigned>(MemoryStatus::invalid)){
      r.io=IoStatus::invalid_frame;stream_.reset();return r;
    }
  }
  for(std::size_t i=0;i<ids.size();++i)out[i]=static_cast<MemoryStatus>(get(r.data,i*4,4));
  return r;
}
MemoryStatus RemoteMemory::validate_graph(std::span<const SubmissionCommand> commands,std::span<const std::uint32_t> after)const noexcept{
  if(!submission_graph_enabled(caps_))return MemoryStatus::unavailable;
  if(!plan_submission_graph(commands,after,caps_.features)||4+commands.size()*submission_result_bytes>caps_.frame_limit)
    return MemoryStatus::invalid;
  std::size_t size=0;
  for(const auto& cmd:commands){
    if((cmd.download_id()&&cmd.words[2]>caps_.frame_limit-4)||4+cmd.wire_bytes(true)>caps_.frame_limit-size)
      return MemoryStatus::invalid;
    size+=4+cmd.wire_bytes(true);
  }
  return stream_&&next_?MemoryStatus::ok:MemoryStatus::driver_error;
}
MemoryReply RemoteMemory::submit_graph(std::span<const SubmissionCommand> commands,std::span<const std::uint32_t> after,std::span<SubmissionResult> out,TcpDeadline d){
  std::fill(out.begin(),out.end(),SubmissionResult{});
  if(out.size()!=commands.size())return {IoStatus::ok,MemoryStatus::invalid};
  auto checked=validate_graph(commands,after);
  if(checked!=MemoryStatus::ok)return {checked==MemoryStatus::driver_error?IoStatus::invalid_frame:IoStatus::ok,checked};
  auto planned=plan_submission_graph(commands,after,caps_.features);
  std::size_t size=0;for(const auto& cmd:commands)size+=4+cmd.wire_bytes(true);
  std::vector<std::uint8_t> payload;payload.reserve(size);
  for(std::size_t i=0;i<commands.size();++i){
    const auto& cmd=commands[i];put(payload,after[i],4);
    put(payload,static_cast<std::uint32_t>(cmd.op),4);put(payload,cmd.wire_bytes(true)-8,4);
    if(cmd.op==MemoryOp::upload_async){
      for(std::size_t j=0;j<3;++j)put(payload,cmd.words[j]);
      auto data=cmd.upload_payload();payload.insert(payload.end(),data.begin(),data.end());
    }else if(cmd.op==MemoryOp::download_async){
      for(std::size_t j=0;j<4;++j)put(payload,cmd.words[j]);
    }else if(cmd.op==MemoryOp::kernel_launch){
      put(payload,cmd.words[0]);put(payload,cmd.words[1]);
      for(auto x:cmd.shape.grid)put(payload,x,4);
      for(auto x:cmd.shape.block)put(payload,x,4);
      put(payload,cmd.shape.shared_bytes,4);put(payload,cmd.arg_count,4);
      for(auto arg:std::span(cmd.args).first(cmd.arg_count)){put(payload,static_cast<std::uint32_t>(arg.kind),4);put(payload,arg.value);put(payload,arg.offset);}
    }else for(auto w:cmd.words)put(payload,w);
  }
  ++metrics_.submission_graph_batches;metrics_.submission_graph_nodes+=commands.size();metrics_.submission_graph_waves+=planned->schedule.waves;
  auto r=call(MemoryOp::submission_graph,std::move(payload),commands.size()*submission_result_bytes,d);
  if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){
    if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
    return r;
  }
  std::array<SubmissionResult,copy_graph_limit> parsed{};
  bool stopped=false;std::uint64_t last_receipt=0,last_download=0;
  for(std::size_t k=0;k<commands.size();++k){
    const auto i=planned->schedule.order[k];const auto p=i*submission_result_bytes;const auto& cmd=commands[i];
    const auto status=get(r.data,p,4),receipt=get(r.data,p+4);
    auto& last=cmd.download_id()?last_download:last_receipt;
    if(stopped?status!=submission_skipped||receipt:
       status>static_cast<unsigned>(MemoryStatus::limit)||status==static_cast<unsigned>(MemoryStatus::driver_error)||
       (status==0?(bool(receipt)!=cmd.needs_receipt()||(receipt&&receipt<=last)):receipt!=0)){
      ++metrics_.invalid_batch_replies;r.io=IoStatus::invalid_frame;stream_.reset();return r;
    }
    if(!stopped){parsed[i]={true,static_cast<MemoryStatus>(status),receipt};stopped=status!=0;if(receipt)last=receipt;}
  }
  std::copy_n(parsed.begin(),commands.size(),out.begin());return r;
}
MemoryReply RemoteMemory::submit_copy_graph(std::span<const CopyGraphNode> nodes,std::span<SubmissionResult> out,TcpDeadline d){
  std::fill(out.begin(),out.end(),SubmissionResult{});
  if(!copy_graph_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  const auto plan=plan_copy_graph(nodes);
  if(!plan||nodes.size()!=out.size()||nodes.size()*copy_graph_record_bytes>caps_.frame_limit||
     4+nodes.size()*submission_result_bytes>caps_.frame_limit)return {IoStatus::ok,MemoryStatus::invalid};
  if(!stream_||!next_)return {IoStatus::invalid_frame,MemoryStatus::driver_error};
  std::vector<std::uint8_t> payload;payload.reserve(nodes.size()*copy_graph_record_bytes);
  for(const auto& n:nodes){
    put(payload,n.dst);put(payload,n.dst_offset);put(payload,n.src);put(payload,n.src_offset);
    put(payload,n.bytes);put(payload,n.stream);put(payload,n.after,4);
  }
  ++metrics_.copy_graph_batches;metrics_.copy_graph_nodes+=nodes.size();metrics_.copy_graph_waves+=plan->waves;
  auto r=call(MemoryOp::copy_graph,std::move(payload),nodes.size()*submission_result_bytes,d);
  if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){
    if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
    return r;
  }
  std::array<SubmissionResult,copy_graph_limit> parsed{};
  bool stopped=false;std::uint64_t last=0;
  for(std::size_t k=0;k<nodes.size();++k){
    const auto i=plan->order[k];const auto p=i*submission_result_bytes;
    const auto status=get(r.data,p,4),receipt=get(r.data,p+4);
    if(stopped?status!=submission_skipped||receipt:
       status>static_cast<unsigned>(MemoryStatus::limit)||status==static_cast<unsigned>(MemoryStatus::driver_error)||
       (status==0?receipt<=last:receipt!=0)){
      ++metrics_.invalid_batch_replies;r.io=IoStatus::invalid_frame;stream_.reset();return r;
    }
    if(!stopped){
      parsed[i]={true,static_cast<MemoryStatus>(status),receipt};
      stopped=status!=0;if(receipt)last=receipt;
    }
  }
  std::copy_n(parsed.begin(),nodes.size(),out.begin());return r;
}
MemoryReply RemoteMemory::submit_command_window(std::span<const SubmissionCommand> commands,std::span<SubmissionResult> out,TcpDeadline d){
  std::fill(out.begin(),out.end(),SubmissionResult{});
  if(!command_window_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  return submit_ordered_window(commands,out,d,true);
}
MemoryReply RemoteMemory::submit_ordered_window(std::span<const SubmissionCommand> commands,std::span<SubmissionResult> out,TcpDeadline d,bool mixed){
  if(!(mixed?command_window_enabled(caps_):copy_window_enabled(caps_))||!stream_||!next_||commands.empty()||commands.size()>copy_window_limit||
     commands.size()!=out.size()||caps_.frame_limit<copy_window_request_bytes||
     commands.size()-1>std::numeric_limits<std::uint32_t>::max()-next_)
    return {IoStatus::invalid_frame,MemoryStatus::invalid};
  using Clock=std::chrono::steady_clock;
  std::array<Frame,copy_window_limit> frames{};
  std::array<SubmissionResult,copy_window_limit> parsed{};
  std::array<Clock::time_point,copy_window_limit> starts{};
  std::size_t attempted=0,received=0;
  auto sample=[&](std::size_t i,IoStatus io,MemoryStatus status){
    auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-starts[i]).count());
    metrics_.total_ns+=ns;metrics_.max_ns=std::max(metrics_.max_ns,ns);
    ++metrics_.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
    if(io!=IoStatus::ok)++metrics_.io_errors;else if(status!=MemoryStatus::ok)++metrics_.status_errors;
  };
  auto fail=[&](IoStatus io)->MemoryReply{
    ++metrics_.pipeline_failures;
    for(std::size_t i=received;i<attempted;++i)sample(i,io,MemoryStatus::driver_error);
    stream_.reset();return {io,MemoryStatus::driver_error};
  };
  try{
    for(std::size_t i=0;i<commands.size();++i){
      const auto& cmd=commands[i];
      if(!command_window_valid(cmd,caps_.features)||(!mixed&&cmd.op!=MemoryOp::copy_async)||
         (mixed&&command_window_bytes(cmd)>caps_.frame_limit))
        return {IoStatus::ok,MemoryStatus::invalid};
      std::vector<std::uint8_t> b;put(b,commands.size(),4);put(b,i,4);
      if(mixed)put(b,static_cast<std::uint32_t>(cmd.op),4);
      if(cmd.op==MemoryOp::kernel_launch){
        put(b,cmd.words[0]);put(b,cmd.words[1]);
        for(auto x:cmd.shape.grid)put(b,x,4);
        for(auto x:cmd.shape.block)put(b,x,4);
        put(b,cmd.shape.shared_bytes,4);put(b,cmd.arg_count,4);
        for(auto arg:std::span(cmd.args).first(cmd.arg_count)){put(b,static_cast<std::uint32_t>(arg.kind),4);put(b,arg.value);put(b,arg.offset);}
      }else for(auto w:cmd.words)put(b,w);
      frames[i]={{static_cast<std::uint32_t>(mixed?MemoryOp::command_window:MemoryOp::copy_window),
        next_+static_cast<std::uint32_t>(i),static_cast<std::uint32_t>(b.size())},std::move(b)};
    }
    if(Clock::now()>=d)return fail(IoStatus::timeout);
    stream_->set_deadline(d);++metrics_.pipeline_windows;
    ++metrics_.submission_batches;metrics_.submission_records+=commands.size();
    constexpr auto reply_bytes=header_size+copy_window_reply_bytes;
    std::array<std::uint8_t,copy_window_limit*reply_bytes> replies{};
    if(prefer_tls_exchange_){
      std::array<WireHeader,copy_window_limit> headers{};
      std::array<std::span<const std::uint8_t>,2*copy_window_limit> parts{};
      for(std::size_t i=0;i<commands.size();++i){
        auto header=encode(frames[i].header);if(!header)return fail(IoStatus::invalid_frame);
        headers[i]=*header;parts[2*i]=headers[i];parts[2*i+1]=frames[i].payload;
      }
      // Mark the whole claimed group potentially attempted before entering
      // the transport. A lost exchange publishes no command evidence.
      for(std::size_t i=0;i<commands.size();++i){starts[i]=Clock::now();++attempted;++next_;++metrics_.requests;++metrics_.pipeline_requests;}
      ++metrics_.tls_exchange_windows;
      auto x=stream_->exchange_exact(std::span(parts).first(2*commands.size()),std::span(replies).first(reply_bytes*commands.size()));
      if(x.status!=IoStatus::ok){++metrics_.tls_exchange_failures;return fail(x.status);}
      metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(commands.size()));
      for(std::size_t i=0;i<commands.size();++i){++metrics_.tx_frames;metrics_.tx_bytes+=header_size+frames[i].payload.size();}
    }else for(std::size_t i=0;i<commands.size();++i){
      starts[i]=Clock::now();++attempted;++next_;++metrics_.requests;++metrics_.pipeline_requests;
      auto io=write_frame(*stream_,frames[i],caps_.frame_limit);
      if(io!=IoStatus::ok)return fail(io);
      ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+frames[i].payload.size();
      metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(i+1));
    }
    bool stopped=false;std::uint64_t last=0;
    for(std::size_t i=0;i<commands.size();++i){
      Frame f{};
      if(prefer_tls_exchange_){
        auto bytes=std::span(replies).subspan(i*reply_bytes,reply_bytes);
        auto header=decode(bytes.first(header_size));
        if(!header||header->payload_size!=copy_window_reply_bytes)return fail(IoStatus::invalid_frame);
        f.header=*header;f.payload.assign(bytes.begin()+header_size,bytes.end());
      }else{
        auto io=read_frame(*stream_,f,copy_window_reply_bytes);
        if(io!=IoStatus::ok)return fail(io);
      }
      ++metrics_.rx_frames;metrics_.rx_bytes+=header_size+f.payload.size();
      if(f.header.opcode!=memory_reply_opcode||f.header.request_id!=frames[i].header.request_id||
         f.payload.size()!=copy_window_reply_bytes||get(f.payload,0,4)!=0)return fail(IoStatus::invalid_frame);
      auto raw=get(f.payload,4,4),receipt=get(f.payload,8);
      if(stopped){
        if(raw!=submission_skipped||receipt)return fail(IoStatus::invalid_frame);
        sample(i,IoStatus::ok,MemoryStatus::ok);
      }else{
        if(raw>static_cast<unsigned>(MemoryStatus::limit))return fail(IoStatus::invalid_frame);
        auto status=static_cast<MemoryStatus>(raw);
        if(status==MemoryStatus::ok?(bool(receipt)!=commands[i].needs_receipt()||(receipt&&receipt<=last)):bool(receipt))
          return fail(IoStatus::invalid_frame);
        if(receipt)last=receipt;
        parsed[i]={true,status,receipt};stopped=status!=MemoryStatus::ok;
        sample(i,IoStatus::ok,status);
      }
      ++received;
    }
    // Publish only after validating every reply, including the skipped suffix.
    for(auto r:std::span(parsed).first(commands.size())){
      if(!r.attempted)++metrics_.submission_skipped;
      else if(r.status==MemoryStatus::ok)++metrics_.submission_ok;
    }
    std::copy_n(parsed.begin(),commands.size(),out.begin());
    return {IoStatus::ok,MemoryStatus::ok};
  }catch(...){return fail(IoStatus::error);}
}
// Preserve the v2 wire image and its server-side prevalidation/staging
// waves. Only upload bodies are borrowed from immutable owned snapshots;
// small metadata is serialized separately. The same owner uses the pump.
MemoryReply RemoteMemory::submit_staged_scatter(std::span<const SubmissionCommand> commands,std::size_t size,TcpDeadline d,MemoryOp op){
  MemoryReply r;
  if(!stream_||!enabled(caps_)||!next_||size>caps_.frame_limit||
     size>tls_exchange_byte_limit-header_size)return {IoStatus::invalid_frame,MemoryStatus::invalid};
  auto fail=[&](IoStatus io)->MemoryReply{r.io=io;stream_.reset();return r;};
  struct Sample {
    RpcMetrics& m;MemoryReply& r;
    std::chrono::steady_clock::time_point start=std::chrono::steady_clock::now();
    ~Sample(){
      const auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count());
      m.total_ns+=ns;m.max_ns=std::max(m.max_ns,ns);
      ++m.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
      if(r.io!=IoStatus::ok)++m.io_errors;else if(r.status!=MemoryStatus::ok)++m.status_errors;
    }
  };
  try{
    std::array<std::vector<std::uint8_t>,submission_batch_limit> metadata{};
    std::array<std::span<const std::uint8_t>,tls_exchange_span_limit> parts{};
    const auto id=next_;
    auto header=encode({static_cast<std::uint32_t>(op),id,static_cast<std::uint32_t>(size)});
    if(!header)return fail(IoStatus::invalid_frame);
    std::size_t count=1,bytes=0,upload_bytes=0;
    parts[0]=*header;
    for(std::size_t i=0;i<commands.size();++i){
      const auto& cmd=commands[i];auto& b=metadata[i];
      put(b,static_cast<std::uint32_t>(cmd.op),4);put(b,cmd.wire_bytes(true)-8,4);
      if(cmd.op==MemoryOp::upload_async){
        for(std::size_t j=0;j<3;++j)put(b,cmd.words[j]);
      }else if(cmd.op==MemoryOp::download_async){
        for(std::size_t j=0;j<4;++j)put(b,cmd.words[j]);
      }else if(cmd.op==MemoryOp::kernel_launch){
        put(b,cmd.words[0]);put(b,cmd.words[1]);
        for(auto v:cmd.shape.grid)put(b,v,4);
        for(auto v:cmd.shape.block)put(b,v,4);
        put(b,cmd.shape.shared_bytes,4);put(b,cmd.arg_count,4);
        for(auto arg:std::span(cmd.args).first(cmd.arg_count)){put(b,static_cast<std::uint32_t>(arg.kind),4);put(b,arg.value);put(b,arg.offset);}
      }else for(auto w:cmd.words)put(b,w);
      if(count==parts.size())return fail(IoStatus::invalid_frame);
      parts[count++]=b;bytes+=b.size();
      if(cmd.op==MemoryOp::upload_async){
        const auto payload=cmd.upload_payload();
        if(count==parts.size())return fail(IoStatus::invalid_frame);
        parts[count++]=payload;bytes+=payload.size();upload_bytes+=payload.size();
      }
    }
    if(bytes!=size)return fail(IoStatus::invalid_frame);
    // Read the reply header first: an outer error may have a short body.
    // No fixed success-length assumption, no replay on failure.
    WireHeader incoming{};
    ++next_;++metrics_.requests;++metrics_.submission_batches;metrics_.submission_records+=commands.size();
    ++metrics_.tls_exchange_windows;++metrics_.staged_scatter_batches;
    if(op==MemoryOp::submission_stream)++metrics_.submission_stream_batches;
    Sample sample{metrics_,r};
    stream_->set_deadline(d);
    auto x=stream_->exchange_exact(std::span(parts).first(count),incoming);
    if(x.status!=IoStatus::ok){++metrics_.tls_exchange_failures;return fail(x.status);}
    ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+size;
    metrics_.staged_scatter_upload_bytes+=upload_bytes;
    auto hdr=decode(incoming);
    const auto expected=4+commands.size()*submission_result_bytes;
    if(!hdr||hdr->opcode!=memory_reply_opcode||hdr->request_id!=id||
       (hdr->payload_size!=4&&hdr->payload_size!=expected))return fail(IoStatus::invalid_frame);
    std::vector<std::uint8_t> body(hdr->payload_size);
    auto io=stream_->read_exact(body);
    if(io!=IoStatus::ok)return fail(io);
    ++metrics_.rx_frames;metrics_.rx_bytes+=header_size+body.size();
    auto raw=get(body,0,4);
    if(raw>static_cast<unsigned>(MemoryStatus::limit))return fail(IoStatus::invalid_frame);
    r.status=static_cast<MemoryStatus>(raw);
    if(body.size()!=(r.status==MemoryStatus::ok?expected:4))return fail(IoStatus::invalid_frame);
    r.io=IoStatus::ok;
    if(r.status==MemoryStatus::ok)r.data.assign(body.begin()+4,body.end());
    return r;
  }catch(...){return fail(IoStatus::error);}
}
MemoryReply RemoteMemory::submit_batch(std::span<const SubmissionCommand> commands,std::span<SubmissionResult> out,TcpDeadline d){
  // On a transport or protocol failure no result is trustworthy. An
  // all-default vector is NOT proof that commands were skipped.
  std::fill(out.begin(),out.end(),SubmissionResult{});
  if((caps_.features&submission_batch_features)!=submission_batch_features)return {IoStatus::ok,MemoryStatus::unavailable};
  const bool v2=(caps_.features&feature_submission_batch_v2)!=0;
  if(commands.empty()||commands.size()>submission_batch_limit||commands.size()!=out.size()||
     4+commands.size()*submission_result_bytes>caps_.frame_limit)return {IoStatus::ok,MemoryStatus::invalid};
  std::size_t size=0;
  for(const auto& cmd:commands){
    if(!cmd.valid(caps_.features)||(!v2&&(cmd.op==MemoryOp::kernel_launch||cmd.staged()))||
       (cmd.download_id()&&cmd.words[2]>caps_.frame_limit-4)||
       cmd.wire_bytes(v2)>caps_.frame_limit-size)return {IoStatus::ok,MemoryStatus::invalid};
    size+=cmd.wire_bytes(v2);
  }
  if(prefer_command_window_&&command_window_enabled(caps_)&&commands.size()>1&&commands.size()<=copy_window_limit&&
     std::all_of(commands.begin(),commands.end(),[&](const auto& cmd){
       return command_window_valid(cmd,caps_.features)&&command_window_bytes(cmd)<=caps_.frame_limit;
     }))return submit_ordered_window(commands,out,d,true);
  if(prefer_copy_window_&&copy_window_enabled(caps_)&&commands.size()>1&&commands.size()<=copy_window_limit&&
     caps_.frame_limit>=copy_window_request_bytes&&
     std::all_of(commands.begin(),commands.end(),[](const auto& cmd){return cmd.op==MemoryOp::copy_async;}))
    return submit_ordered_window(commands,out,d,false);
  // Preserve legacy batching when the scatter transport cannot represent
  // the group within its span/byte budget. This is pre-send selection only.
  const auto uploads=static_cast<std::size_t>(std::count_if(commands.begin(),commands.end(),[](const auto& cmd){return cmd.op==MemoryOp::upload_async;}));
  const bool scatter=prefer_tls_exchange_&&v2&&uploads&&
    1+commands.size()+uploads<=tls_exchange_span_limit&&size<=tls_exchange_byte_limit-header_size;
  // Stream only work-bearing batches where overlapping dispatch with
  // response transmission may be useful. Tiny DtoD/event groups keep
  // the compact single-write path. Same logical frame size either way.
  const bool streaming=prefer_submission_stream_&&submission_stream_enabled(caps_)&&commands.size()>1&&
    (size>=64*1024||std::any_of(commands.begin(),commands.end(),[](const auto& cmd){
      return cmd.staged()||cmd.op==MemoryOp::kernel_launch;
    }));
  const auto op=streaming?MemoryOp::submission_stream:(v2?MemoryOp::submission_batch_v2:MemoryOp::submission_batch);
  MemoryReply r;
  if(scatter)r=submit_staged_scatter(commands,size,d,op);
  else{
  std::vector<std::uint8_t> payload;payload.reserve(size);
  for(const auto& cmd:commands){
    put(payload,static_cast<std::uint32_t>(cmd.op),4);
    if(v2)put(payload,cmd.wire_bytes(true)-8,4);
    if(cmd.op==MemoryOp::upload_async){
      for(std::size_t i=0;i<3;++i)put(payload,cmd.words[i]);
      auto data=cmd.upload_payload();payload.insert(payload.end(),data.begin(),data.end());
    }else if(cmd.op==MemoryOp::download_async){
      for(std::size_t i=0;i<4;++i)put(payload,cmd.words[i]);
    }else if(cmd.op==MemoryOp::kernel_launch){
      put(payload,cmd.words[0]);put(payload,cmd.words[1]);
      for(auto x:cmd.shape.grid)put(payload,x,4);
      for(auto x:cmd.shape.block)put(payload,x,4);
      put(payload,cmd.shape.shared_bytes,4);put(payload,cmd.arg_count,4);
      for(auto a:std::span(cmd.args).first(cmd.arg_count)){put(payload,static_cast<std::uint32_t>(a.kind),4);put(payload,a.value);put(payload,a.offset);}
    }else for(auto w:cmd.words)put(payload,w);
  }
  r=call(op,std::move(payload),commands.size()*submission_result_bytes,d,commands.size());
  }
  if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
  bool stopped=false;
  std::uint64_t last_receipt=0,last_download=0;
  std::array<SubmissionResult,submission_batch_limit> parsed{};
  for(std::size_t i=0;i<commands.size();++i){
    auto pos=i*submission_result_bytes;
    auto status=get(r.data,pos,4),receipt=get(r.data,pos+4);
    bool valid=true;
    if(stopped)valid=status==submission_skipped&&!receipt;
    else if(status>static_cast<unsigned>(MemoryStatus::limit))valid=false;
    else{
      const bool success=status==static_cast<unsigned>(MemoryStatus::ok);
      auto& last=commands[i].download_id()?last_download:last_receipt;
      valid=success?(bool(receipt)==commands[i].needs_receipt()&&(!receipt||receipt>last)):!receipt;
      if(receipt)last=receipt;
      parsed[i]={true,static_cast<MemoryStatus>(status),receipt};
      stopped=!success;
    }
    if(!valid){++metrics_.invalid_batch_replies;r.io=IoStatus::invalid_frame;stream_.reset();return r;}
  }
  for(auto result:std::span(parsed).first(commands.size())){
    if(!result.attempted)++metrics_.submission_skipped;
    else if(result.status==MemoryStatus::ok)++metrics_.submission_ok;
  }
  std::copy_n(parsed.begin(),commands.size(),out.begin());
  return r;
}
MemoryReply RemoteMemory::reserve_staging(bool download,std::uint64_t count,TcpDeadline d){
  if(!count||count>8)return {IoStatus::ok,MemoryStatus::invalid};
  if(!(caps_.features&(download?feature_async_d2h:feature_async_h2d)))return {IoStatus::ok,MemoryStatus::unavailable};
  const auto stop=std::min(d,std::chrono::steady_clock::now()+std::chrono::milliseconds(2500));
  const bool control=(caps_.features&feature_staging_control)!=0;
  const auto retry_status=control?MemoryStatus::staging_busy:MemoryStatus::limit;
  for(;;){
    // The retry window controls admission of new attempts, not the lifetime
    // of an already transmitted RPC. Only the caller's deadline may abort it.
    auto result=call(MemoryOp::staging_reserve,words({download?1u:0u,count}),0,d);
    if(result.io!=IoStatus::ok||result.status!=retry_status)return result;
    if(std::chrono::steady_clock::now()<stop)
      std::this_thread::sleep_until(std::min(stop,std::chrono::steady_clock::now()+std::chrono::milliseconds(5)));
    if(std::chrono::steady_clock::now()<stop)continue;
    // Cancel the outstanding FIFO entry if there is time left on the caller's deadline.
    // If not, server-side expiry/disconnect remains the backstop.
    if(control&&std::chrono::steady_clock::now()<d){
      auto cancelled=cancel_staging_wait(d);
      if(cancelled.io!=IoStatus::ok||cancelled.status!=MemoryStatus::ok)return cancelled;
    }
    return result;
  }
}
MemoryReply RemoteMemory::transfer_credits(TransferCredits& out,TcpDeadline d){
  out={};auto r=call(MemoryOp::transfer_credits,{},16,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    auto upload=get(r.data,0),download=get(r.data,8);
    if(upload>8||download>8||(!(caps_.features&feature_async_h2d)&&upload)||(!(caps_.features&feature_async_d2h)&&download)){
      r.io=IoStatus::invalid_frame;stream_.reset();
    }else out={upload,download};
  }
  return r;
}
MemoryReply RemoteMemory::memory_info(TcpDeadline d){return call(MemoryOp::memory_info,{},16,d);}
MemoryReply RemoteMemory::open(std::uint32_t ordinal,TcpDeadline d){if(caps_.features&feature_uuid_open)return {IoStatus::ok,MemoryStatus::invalid};std::vector<std::uint8_t>b;put(b,ordinal,4);return call(MemoryOp::open,std::move(b),0,d);}
MemoryReply RemoteMemory::open(std::uint32_t ordinal,const DeviceUuid& uuid,TcpDeadline d){
  if(!(caps_.features&feature_uuid_open))return {IoStatus::ok,MemoryStatus::unavailable};
  if(!valid_uuid(uuid))return {IoStatus::ok,MemoryStatus::invalid};
  std::vector<std::uint8_t> b;put(b,ordinal,4);b.insert(b.end(),uuid.begin(),uuid.end());
  return call(MemoryOp::open,std::move(b),0,d);
}
MemoryReply RemoteMemory::allocate(std::uint64_t n,TcpDeadline d){return call(MemoryOp::allocate,words({n}),8,d);}
MemoryReply RemoteMemory::free(std::uint64_t h,TcpDeadline d){return call(MemoryOp::free,words({h}),0,d);}
MemoryReply RemoteMemory::collective_acquire(std::uint64_t n,TcpDeadline d){
  if(!collective_scratch_enabled(caps_))return allocate(n,d);
  auto r=call(MemoryOp::collective_acquire,words({n}),8,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::collective_release(std::uint64_t h,TcpDeadline d){
  if(!collective_scratch_enabled(caps_))return free(h,d);
  auto r=call(MemoryOp::collective_release,words({h}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::upload(std::uint64_t h,std::uint64_t offset,std::span<const std::uint8_t> data,TcpDeadline d){
  if(!enabled(caps_)||data.size()>caps_.frame_limit-16)return {IoStatus::invalid_frame};
  auto b=words({h,offset});b.insert(b.end(),data.begin(),data.end());return call(MemoryOp::upload,std::move(b),0,d);
}
MemoryReply RemoteMemory::download(std::uint64_t h,std::uint64_t offset,std::uint64_t n,TcpDeadline d){
  if(!enabled(caps_)||n>caps_.frame_limit-4)return {IoStatus::invalid_frame};
  return call(MemoryOp::download,words({h,offset,n}),static_cast<std::size_t>(n),d);
}
MemoryReply RemoteMemory::copy(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,TcpDeadline d){return call(MemoryOp::copy,words({dst,doff,src,soff,n}),0,d);}
MemoryReply RemoteMemory::collective_copy(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,TcpDeadline d){
  if(!collective_scoped_enabled(caps_))return copy(dst,doff,src,soff,n,d);
  auto r=call(MemoryOp::collective_copy,words({dst,doff,src,soff,n}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::prepare_integer_average(TcpDeadline d){
  if(!supports_integer_average())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::integer_average_prepare,{},0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::integer_average(IntegerAverage op,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,unsigned divisor,TcpDeadline d){
  if(!supports_integer_average()||(op==IntegerAverage::merge&&!supports_integer_average_partial()))return {IoStatus::ok,MemoryStatus::unavailable};
  if(!valid_integer_average(op)||!dst||!src||!n||n>integer_average_max_elements)return {IoStatus::ok,MemoryStatus::invalid};
  const auto dw=integer_average_dst_width(op),sw=integer_average_src_width(op);
  if(doff%dw||soff%sw||(integer_average_phase(op)==2?(!divisor||divisor>64):divisor!=0)||
     n*dw>std::numeric_limits<std::uint64_t>::max()-doff||n*sw>std::numeric_limits<std::uint64_t>::max()-soff||
     copy_graph_overlap(dst,doff,n*dw,src,soff,n*sw))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::integer_average_apply,words({static_cast<std::uint64_t>(op),dst,doff,src,soff,n,divisor}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::prepare_integer_reduce(TcpDeadline d){
  if(!supports_integer_reduce())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::integer_reduce_prepare,{},0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::reduce_integer(IntegerReduce op,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,TcpDeadline d){
  if(!supports_integer_reduce())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!valid_integer_reduce(op))return {IoStatus::ok,MemoryStatus::invalid};
  const auto width=integer_reduce_width(op);
  if(!dst||!src||!n||n>reduction_max_bytes||n%width||doff%width||soff%width||n>std::numeric_limits<std::uint64_t>::max()-doff||n>std::numeric_limits<std::uint64_t>::max()-soff||copy_graph_overlap(dst,doff,n,src,soff,n))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::integer_reduce_apply,words({static_cast<std::uint64_t>(op),dst,doff,src,soff,n}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::prepare_arithmetic(TcpDeadline d){
  if(!supports_arithmetic())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::arithmetic_prepare,{},0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::reduce_arithmetic(NativeArithmetic op,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,unsigned divisor,TcpDeadline d){
  if(!supports_arithmetic())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!valid_native_arithmetic(op))return {IoStatus::ok,MemoryStatus::invalid};
  const auto width=arithmetic_width(op);const bool divide=arithmetic_divide(op);
  if(!dst||!n||n>reduction_max_bytes||n%width||doff%width||n>std::numeric_limits<std::uint64_t>::max()-doff||
     (divide?(!divisor||divisor>arithmetic_max_divisor||src||soff):(!src||divisor||soff%width||n>std::numeric_limits<std::uint64_t>::max()-soff||copy_graph_overlap(dst,doff,n,src,soff,n))))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::arithmetic_apply,words({static_cast<std::uint64_t>(op),dst,doff,src,soff,n,divisor}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::prepare_extrema(TcpDeadline d){
  if(!supports_extrema())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::extrema_prepare,{},0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::reduce_extrema(NativeExtrema op,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,TcpDeadline d){
  if(!supports_extrema())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!valid_native_extrema(op))return {IoStatus::ok,MemoryStatus::invalid};
  const auto width=extrema_width(op);
  if(!dst||!src||!n||n>reduction_max_bytes||n%width||doff%width||soff%width||n>std::numeric_limits<std::uint64_t>::max()-doff||n>std::numeric_limits<std::uint64_t>::max()-soff||copy_graph_overlap(dst,doff,n,src,soff,n))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::extrema_apply,words({static_cast<std::uint64_t>(op),dst,doff,src,soff,n}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::prepare_reduce_f64(TcpDeadline d){
  if(!supports_reduce_f64())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::reduce_f64_prepare,{},0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::reduce_add_f64(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,TcpDeadline d){
  if(!supports_reduce_f64())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!dst||!src||!n||n>reduction_max_bytes||n%8||doff%8||soff%8||n>std::numeric_limits<std::uint64_t>::max()-doff||n>std::numeric_limits<std::uint64_t>::max()-soff||copy_graph_overlap(dst,doff,n,src,soff,n))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::reduce_f64_add,words({dst,doff,src,soff,n}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::prepare_narrow_reduce(TcpDeadline d){
  if(!narrow_reduce_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::narrow_reduce_prepare,{},0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::narrow_reduce(NarrowReduce op,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t count,TcpDeadline d){
  if(!narrow_reduce_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  if(!valid_narrow_reduce(op)||!dst||!src||!count||count>narrow_reduce_max_elements)return {IoStatus::ok,MemoryStatus::invalid};
  if(narrow_product(op)&&!narrow_arithmetic_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  if(narrow_extrema(op)&&!narrow_extrema_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  if(narrow_fp8(op)&&!fp8_reduce_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  const auto dw=narrow_dst_width(op),sw=narrow_src_width(op);
  const auto dn=count*dw,sn=count*sw;
  if(doff%dw||soff%sw||dn>std::numeric_limits<std::uint64_t>::max()-doff||sn>std::numeric_limits<std::uint64_t>::max()-soff||
    (dst==src&&(doff>=soff?doff-soff<sn:soff-doff<dn)))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::narrow_reduce_apply,words({static_cast<std::uint64_t>(op),dst,doff,src,soff,count}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::collective_add_f32(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,TcpDeadline d){
  if(!collective_scoped_enabled(caps_)||!supports_reduce_f32())return reduce_add_f32(dst,doff,src,soff,n,d);
  if(!dst||!src||!n||n>reduction_max_bytes||n%4||doff%4||soff%4||n>std::numeric_limits<std::uint64_t>::max()-doff||n>std::numeric_limits<std::uint64_t>::max()-soff||copy_graph_overlap(dst,doff,n,src,soff,n))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::collective_add_f32,words({dst,doff,src,soff,n}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();return r;
}
MemoryReply RemoteMemory::download_async(std::uint64_t src,std::uint64_t offset,std::uint64_t n,std::uint64_t stream,TcpDeadline d){
  if(!n||n>caps_.frame_limit-4||n>1024*1024)return {IoStatus::ok,MemoryStatus::invalid};
  if(!stream&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};
  return call(MemoryOp::download_async,words({src,offset,n,stream}),8,d);
}
TransferResult RemoteMemory::collect_download_batch(std::span<const DownloadRequest> requests,std::span<std::uint8_t> scratch,TcpDeadline d){
  if((caps_.features&download_collect_batch_features)!=download_collect_batch_features)return {IoStatus::ok,MemoryStatus::unavailable,0};
  auto size=download_collect_reply_size(requests,caps_.frame_limit);
  if(!size||scratch.size()!=size-4-4*requests.size())return {IoStatus::ok,MemoryStatus::invalid,0};
  const bool streaming=prefer_collection_stream_&&collection_stream_enabled(caps_)&&
    requests.size()>1&&scratch.size()>=collection_stream_threshold;
  const auto op=streaming?MemoryOp::collection_stream:MemoryOp::download_collect_batch;
  std::vector<std::uint8_t> payload;payload.reserve(requests.size()*16);
  for(auto req:requests){put(payload,req.id);put(payload,req.bytes);}
  std::vector<std::uint8_t> body;
  std::size_t data_begin=0;
  const bool pump=prefer_tls_exchange_&&size<=tls_exchange_byte_limit-header_size;
  if(streaming||pump){
    // Collection consumes server-side IDs. Reserve the entire private
    // receive buffer before sending, never receive directly into caller
    // memory, and never retry an ambiguous destructive request.
    if(!stream_||!enabled(caps_)||!next_)return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
    TransferResult received{IoStatus::error,MemoryStatus::driver_error,0};
    auto fail=[&](IoStatus io,MemoryStatus status=MemoryStatus::driver_error){
      stream_.reset();received.io=io;received.status=status;return received;
    };
    struct Sample {
      RpcMetrics& m;TransferResult& r;
      std::chrono::steady_clock::time_point start=std::chrono::steady_clock::now();
      ~Sample(){
        auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count());
        m.total_ns+=ns;m.max_ns=std::max(m.max_ns,ns);
        ++m.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
        if(r.io!=IoStatus::ok)++m.io_errors;else if(r.status!=MemoryStatus::ok)++m.status_errors;
      }
    };
    try{
      body.resize(size);
      const auto id=next_;
      auto hdr=encode({static_cast<std::uint32_t>(op),id,static_cast<std::uint32_t>(payload.size())});
      if(!hdr)return fail(IoStatus::invalid_frame);
      std::array<std::span<const std::uint8_t>,2> parts{*hdr,payload};
      WireHeader reply_header{};
      stream_->set_deadline(d);++next_;++metrics_.requests;++metrics_.collection_batches;
      metrics_.collection_records+=requests.size();++metrics_.collection_direct_batches;
      if(streaming)++metrics_.collection_stream_batches;
      Sample sample{metrics_,received};
      if(pump){
        ++metrics_.tls_exchange_windows;
        auto x=stream_->exchange_exact(parts,reply_header);
        if(x.status!=IoStatus::ok){++metrics_.tls_exchange_failures;return fail(x.status);}
        ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+payload.size();
      }else{
        // Even without duplex exchange, a destructive streamed response
        // must use the preallocated private body, never generic call().
        auto rc=stream_->write_exact(*hdr);
        if(rc==IoStatus::ok)rc=stream_->write_exact(payload);
        if(rc!=IoStatus::ok)return fail(rc);
        ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+payload.size();
        rc=stream_->read_exact(reply_header);
        if(rc!=IoStatus::ok)return fail(rc);
      }
      auto reply=decode(reply_header);
      if(!reply||reply->opcode!=memory_reply_opcode||reply->request_id!=id||
         (reply->payload_size!=size&&reply->payload_size!=4)){
        ++metrics_.invalid_batch_replies;return fail(IoStatus::invalid_frame);
      }
      auto rc=stream_->read_exact(std::span(body).first(reply->payload_size));
      if(rc!=IoStatus::ok)return fail(rc);
      ++metrics_.rx_frames;metrics_.rx_bytes+=header_size+reply->payload_size;
      auto raw=get(body,0,4);
      // Valid collection requests always receive the full padded vector.
      // An outer rejection is not safe evidence that no ID was consumed.
      if(raw||reply->payload_size!=size){
        ++metrics_.invalid_batch_replies;
        return fail(IoStatus::invalid_frame,raw<=static_cast<unsigned>(MemoryStatus::not_ready)&&raw?
          static_cast<MemoryStatus>(raw):MemoryStatus::driver_error);
      }
      received.io=IoStatus::ok;received.status=MemoryStatus::ok;data_begin=4;
      metrics_.collection_direct_bytes+=size-4-4*requests.size();
    }catch(...){return fail(IoStatus::error);}
  }else{
    auto r=call(op,std::move(payload),size-4,d,requests.size());
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){
      // Outer rejection is also ambiguous to the destructive caller.
      stream_.reset();return {r.io==IoStatus::ok?IoStatus::invalid_frame:r.io,r.status,0};
    }
    body=std::move(r.data);
  }
  // Validate the complete result before exposing any consumed bytes.
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  std::size_t pos=data_begin;bool stopped=false;
  for(auto req:requests){
    auto status=get(body,pos,4);auto n=static_cast<std::size_t>(req.bytes);
    auto part=std::span(body).subspan(pos+4,n);
    if(stopped?status!=submission_skipped:status>static_cast<unsigned>(MemoryStatus::not_ready)){
      ++metrics_.invalid_batch_replies;stream_.reset();return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
    }
    if(status!=static_cast<unsigned>(MemoryStatus::ok)){
      if(std::any_of(part.begin(),part.end(),[](auto b){return b!=0;})){
        ++metrics_.invalid_batch_replies;stream_.reset();return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
      }
      if(!stopped){result.status=static_cast<MemoryStatus>(status);stopped=true;}
    }else result.completed+=n;
    pos+=4+n;
  }
  pos=data_begin;std::size_t copied=0;
  for(auto req:requests){
    auto n=static_cast<std::size_t>(req.bytes);
    if(copied==result.completed)break;
    std::copy_n(body.begin()+pos+4,n,scratch.begin()+copied);
    ++metrics_.collection_ok;copied+=n;pos+=4+n;
  }
  metrics_.collection_bytes+=result.completed;
  if(result.completed&&result.status!=MemoryStatus::ok)++metrics_.collection_partial;
  if(result.status==MemoryStatus::not_ready)++metrics_.collection_not_ready;
  return result;
}
MemoryReply RemoteMemory::collect_download(std::uint64_t ticket,std::uint64_t n,TcpDeadline d){
  if(!ticket||!n||n>caps_.frame_limit-4||n>1024*1024)return {IoStatus::ok,MemoryStatus::invalid};
  return call(MemoryOp::download_collect,words({ticket,n}),static_cast<std::size_t>(n),d);
}
MemoryReply RemoteMemory::upload_async(std::uint64_t dst,std::uint64_t offset,std::span<const std::uint8_t> data,std::uint64_t stream,TcpDeadline d){
  if(caps_.frame_limit<24||data.empty()||data.size()>caps_.frame_limit-24||data.size()>1024*1024)return {IoStatus::ok,MemoryStatus::invalid};
  if(!stream&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};
  auto b=words({dst,offset,stream});b.insert(b.end(),data.begin(),data.end());return call(MemoryOp::upload_async,std::move(b),(caps_.features&feature_transfer_receipts)?8:0,d);
}
MemoryReply RemoteMemory::copy_async(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,std::uint64_t stream,TcpDeadline d){
  if(!stream&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};
  const bool tracked=(caps_.features&feature_transfer_receipts)!=0;
  auto result=call(MemoryOp::copy_async,words({dst,doff,src,soff,n,stream}),tracked?8:0,d);
  // Zero is legal only for a no-op copy. A missing ID for real work is fatal.
  if(tracked&&result.io==IoStatus::ok&&result.status==MemoryStatus::ok&&!result.handle&&n&&!(dst==src&&doff==soff)){
    result.io=IoStatus::invalid_frame;stream_.reset();
  }
  return result;
}
TransferResult RemoteMemory::upload_async_all(std::uint64_t h,std::uint64_t offset,std::span<const std::uint8_t> data,std::uint64_t stream,TcpDeadline d,std::span<std::uint64_t> receipts){
  auto chunk=async_upload_chunk_limit(caps_.frame_limit);
  constexpr auto flow=feature_transfer_credits|feature_staging_reserve;
  const bool streaming=(caps_.features&flow)==flow;
  if(!(streaming?async_stream_upload_fits(data.size(),chunk):async_upload_fits(data.size(),chunk))||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)return {IoStatus::ok,MemoryStatus::invalid,0};
  if(!receipts.empty()&&(!(caps_.features&feature_transfer_receipts)||receipts.size()!=async_chunk_count(data.size(),chunk)))
    return {IoStatus::ok,MemoryStatus::invalid,0};
  std::fill(receipts.begin(),receipts.end(),0);
  std::size_t receipt_index=0;
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  auto submit=[&](std::uint64_t at,std::span<const std::uint8_t> part){
    if(std::chrono::steady_clock::now()>=d){result.status=MemoryStatus::limit;return false;}
    auto reply=upload_async(h,at,part,stream,d);
    result.io=reply.io;result.status=reply.status;
    if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return false;
    if(!receipts.empty()){
      if(!reply.handle||(receipt_index&&reply.handle<=receipts[receipt_index-1])){
        result.io=IoStatus::invalid_frame;stream_.reset();return false;
      }
      receipts[receipt_index++]=reply.handle;
    }
    return true;
  };
  if(streaming){
    auto credit=[&]()->std::size_t{
      // Bounded polling only, never synchronize the entire context to
      // create room. Deadline also bounds network I/O on every query.
      auto stop=std::min(d,std::chrono::steady_clock::now()+std::chrono::milliseconds(250));
      while(std::chrono::steady_clock::now()<stop){
        TransferCredits credits{};auto reply=transfer_credits(credits,stop);
        result.io=reply.io;result.status=reply.status;
        if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return 0;
        if(credits.upload)return static_cast<std::size_t>(credits.upload);
        std::this_thread::sleep_until(std::min(stop,std::chrono::steady_clock::now()+std::chrono::milliseconds(1)));
      }
      result.status=MemoryStatus::limit;return 0;
    };
    auto reserve=[&](std::size_t count){
      if(std::chrono::steady_clock::now()>=d){result.status=MemoryStatus::limit;return false;}
      auto reply=reserve_staging(false,count,d);
      result.io=reply.io;result.status=reply.status;
      return reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok;
    };
    result.completed=submit_upload_waves(offset,data,chunk,credit,reserve,submit);
  }else result.completed=submit_upload_chunks(offset,data,chunk,submit);
  return result;
}
TransferResult RemoteMemory::upload_pipelined(std::uint64_t h,std::uint64_t offset,std::span<const std::uint8_t> data,TcpDeadline d){
  return upload_window_transfer(MemoryOp::upload_window,h,offset,data,d);
}
TransferResult RemoteMemory::upload_window_transfer(MemoryOp op,std::uint64_t h,std::uint64_t offset,std::span<const std::uint8_t> data,TcpDeadline d){
  const bool scoped=op==MemoryOp::collective_upload_window;
  if((scoped&&!collective_host_window_enabled(caps_))||!(caps_.features&feature_write_pipeline))return {IoStatus::ok,MemoryStatus::unavailable,0};
  const auto chunk=upload_window_chunk(caps_.frame_limit);
  if(!enabled(caps_)||!h||!chunk||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)
    return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  if(data.empty()){if(scoped)return collective_upload_all(h,offset,data,d);auto r=upload(h,offset,data,d);return {r.io,r.status,0};}
  const auto chunks=data.size()/chunk+bool(data.size()%chunk);
  if(!stream_||!next_||chunks-1>std::numeric_limits<std::uint32_t>::max()-next_)
    return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  using Clock=std::chrono::steady_clock;
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  std::array<std::uint32_t,upload_window_limit> ids{};
  std::array<std::size_t,upload_window_limit> sizes{};
  std::array<Clock::time_point,upload_window_limit> starts{};
  std::size_t attempted=0,received=0;
  auto sample=[&](std::size_t i,IoStatus io,MemoryStatus status){
    auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-starts[i]).count());
    metrics_.total_ns+=ns;metrics_.max_ns=std::max(metrics_.max_ns,ns);
    ++metrics_.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
    if(io!=IoStatus::ok)++metrics_.io_errors;
    else if(status!=MemoryStatus::ok)++metrics_.status_errors;
  };
  auto fail=[&](IoStatus io,MemoryStatus status=MemoryStatus::driver_error){
    ++metrics_.pipeline_failures;
    for(std::size_t i=received;i<attempted;++i)sample(i,io,status);
    stream_.reset();result.io=io;result.status=status;return result;
  };
  try{
    while(result.completed<data.size()){
      attempted=received=0;
      if(Clock::now()>=d)return fail(IoStatus::timeout);
      const auto base=static_cast<std::size_t>(result.completed);
      const auto total=std::min(data.size()-base,upload_window_limit*chunk);
      const auto count=total/chunk+bool(total%chunk);
      stream_->set_deadline(d);++metrics_.pipeline_windows;
      std::size_t at=0;
      // The original opcode 70 checks the complete destination window
      // before its first write. Keep that protocol even in pump mode.
      constexpr std::size_t reply_bytes=header_size+8;
      std::array<std::uint8_t,upload_window_limit*reply_bytes> reply_buffer{};
      std::size_t reply_available=0;
      IoStatus exchange_status=IoStatus::ok;
      if(prefer_tls_exchange_){
        std::array<WireHeader,upload_window_limit> headers{};
        std::array<std::vector<std::uint8_t>,upload_window_limit> bodies{};
        std::array<std::span<const std::uint8_t>,3*upload_window_limit> parts{};
        for(std::size_t i=0;i<count;++i){
          const auto n=std::min(chunk,total-at);
          auto& payload=bodies[i];payload=words({h,offset+base+at});
          put(payload,count,4);put(payload,i,4);put(payload,total);
          ids[i]=next_+static_cast<std::uint32_t>(i);sizes[i]=n;
          auto header=encode({static_cast<std::uint32_t>(op),ids[i],static_cast<std::uint32_t>(payload.size()+n)});
          if(!header)return fail(IoStatus::invalid_frame);
          headers[i]=*header;parts[3*i]=headers[i];parts[3*i+1]=payload;
          parts[3*i+2]=data.subspan(base+at,n);at+=n;
        }
        // The window has at most eight 1 MiB chunks plus 416 framing
        // bytes, within the pump's independent plaintext budget.
        for(std::size_t i=0;i<count;++i){
          starts[i]=Clock::now();++attempted;++next_;++metrics_.requests;++metrics_.pipeline_requests;
        }
        ++metrics_.tls_exchange_windows;
        auto x=stream_->exchange_exact(std::span(parts).first(3*count),std::span(reply_buffer).first(count*reply_bytes));
        exchange_status=x.status;reply_available=x.received;
        if(x.status!=IoStatus::ok)++metrics_.tls_exchange_failures;
        else{
          metrics_.tx_frames+=count;metrics_.tx_bytes+=total+count*(header_size+upload_window_header);
          metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(count));
        }
      }else for(std::size_t i=0;i<count;++i){
        const auto n=std::min(chunk,total-at);
        auto payload=words({h,offset+base+at});put(payload,count,4);put(payload,i,4);put(payload,total);
        payload.insert(payload.end(),data.begin()+base+at,data.begin()+base+at+n);
        ids[i]=next_++;sizes[i]=n;at+=n;
        Frame frame{{static_cast<std::uint32_t>(op),ids[i],static_cast<std::uint32_t>(payload.size())},std::move(payload)};
        starts[i]=Clock::now();++attempted;++metrics_.requests;++metrics_.pipeline_requests;
        auto io=write_frame(*stream_,frame,caps_.frame_limit);
        if(io!=IoStatus::ok)return fail(io);
        ++metrics_.tx_frames;metrics_.tx_bytes+=header_size+frame.payload.size();
        metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(i+1));
      }
      auto first_failure=MemoryStatus::ok;
      for(std::size_t i=0;i<count;++i){
        Frame reply{};
        if(prefer_tls_exchange_){
          // Unlike a submission vector, upload_all reports a positively
          // acknowledged byte prefix even if a later reply is lost.
          if(reply_available<(i+1)*reply_bytes)return fail(exchange_status==IoStatus::ok?IoStatus::invalid_frame:exchange_status);
          auto bytes=std::span(reply_buffer).subspan(i*reply_bytes,reply_bytes);
          auto header=decode(bytes.first(header_size));
          if(!header||header->payload_size!=8)return fail(IoStatus::invalid_frame);
          reply.header=*header;reply.payload.assign(bytes.begin()+header_size,bytes.end());
        }else{
          auto io=read_frame(*stream_,reply,8);
          if(io!=IoStatus::ok)return fail(io);
        }
        ++metrics_.rx_frames;metrics_.rx_bytes+=header_size+reply.payload.size();
        if(reply.header.opcode!=memory_reply_opcode||reply.header.request_id!=ids[i]||
           reply.payload.size()!=8||get(reply.payload,0,4)!=0)return fail(IoStatus::invalid_frame);
        auto raw=get(reply.payload,4,4);
        if(first_failure!=MemoryStatus::ok){
          if(raw!=submission_skipped)return fail(IoStatus::invalid_frame);
          ++metrics_.upload_window_skipped;sample(i,IoStatus::ok,MemoryStatus::ok);++received;continue;
        }
        if(raw>static_cast<unsigned>(MemoryStatus::limit))return fail(IoStatus::invalid_frame);
        auto status=static_cast<MemoryStatus>(raw);
        sample(i,IoStatus::ok,status);++received;
        if(status==MemoryStatus::ok){result.completed+=sizes[i];metrics_.upload_window_ok_bytes+=sizes[i];}
        else first_failure=status;
      }
      if(exchange_status!=IoStatus::ok)return fail(exchange_status);
      if(first_failure!=MemoryStatus::ok){
        // Drain and validate all skipped records before allowing reuse.
        // A backend error may have changed the failing chunk; disconnect.
        if(first_failure==MemoryStatus::driver_error)return fail(IoStatus::error,first_failure);
        ++metrics_.pipeline_failures;result.status=first_failure;return result;
      }
    }
  }catch(...){return fail(IoStatus::error);}
  return result;
}
TransferResult RemoteMemory::collective_upload_all(std::uint64_t h,std::uint64_t offset,std::span<const std::uint8_t> data,TcpDeadline d){
  if(!collective_host_enabled(caps_))return upload_all(h,offset,data,d);
  if(collective_host_window_enabled(caps_)&&prefer_write_pipeline_&&(caps_.features&feature_write_pipeline)&&
     data.size()>upload_window_chunk(caps_.frame_limit))
    return upload_window_transfer(MemoryOp::collective_upload_window,h,offset,data,d);
  if(!enabled(caps_)||!h||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  do{
    auto n=std::min<std::size_t>(data.size(),caps_.frame_limit-16);
    auto payload=words({h,offset+result.completed});
    payload.insert(payload.end(),data.begin(),data.begin()+n);
    auto r=call(MemoryOp::collective_upload,std::move(payload),0,d);
    result.io=r.io;result.status=r.status;
    if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return result;
    result.completed+=n;data=data.subspan(n);
  }while(!data.empty());
  return result;
}
TransferResult RemoteMemory::collective_download_all(std::uint64_t h,std::uint64_t offset,std::span<std::uint8_t> data,TcpDeadline d){
  if(!collective_host_enabled(caps_))return download_all(h,offset,data,d);
  if(!enabled(caps_)||!h||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  const auto chunk=std::min<std::size_t>(read_pipeline_chunk,caps_.frame_limit-4);
  if(collective_host_window_enabled(caps_)&&prefer_read_pipeline_&&(caps_.features&feature_read_pipeline)&&data.size()>chunk){
    const auto count=data.size()/chunk+bool(data.size()%chunk);
    if(!stream_||!next_||count-1>std::numeric_limits<std::uint32_t>::max()-next_)return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
    while(result.completed<data.size()){
      std::array<ReadRequest,query_pipeline_window> reads{};
      std::size_t used=0,at=static_cast<std::size_t>(result.completed);
      while(at<data.size()&&used<reads.size()){
        auto n=std::min(chunk,data.size()-at);reads[used++]={{h,offset+at,n},n};at+=n;
      }
      auto r=read_pipeline_window(MemoryOp::collective_download,std::span(reads).first(used),d,
        [&](std::size_t,MemoryStatus,std::span<const std::uint8_t> bytes){
          std::copy(bytes.begin(),bytes.end(),data.begin()+result.completed);result.completed+=bytes.size();
        });
      result.io=r.io;result.status=r.status;
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return result;
    }
    return result;
  }
  do{
    auto n=std::min<std::size_t>(data.size(),caps_.frame_limit-4);
    auto r=call(MemoryOp::collective_download,words({h,offset+result.completed,n}),n,d);
    result.io=r.io;result.status=r.status;
    if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return result;
    if(r.data.size()!=n){stream_.reset();result.io=IoStatus::invalid_frame;result.status=MemoryStatus::driver_error;return result;}
    std::copy(r.data.begin(),r.data.end(),data.begin());
    result.completed+=n;data=data.subspan(n);
  }while(!data.empty());
  return result;
}
TransferResult RemoteMemory::upload_all(std::uint64_t h,std::uint64_t offset,std::span<const std::uint8_t> data,TcpDeadline d){
  if(prefer_write_pipeline_&&(caps_.features&feature_write_pipeline)&&enabled(caps_)&&
     upload_window_chunk(caps_.frame_limit)&&data.size()>upload_window_chunk(caps_.frame_limit))
    return upload_pipelined(h,offset,data,d);
  if(!enabled(caps_)||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  do {
    auto n=std::min<std::size_t>(data.size(),caps_.frame_limit-16);
    auto reply=upload(h,offset+result.completed,data.first(n),d);
    result.io=reply.io;result.status=reply.status;
    if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return result;
    result.completed+=n;data=data.subspan(n);
  }while(!data.empty());
  return result;
}
TransferResult RemoteMemory::download_pipelined(std::uint64_t h,std::uint64_t offset,std::span<std::uint8_t> data,TcpDeadline d){
  if(!(caps_.features&feature_read_pipeline))return {IoStatus::ok,MemoryStatus::unavailable,0};
  if(!enabled(caps_)||!h||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)
    return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  if(data.empty()){
    auto reply=download(h,offset,0,d);return {reply.io,reply.status,0};
  }
  const auto chunk=std::min<std::size_t>(read_pipeline_chunk,caps_.frame_limit-4);
  const auto count=data.size()/chunk+bool(data.size()%chunk);
  if(!stream_||!next_||count-1>std::numeric_limits<std::uint32_t>::max()-next_)
    return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  while(result.completed<data.size()){
    std::array<ReadRequest,query_pipeline_window> reads{};
    std::size_t used=0,at=static_cast<std::size_t>(result.completed);
    while(at<data.size()&&used<reads.size()){
      auto n=std::min(chunk,data.size()-at);reads[used++]={{h,offset+at,n},n};at+=n;
    }
    auto reply=read_pipeline_window(MemoryOp::download,std::span(reads).first(used),d,
      [&](std::size_t,MemoryStatus,std::span<const std::uint8_t> bytes){
        // Only a validated contiguous reply becomes visible to the
        // synchronous caller. A lost suffix never writes host memory.
        std::copy(bytes.begin(),bytes.end(),data.begin()+result.completed);result.completed+=bytes.size();
      });
    result.io=reply.io;result.status=reply.status;
    if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return result;
  }
  return result;
}
MemoryReply RemoteMemory::transfer_bulk_window(std::span<const BulkTransfer> transfers,std::span<BulkResult> results,TcpDeadline d){
  std::fill(results.begin(),results.end(),BulkResult{});
  if(!bulk_window_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  if(!stream_||!enabled(caps_)||!next_||transfers.empty()||transfers.size()>bulk_window_limit||
     transfers.size()!=results.size()||transfers.size()-1>std::numeric_limits<std::uint32_t>::max()-next_)
    return {IoStatus::invalid_frame,MemoryStatus::invalid};
  std::size_t tx=0,rx=0;
  for(const auto& t:transfers){
    const auto n=std::max(t.upload.size(),t.download.size());
    if(!t.handle||t.upload.empty()==t.download.empty()||n>read_pipeline_chunk||
       n>std::numeric_limits<std::uint64_t>::max()-t.offset||
       bulk_window_header+t.upload.size()>caps_.frame_limit||
       bulk_window_reply_header+t.download.size()>caps_.frame_limit)
      return {IoStatus::ok,MemoryStatus::invalid};
    auto send=header_size+bulk_window_header+t.upload.size(),recv=header_size+bulk_window_reply_header+t.download.size();
    if(send>bulk_window_budget-tx||recv>bulk_window_budget-rx)return {IoStatus::ok,MemoryStatus::limit};
    tx+=send;rx+=recv;
  }
  auto fail=[&](IoStatus status)->MemoryReply{
    ++metrics_.pipeline_failures;stream_.reset();return {status,MemoryStatus::driver_error};
  };
  try{
    std::array<WireHeader,bulk_window_limit> headers{};
    std::array<std::vector<std::uint8_t>,bulk_window_limit> bodies{};
    std::array<std::span<const std::uint8_t>,3*bulk_window_limit> parts{};
    std::array<BulkResult,bulk_window_limit> parsed{};
    std::array<std::size_t,bulk_window_limit> payload_offsets{};
    std::vector<std::uint8_t> incoming(rx);
    const auto first=next_;
    for(std::size_t i=0;i<transfers.size();++i){
      const auto& t=transfers[i];auto& b=bodies[i];
      put(b,transfers.size(),4);put(b,i,4);put(b,static_cast<std::uint32_t>(t.download.empty()?MemoryOp::upload:MemoryOp::download),4);
      put(b,t.handle);put(b,t.offset);put(b,std::max(t.upload.size(),t.download.size()));
      auto hdr=encode({static_cast<std::uint32_t>(MemoryOp::bulk_window),first+static_cast<std::uint32_t>(i),static_cast<std::uint32_t>(b.size()+t.upload.size())});
      if(!hdr)return fail(IoStatus::invalid_frame);
      headers[i]=*hdr;parts[3*i]=headers[i];parts[3*i+1]=b;parts[3*i+2]=t.upload;
    }
    stream_->set_deadline(d);++metrics_.pipeline_windows;++metrics_.bulk_windows;++metrics_.tls_exchange_windows;
    metrics_.bulk_tx_peak=std::max(metrics_.bulk_tx_peak,static_cast<std::uint64_t>(tx));
    metrics_.bulk_rx_peak=std::max(metrics_.bulk_rx_peak,static_cast<std::uint64_t>(rx));
    next_+=static_cast<std::uint32_t>(transfers.size());metrics_.requests+=transfers.size();metrics_.pipeline_requests+=transfers.size();
    const auto start=std::chrono::steady_clock::now();
    auto x=stream_->exchange_exact(std::span(parts).first(3*transfers.size()),incoming);
    const auto ns=static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count());
    auto sample=[&](IoStatus io,MemoryStatus status){
      metrics_.total_ns+=ns;metrics_.max_ns=std::max(metrics_.max_ns,ns);
      ++metrics_.latency_bins[ns<=100000?0:ns<=1000000?1:ns<=10000000?2:ns<=100000000?3:4];
      if(io!=IoStatus::ok)++metrics_.io_errors;else if(status!=MemoryStatus::ok)++metrics_.status_errors;
    };
    if(x.status!=IoStatus::ok){++metrics_.tls_exchange_failures;for(std::size_t i=0;i<transfers.size();++i)sample(x.status,MemoryStatus::driver_error);return fail(x.status);}
    metrics_.tx_frames+=transfers.size();metrics_.tx_bytes+=tx;
    metrics_.pipeline_peak_inflight=std::max(metrics_.pipeline_peak_inflight,static_cast<std::uint64_t>(transfers.size()));
    std::size_t at=0;bool stopped=false,driver_error=false;
    for(std::size_t i=0;i<transfers.size();++i){
      const auto n=transfers[i].download.size();
      auto hdr=decode(std::span(incoming).subspan(at,header_size));at+=header_size;
      if(!hdr||hdr->opcode!=memory_reply_opcode||hdr->request_id!=first+i||hdr->payload_size!=bulk_window_reply_header+n){
        ++metrics_.invalid_batch_replies;return fail(IoStatus::invalid_frame);
      }
      auto outer=get(incoming,at,4),raw=get(incoming,at+4,4);at+=bulk_window_reply_header;
      if(outer||(stopped?raw!=submission_skipped:raw>static_cast<unsigned>(MemoryStatus::limit))||
         (raw!=0&&std::any_of(incoming.begin()+at,incoming.begin()+at+n,[](auto b){return b!=0;}))){
        ++metrics_.invalid_batch_replies;return fail(IoStatus::invalid_frame);
      }
      if(!stopped){
        auto status=static_cast<MemoryStatus>(raw);parsed[i]={true,status};
        stopped=status!=MemoryStatus::ok;driver_error=status==MemoryStatus::driver_error;
      }
      payload_offsets[i]=at;at+=n;
      ++metrics_.rx_frames;metrics_.rx_bytes+=header_size+bulk_window_reply_header+n;
    }
    // No destination writes until the entire response is verified.
    for(std::size_t i=0;i<transfers.size();++i){
      const auto& t=transfers[i];const auto r=parsed[i];
      sample(IoStatus::ok,r.attempted?r.status:MemoryStatus::ok);
      if(!r.attempted){++metrics_.bulk_skipped;continue;}
      if(r.status!=MemoryStatus::ok)continue;
      std::copy_n(incoming.begin()+payload_offsets[i],t.download.size(),t.download.begin());
      metrics_.bulk_upload_bytes+=t.upload.size();metrics_.bulk_download_bytes+=t.download.size();
    }
    std::copy_n(parsed.begin(),transfers.size(),results.begin());
    // Explicit driver error may have side effects. Disallow reuse even
    // though the result vector is valid and its prefix can be published.
    if(driver_error)stream_.reset();
    return {IoStatus::ok,MemoryStatus::ok};
  }catch(...){return fail(IoStatus::error);}
}
TransferResult RemoteMemory::transfer_strided(std::uint64_t h,std::uint64_t offset,std::uint64_t stride,
    std::size_t shard,std::span<const std::uint8_t> upload,std::span<std::uint8_t> download,TcpDeadline d){
  const bool reading=!download.empty();
  const auto total=reading?download.size():upload.size();
  const auto invalid=TransferResult{IoStatus::ok,MemoryStatus::invalid,0};
  if(!active()||!h||upload.empty()==download.empty()||!shard||total%shard||stride<shard||
     shard>std::numeric_limits<std::uint64_t>::max()-offset)return invalid;
  const auto count=total/shard;
  if(!count||count>64||(count-1)>(std::numeric_limits<std::uint64_t>::max()-offset-shard)/stride)return invalid;
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  // The existing single-shard path may have a more efficient read or
  // write pipeline. Missing capability is resolved before any I/O.
  if(count==1||!bulk_window_enabled(caps_)||!enabled(caps_)||caps_.frame_limit<=bulk_window_header){
    for(std::size_t i=0;i<count;++i){
      auto r=reading?download_all(h,offset+i*stride,download.subspan(i*shard,shard),d):
        upload_all(h,offset+i*stride,upload.subspan(i*shard,shard),d);
      result.completed+=r.completed;
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||r.completed!=shard){
        result.io=r.io;result.status=r.status==MemoryStatus::ok&&r.io==IoStatus::ok?MemoryStatus::driver_error:r.status;return result;
      }
    }
    return result;
  }
  const auto chunk=std::min<std::size_t>(read_pipeline_chunk,caps_.frame_limit-
    (reading?bulk_window_reply_header:bulk_window_header));
  const auto chunks=shard/chunk+bool(shard%chunk);
  if(!next_||chunks>(std::uint64_t(std::numeric_limits<std::uint32_t>::max())-next_+1)/count)
    return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  std::size_t rank=0,at=0;
  while(rank<count){
    std::array<BulkTransfer,bulk_window_limit> jobs{};
    std::array<BulkResult,bulk_window_limit> replies{};
    std::size_t used=0,tx=0,rx=0;
    while(rank<count&&used<jobs.size()){
      const auto n=std::min(chunk,shard-at);
      const auto send=header_size+bulk_window_header+(reading?0:n);
      const auto recv=header_size+bulk_window_reply_header+(reading?n:0);
      if(send>bulk_window_budget-tx||recv>bulk_window_budget-rx)break;
      auto& job=jobs[used++];job.handle=h;job.offset=offset+rank*stride+at;
      if(reading)job.download=download.subspan(rank*shard+at,n);
      else job.upload=upload.subspan(rank*shard+at,n);
      tx+=send;rx+=recv;at+=n;
      if(at==shard){at=0;++rank;}
    }
    if(!used)return {IoStatus::ok,MemoryStatus::limit,result.completed};
    auto r=transfer_bulk_window(std::span(jobs).first(used),std::span(replies).first(used),d);
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return {r.io,r.status,result.completed};
    for(std::size_t i=0;i<used;++i){
      if(!replies[i].attempted||replies[i].status!=MemoryStatus::ok)
        return {IoStatus::ok,replies[i].attempted?replies[i].status:MemoryStatus::driver_error,result.completed};
      result.completed+=reading?jobs[i].download.size():jobs[i].upload.size();
    }
  }
  return result;
}
TransferResult RemoteMemory::download_all(std::uint64_t h,std::uint64_t offset,std::span<std::uint8_t> data,TcpDeadline d){
  // Read-only groups have less wire overhead and support streaming
  // responses. Mixed bulk envelopes remain useful when that path is
  // unavailable, or when explicitly selected for comparison.
  const bool read_path=prefer_read_pipeline_&&(caps_.features&feature_read_pipeline);
  if(prefer_bulk_window_&&bulk_window_enabled(caps_)&&enabled(caps_)&&caps_.frame_limit>=bulk_window_header&&
     (force_bulk_window_||(!read_path&&data.size()>caps_.frame_limit-4))&&
     !data.empty()&&h&&data.size()<=std::numeric_limits<std::uint64_t>::max()-offset){
    const auto chunk=std::min<std::size_t>(read_pipeline_chunk,caps_.frame_limit-bulk_window_reply_header);
    const auto chunks=data.size()/chunk+bool(data.size()%chunk);
    if(!next_||chunks-1>std::numeric_limits<std::uint32_t>::max()-next_)return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
    TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
    while(result.completed<data.size()){
      std::array<BulkTransfer,bulk_window_limit> jobs{};
      std::array<BulkResult,bulk_window_limit> replies{};
      std::size_t used=0,at=static_cast<std::size_t>(result.completed),tx=0,rx=0;
      while(at<data.size()&&used<jobs.size()){
        auto n=std::min(chunk,data.size()-at);
        if(header_size+bulk_window_header>bulk_window_budget-tx||header_size+bulk_window_reply_header+n>bulk_window_budget-rx)break;
        jobs[used++]={h,offset+at,{},data.subspan(at,n)};
        at+=n;tx+=header_size+bulk_window_header;rx+=header_size+bulk_window_reply_header+n;
      }
      auto r=transfer_bulk_window(std::span(jobs).first(used),std::span(replies).first(used),d);
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){result.io=r.io;result.status=r.status;return result;}
      for(std::size_t i=0;i<used;++i){
        if(!replies[i].attempted||replies[i].status!=MemoryStatus::ok){result.status=replies[i].status;return result;}
        result.completed+=jobs[i].download.size();
      }
    }
    return result;
  }
  if(read_path&&enabled(caps_)&&
     data.size()>std::min<std::size_t>(read_pipeline_chunk,caps_.frame_limit-4))
    return download_pipelined(h,offset,data,d);
  if(!enabled(caps_)||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)return {IoStatus::invalid_frame,MemoryStatus::invalid,0};
  TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
  do {
    auto n=std::min<std::size_t>(data.size(),caps_.frame_limit-4);
    auto reply=download(h,offset+result.completed,n,d);
    result.io=reply.io;result.status=reply.status;
    if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return result;
    std::copy(reply.data.begin(),reply.data.end(),data.begin());
    result.completed+=n;data=data.subspan(n);
  }while(!data.empty());
  return result;
}
MemoryReply RemoteMemory::close(TcpDeadline d){auto r=call(MemoryOp::close,{},0,d);stream_.reset();return r;}
MemoryReply RemoteMemory::stream_create(TcpDeadline d){return call(MemoryOp::stream_create,{},8,d);}
MemoryReply RemoteMemory::stream_destroy(std::uint64_t a,TcpDeadline d){return call(MemoryOp::stream_destroy,words({a}),0,d);}
MemoryReply RemoteMemory::stream_sync(std::uint64_t a,TcpDeadline d){if(!a&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};return call(MemoryOp::stream_sync,words({a}),0,d);}
MemoryReply RemoteMemory::stream_query(std::uint64_t a,TcpDeadline d){if(!a&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};return call(MemoryOp::stream_query,words({a}),0,d);}
MemoryReply RemoteMemory::event_query(std::uint64_t a,TcpDeadline d){return call(MemoryOp::event_query,words({a}),0,d);}
MemoryReply RemoteMemory::event_create(TcpDeadline d){return call(MemoryOp::event_create,{},8,d);}
MemoryReply RemoteMemory::event_destroy(std::uint64_t a,TcpDeadline d){return call(MemoryOp::event_destroy,words({a}),0,d);}
MemoryReply RemoteMemory::event_record(std::uint64_t a,std::uint64_t b,TcpDeadline d){if(!b&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};return call(MemoryOp::event_record,words({a,b}),0,d);}
MemoryReply RemoteMemory::event_sync(std::uint64_t a,TcpDeadline d){return call(MemoryOp::event_sync,words({a}),0,d);}
MemoryReply RemoteMemory::stream_wait_event(std::uint64_t a,std::uint64_t b,TcpDeadline d){if(!a&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};return call(MemoryOp::stream_wait_event,words({a,b}),0,d);}
MemoryReply RemoteMemory::nvlink_topology(const DeviceUuid& target,NvlinkTopology& out,TcpDeadline d){
  out={};if(!nvlink_topology_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::nvlink_topology,std::vector<std::uint8_t>(target.begin(),target.end()),24,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    NvlinkTopology v{static_cast<std::uint32_t>(get(r.data,0,4)),static_cast<std::uint32_t>(get(r.data,4,4)),
      static_cast<std::uint32_t>(get(r.data,8,4)),static_cast<std::uint32_t>(get(r.data,12,4)),
      static_cast<std::uint32_t>(get(r.data,16,4)),get(r.data,20,4)==1};
    if(!v.inspected||(v.inspected&~nvlink_scan_mask)||(v.active&~v.inspected)||(v.classified&~v.active)||
       ((v.switch_links|v.peer_links)&~v.classified)||(v.switch_links&v.peer_links)||get(r.data,20,4)>1||
       (v.peer_links&&(!v.target_present||!valid_uuid(target)))||(v.target_present&&!valid_uuid(target))){
      r.io=IoStatus::invalid_frame;stream_.reset();
    }else out=v;
  }
  return r;
}
MemoryReply RemoteMemory::gpu_topology(const DeviceUuid& target,GpuTopology& out,TcpDeadline d){
  out={};if(!gpu_topology_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::gpu_topology,std::vector<std::uint8_t>(target.begin(),target.end()),24,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    GpuTopology v{static_cast<std::uint32_t>(get(r.data,0,4)),static_cast<std::uint32_t>(get(r.data,4,4)),
      static_cast<std::uint32_t>(get(r.data,8,4)),static_cast<std::uint32_t>(get(r.data,12,4)),
      static_cast<std::uint32_t>(get(r.data,16,4)),static_cast<std::uint32_t>(get(r.data,20,4))};
    auto bounded=[](std::uint32_t x,std::uint32_t max){return x==topology_unknown||x<=max;};
    if(!bounded(v.numa,0x7fffffffu)||!bounded(v.pcie_width,64)||!bounded(v.pcie_mgtps,256000)||
       !bounded(v.peer_access,1)||!bounded(v.native_atomics,1)||
       (v.peer_access!=1&&(v.performance_rank!=topology_unknown||v.native_atomics!=topology_unknown))){
      r.io=IoStatus::invalid_frame;stream_.reset();
    }else out=v;
  }
  return r;
}
MemoryReply RemoteMemory::gpu_location(GpuLocation& out,TcpDeadline d){
  out={};if(!gpu_location_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::gpu_location,{},48,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    GpuLocation value{};
    std::copy_n(r.data.begin(),16,value.uuid.begin());std::copy_n(r.data.begin()+16,32,value.pci_bus_id.begin());
    if(!valid_uuid(value.uuid)||!value.pci_bus_id[0]||
       std::find(value.pci_bus_id.begin(),value.pci_bus_id.end(),0)==value.pci_bus_id.end()){
      r.io=IoStatus::invalid_frame;stream_.reset();
    }else out=value;
  }
  return r;
}
MemoryReply RemoteMemory::peer_link_samples(PeerLinkTable& out,TcpDeadline d){
  out={};if(!supports_peer_link_samples())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::peer_link_samples,{},peer_link_table_bytes,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    PeerLinkTable value{};
    for(std::size_t i=0;i<value.size();++i){
      auto p=i*32;auto& s=value[i];s={get(r.data,p),get(r.data,p+8),get(r.data,p+16),get(r.data,p+24)};
      if(s.samples>1024||(!s.samples?(s.bytes||s.admission_ns||s.payload_ns):
        (s.bytes<s.samples||s.bytes>s.samples*peer_transfer_limit||s.admission_ns<s.samples||s.payload_ns<s.samples))){
        r.io=IoStatus::invalid_frame;stream_.reset();return r;
      }
    }
    out=value;
  }
  return r;
}
MemoryReply RemoteMemory::peer_route_stats(std::uint64_t peer,PeerRouteStats& out,TcpDeadline d){
  out={};
  if(!peer_bit(peer))return {IoStatus::ok,MemoryStatus::invalid};
  if(!peer_route_stats_enabled(caps_))return {IoStatus::ok,MemoryStatus::unavailable};
  const bool v2=supports_peer_route_stats_v2();
  auto r=call(v2?MemoryOp::peer_route_stats_v2:MemoryOp::peer_route_stats,words({peer}),v2?peer_route_stats_v2_bytes:peer_route_stats_bytes,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    std::size_t offset=0;
    for(auto* direction:{&out.outgoing,&out.incoming}){
      for(std::size_t j=0;j<(v2?peer_route_count:3);++j){
        direction->routes[j]={get(r.data,offset),get(r.data,offset+8),get(r.data,offset+16)};offset+=24;
      }
      direction->rdma_fallbacks=get(r.data,offset);direction->policy_tls=get(r.data,offset+8);offset+=16;
      if(v2){direction->gdr_fallbacks=get(r.data,offset);direction->policy_bypass_gdr=get(r.data,offset+8);offset+=16;}
    }
  }
  return r;
}
MemoryReply RemoteMemory::peer_ipc_stats(PeerIpcStats& out,TcpDeadline d){
  out={};if(!supports_peer_directory()||!caps_.extensions.has(extension_peer_ipc_stats))return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::peer_ipc_stats,{},16,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)out={get(r.data,0),get(r.data,8)};
  return r;
}
MemoryReply RemoteMemory::peer_stats(PeerTransportStats& out,TcpDeadline d){
  out={};if(!supports_peer_reuse())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::peer_stats,{},24,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)out={get(r.data,0),get(r.data,8),get(r.data,16)};
  return r;
}
MemoryReply RemoteMemory::peer_channel_probe(std::uint64_t peer,bool outgoing,TcpDeadline d){
  if(!supports_peer_recovery())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!peer_bit(peer))return {IoStatus::ok,MemoryStatus::invalid};
  return call(MemoryOp::peer_channel_probe,words({peer,outgoing?1u:0u}),0,d);
}
MemoryReply RemoteMemory::peer_channel_reset(std::uint64_t peer,bool outgoing,TcpDeadline d){
  if(!supports_peer_recovery())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!peer_bit(peer))return {IoStatus::ok,MemoryStatus::invalid};
  return call(MemoryOp::peer_channel_reset,words({peer,outgoing?1u:0u}),0,d);
}
MemoryReply RemoteMemory::peer_locality(std::uint64_t& out,TcpDeadline d){
  out=0;if(!supports_peer_locality())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::peer_locality,{},8,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)out=get(r.data,0);
  return r;
}
MemoryReply RemoteMemory::peer_directory(PeerDirectory& out,TcpDeadline d){
  out={};if(!supports_peer_directory())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::peer_directory,{},16,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    out={get(r.data,0),get(r.data,8)};
    if((out.id&&!peer_bit(out.id))||(!out.id&&out.allowed)||(peer_bit(out.id)&out.allowed)){
      out={};r.io=IoStatus::invalid_frame;stream_.reset();
    }
  }
  return r;
}
MemoryReply RemoteMemory::peer_prepare(std::uint64_t h,std::uint64_t off,std::uint64_t n,PeerTicket& ticket,TcpDeadline d,std::uint64_t source,bool reuse,bool source_ipc,bool source_rdma,bool source_rdma_reuse,bool source_gdr,bool source_gdr_reuse,bool source_gdr_aead,bool source_rdma_fragments){
  ticket={};
  if(!supports_peer_transfer())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!h||!n||n>peer_transfer_limit||n>std::numeric_limits<std::uint64_t>::max()-off)return {IoStatus::ok,MemoryStatus::invalid};
  if(source&&(!peer_bit(source)||!supports_peer_directory()))return {IoStatus::ok,MemoryStatus::invalid};
  if(reuse&&(!source||!supports_peer_reuse()))return {IoStatus::ok,MemoryStatus::invalid};
  auto data=words({h,off,n});if(source)put(data,source);
  const std::uint64_t routes=(source_ipc&&supports_peer_ipc_consent()?1u:0u)|(source_rdma&&supports_peer_rdma()?2u:0u)|
    (reuse&&source_rdma&&source_rdma_reuse&&supports_peer_rdma_reuse()?4u:0u)|
    (source_rdma&&source_gdr&&supports_peer_gdr()?8u:0u)|
    (reuse&&source_rdma&&source_rdma_reuse&&source_gdr&&source_gdr_reuse&&supports_peer_gdr_reuse()?16u:0u)|
    (source_rdma&&source_gdr_aead&&supports_peer_gdr_aead()?32u:0u)|
    (source_rdma&&source_rdma_fragments&&supports_peer_rdma_fragments()?64u:0u);
  if(source&&routes)put(data,routes);
  auto r=call(reuse?MemoryOp::peer_prepare_reuse:source?MemoryOp::peer_prepare_from:MemoryOp::peer_prepare,std::move(data),34,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    ticket.port=static_cast<std::uint16_t>(get(r.data,0,2));
    std::copy_n(r.data.begin()+2,ticket.token.size(),ticket.token.begin());
    if(!ticket.port){r.io=IoStatus::invalid_frame;stream_.reset();}
  }
  return r;
}
MemoryReply RemoteMemory::start_peer(MemoryOp op,std::vector<std::uint8_t> data,TcpDeadline d,std::uint64_t stream,std::uint64_t event){
  const bool ordered=stream||event;
  if(ordered&&(!stream||!event))return {IoStatus::ok,MemoryStatus::invalid};
  if(!(ordered?supports_peer_ordered():supports_peer_completion()))return {IoStatus::ok,MemoryStatus::unavailable};
  if(peer_receipt_)return {IoStatus::ok,MemoryStatus::limit};
  std::vector<std::uint8_t> payload;payload.reserve((ordered?20:4)+data.size());
  put(payload,static_cast<std::uint32_t>(op),4);
  if(ordered){put(payload,stream);put(payload,event);}
  payload.insert(payload.end(),data.begin(),data.end());
  const auto expected=next_;
  auto r=call(ordered?MemoryOp::peer_start_ordered:MemoryOp::peer_start,std::move(payload),8,d);
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
    if(r.handle!=expected){r.io=IoStatus::invalid_frame;stream_.reset();}
    else peer_receipt_=r.handle;
  }
  return r;
}
MemoryReply RemoteMemory::peer_receive_start(TcpDeadline d){
  return start_peer(MemoryOp::peer_receive,{},d);
}
MemoryReply RemoteMemory::peer_send_start(std::uint64_t h,std::uint64_t off,std::uint64_t n,const PeerTicket& ticket,TcpDeadline d,std::uint64_t destination,bool reuse){
  if(!supports_peer_completion())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!h||!n||n>peer_transfer_limit||!ticket.port||n>std::numeric_limits<std::uint64_t>::max()-off||
     (destination&&(!peer_bit(destination)||!supports_peer_directory()))||
     (reuse&&(!destination||!supports_peer_reuse())))return {IoStatus::ok,MemoryStatus::invalid};
  auto data=words({h,off,n});put(data,ticket.port,2);data.insert(data.end(),ticket.token.begin(),ticket.token.end());
  if(destination)put(data,destination);
  return start_peer(reuse?MemoryOp::peer_send_reuse:destination?MemoryOp::peer_send_to:MemoryOp::peer_send,std::move(data),d);
}
MemoryReply RemoteMemory::peer_receive_ordered(std::uint64_t stream,std::uint64_t event,TcpDeadline d){
  if(!stream||!event)return {IoStatus::ok,MemoryStatus::invalid};
  return start_peer(MemoryOp::peer_receive,{},d,stream,event);
}
MemoryReply RemoteMemory::peer_send_ordered(std::uint64_t h,std::uint64_t off,std::uint64_t n,const PeerTicket& ticket,std::uint64_t stream,std::uint64_t event,TcpDeadline d,std::uint64_t destination,bool reuse){
  if(!supports_peer_ordered())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!stream||!event||!h||!n||n>peer_transfer_limit||!ticket.port||n>std::numeric_limits<std::uint64_t>::max()-off||
     (destination&&(!peer_bit(destination)||!supports_peer_directory()))||
     (reuse&&(!destination||!supports_peer_reuse())))return {IoStatus::ok,MemoryStatus::invalid};
  auto data=words({h,off,n});put(data,ticket.port,2);data.insert(data.end(),ticket.token.begin(),ticket.token.end());
  if(destination)put(data,destination);
  return start_peer(reuse?MemoryOp::peer_send_reuse:destination?MemoryOp::peer_send_to:MemoryOp::peer_send,std::move(data),d,stream,event);
}
MemoryReply RemoteMemory::peer_side_work(std::uint64_t peer,MemoryOp operation,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,std::uint64_t stream,TcpDeadline d){
  if(!supports_peer_side_work())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!peer||peer!=peer_receipt_||!dst||!src||dst==src||!stream||!n||n>peer_transfer_limit||
     n>std::numeric_limits<std::uint64_t>::max()-doff||n>std::numeric_limits<std::uint64_t>::max()-soff||
     (operation!=MemoryOp::copy_async&&operation!=MemoryOp::reduce_f32_async))return {IoStatus::ok,MemoryStatus::invalid};
  auto data=words({peer});put(data,static_cast<std::uint32_t>(operation),4);
  for(auto value:{dst,doff,src,soff,n,stream})put(data,value);
  auto r=call(MemoryOp::peer_side_work,std::move(data),8,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
  return r;
}
MemoryReply RemoteMemory::peer_completion(std::uint64_t receipt,TcpDeadline d){
  if(!supports_peer_completion())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!receipt||receipt!=peer_receipt_)return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::peer_completion,words({receipt}),0,d);
  if(r.io!=IoStatus::ok||r.status!=MemoryStatus::not_ready)peer_receipt_=0;
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
  return r;
}
MemoryReply RemoteMemory::peer_receive(TcpDeadline d){
  if(!supports_peer_transfer())return {IoStatus::ok,MemoryStatus::unavailable};
  auto r=call(MemoryOp::peer_receive,{},0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
  return r;
}
MemoryReply RemoteMemory::peer_send(std::uint64_t h,std::uint64_t off,std::uint64_t n,const PeerTicket& ticket,TcpDeadline d,std::uint64_t destination,bool reuse){
  if(!supports_peer_transfer())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!h||!n||n>peer_transfer_limit||!ticket.port||n>std::numeric_limits<std::uint64_t>::max()-off)return {IoStatus::ok,MemoryStatus::invalid};
  auto data=words({h,off,n});put(data,ticket.port,2);data.insert(data.end(),ticket.token.begin(),ticket.token.end());
  if(destination&&(!peer_bit(destination)||!supports_peer_directory()))return {IoStatus::ok,MemoryStatus::invalid};
  if(reuse&&(!destination||!supports_peer_reuse()))return {IoStatus::ok,MemoryStatus::invalid};
  if(destination)put(data,destination);
  auto r=call(reuse?MemoryOp::peer_send_reuse:destination?MemoryOp::peer_send_to:MemoryOp::peer_send,std::move(data),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
  return r;
}
MemoryReply RemoteMemory::peer_cancel(TcpDeadline d){
  if(!supports_peer_transfer())return {IoStatus::ok,MemoryStatus::unavailable};
  return call(MemoryOp::peer_cancel,{},0,d);
}
MemoryReply RemoteMemory::prepare_reduce_f32(TcpDeadline d){
  if(!supports_reduce_f32())return {IoStatus::ok,MemoryStatus::unavailable};
  return call(MemoryOp::reduce_f32_prepare,{},0,d);
}
MemoryReply RemoteMemory::reduce_add_f32_async(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,std::uint64_t stream,TcpDeadline d){
  if(!supports_reduce_f32_async())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!stream||!dst||!src||!n||n>reduction_max_bytes||n%4||doff%4||soff%4||
     n>std::numeric_limits<std::uint64_t>::max()-doff||n>std::numeric_limits<std::uint64_t>::max()-soff||
     copy_graph_overlap(dst,doff,n,src,soff,n))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::reduce_f32_async,words({dst,doff,src,soff,n,stream}),8,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
  return r;
}
MemoryReply RemoteMemory::reduce_add_f32(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n,TcpDeadline d){
  if(!supports_reduce_f32())return {IoStatus::ok,MemoryStatus::unavailable};
  if(!dst||!src||!n||n>reduction_max_bytes||n%4||doff%4||soff%4||n>std::numeric_limits<std::uint64_t>::max()-doff||n>std::numeric_limits<std::uint64_t>::max()-soff||copy_graph_overlap(dst,doff,n,src,soff,n))return {IoStatus::ok,MemoryStatus::invalid};
  auto r=call(MemoryOp::reduce_f32_add,words({dst,doff,src,soff,n}),0,d);
  if(r.io!=IoStatus::ok||r.status==MemoryStatus::driver_error)stream_.reset();
  return r;
}
MemoryReply RemoteMemory::context_sync(TcpDeadline d){return call(MemoryOp::context_sync,{},0,d);}
MemoryReply RemoteMemory::load_ptx(std::string_view p,TcpDeadline d){
  if(p.empty()||p.size()>max_ptx_bytes||p.size()>caps_.frame_limit)return {IoStatus::invalid_frame};
  return call(MemoryOp::module_load,std::vector<std::uint8_t>(p.begin(),p.end()),8,d);
}
MemoryReply RemoteMemory::load_image(ImageKind kind,std::span<const std::uint8_t> image,TcpDeadline d){
  if(caps_.frame_limit<4||image.size()>caps_.frame_limit-4||!valid_module_image(kind,image))return {IoStatus::invalid_frame};
  std::vector<std::uint8_t> b;put(b,static_cast<std::uint32_t>(kind),4);b.insert(b.end(),image.begin(),image.end());
  return call(MemoryOp::module_image_load,std::move(b),8,d);
}
MemoryReply RemoteMemory::unload_module(std::uint64_t m,TcpDeadline d){return call(MemoryOp::module_unload,words({m}),0,d);}
MemoryReply RemoteMemory::get_function(std::uint64_t m,std::string_view name,TcpDeadline d){
  if(name.empty()||name.size()>255)return {IoStatus::invalid_frame};
  auto b=words({m});b.insert(b.end(),name.begin(),name.end());return call(MemoryOp::function_get,std::move(b),8,d);
}
MemoryReply RemoteMemory::parameter_info(std::uint64_t f,std::uint64_t index,TcpDeadline d){
  if(index>max_kernel_args)return {IoStatus::invalid_frame};
  return call(MemoryOp::function_param_info,words({f,index}),16,d);
}
MemoryReply RemoteMemory::release_function(std::uint64_t f,TcpDeadline d){return call(MemoryOp::function_release,words({f}),0,d);}
MemoryReply RemoteMemory::launch(std::uint64_t f,std::uint64_t s,LaunchShape shape,std::span<const KernelArg> args,TcpDeadline d){if(!s&&!(caps_.features&feature_legacy_stream))return {IoStatus::ok,MemoryStatus::unavailable};
  if(args.size()>max_kernel_args)return {IoStatus::invalid_frame};
  for(auto a:args)if((a.kind==ArgKind::u8||a.kind==ArgKind::u16)&&!(caps_.features&feature_small_scalar))return {IoStatus::invalid_frame};
  auto b=words({f,s});for(auto v:shape.grid)put(b,v,4);for(auto v:shape.block)put(b,v,4);
  put(b,shape.shared_bytes,4);put(b,args.size(),4);
  for(auto a:args){put(b,static_cast<std::uint32_t>(a.kind),4);put(b,a.value);put(b,a.offset);}
  return call(MemoryOp::kernel_launch,std::move(b),0,d);
}
}
