// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/tls.hpp>
#include <rinfabric/session.hpp>
#include <rinfabric/memory_rpc.hpp>
#include <rinfabric/collective.hpp>
#include <rinfabric/distributed_collective.hpp>
#include <rinfabric/tile_prefetch.hpp>
#include <rinfabric/group_phase_plan.hpp>
#include <rinfabric/async_collective.hpp>
#include <rinfabric/optimization_policy.hpp>
#include <future>
#include <atomic>
#include <bit>
#include <cstring>
#include <map>
#include <thread>
#include <utility>
#include <iostream>
#include <limits>
#include <filesystem>
#ifdef __linux__
#include <unistd.h>
#include <cstdio>
#endif
using namespace rinfabric;
using namespace std::chrono_literals;
namespace {
struct StagingTrace {
  unsigned transient=0,limited=0,busy=0,cancelled=0;
  bool waiting=false,allow_upload_reservations=false,allow_download_reservations=false;
  std::size_t checked_uploads=0;
};
struct StagingBackend final:MemoryBackend {
  StagingTrace& trace;
  explicit StagingBackend(StagingTrace& t):trace(t){}
  DeviceAddress next=4096;
  std::array<std::uint64_t,8> downloads{};
  bool second_ready=false;
  MemoryStatus download_async(DeviceAddress,std::size_t,NativeObject,std::uint64_t id)override{
    for(auto& slot:downloads)if(!slot){slot=id;return MemoryStatus::ok;}return MemoryStatus::limit;
  }
  MemoryStatus collect_download(std::uint64_t id,std::span<std::uint8_t> out)override{
    for(auto& slot:downloads)if(slot==id){
      if(id==2&&!second_ready){second_ready=true;return MemoryStatus::not_ready;}
      std::fill(out.begin(),out.end(),static_cast<std::uint8_t>(id));slot=0;return MemoryStatus::ok;
    }
    return MemoryStatus::invalid;
  }
  MemoryStatus allocate(std::size_t n,DeviceAddress& address)override{address=next;next+=n+4096;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
  MemoryStatus upload_async(DeviceAddress,std::span<const std::uint8_t> data,NativeObject)override{
    if(trace.allow_download_reservations){
      for(std::size_t i=0;i<data.size();++i)if(data[i]!=static_cast<std::uint8_t>(i%251))return MemoryStatus::invalid;
      ++trace.checked_uploads;
    }
    return MemoryStatus::ok;
  }
  MemoryStatus copy_async(DeviceAddress,DeviceAddress,std::size_t,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus synchronize_context()override{return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::unavailable;}
  MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::unavailable;}
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::unavailable;}
  MemoryStatus transfer_credits(TransferCredits& out)override{out={8,0};return MemoryStatus::ok;}
  MemoryStatus reserve_staging(bool download,std::uint64_t count)override{
    if(download)return trace.allow_download_reservations&&count&&count<=8?MemoryStatus::ok:MemoryStatus::unavailable;
    if(trace.allow_upload_reservations)return count&&count<=8?MemoryStatus::ok:MemoryStatus::invalid;
    switch(count){
      case 1:
        trace.waiting=++trace.transient<=2;
        return trace.waiting?MemoryStatus::staging_busy:MemoryStatus::ok;
      case 2:
        ++trace.limited;trace.waiting=false;return MemoryStatus::limit;
      case 3:
        ++trace.busy;trace.waiting=true;return MemoryStatus::staging_busy;
      default:return MemoryStatus::invalid;
    }
  }
  void cancel_staging_wait()noexcept override{++trace.cancelled;trace.waiting=false;}
};
bool staging_roundtrip(const TlsConfig& client,const TlsConfig& server,bool control){
  auto pair=make_loopback_pair();
  if(!pair.client||!pair.server)return false;
  constexpr auto base=feature_memory|feature_sync|feature_sync_query|feature_async_d2d|
                      feature_async_h2d|feature_transfer_credits|feature_staging_reserve|feature_legacy_stream;
  constexpr auto extensions=feature_staging_control|feature_transfer_receipts;
  const auto requested=base|extensions;
  const auto offered=base|(control?extensions:0u);
  auto deadline=std::chrono::steady_clock::now()+8s;
  StagingTrace trace;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,status);
    if(!stream)return false;
    auto negotiated=negotiate_server(*stream,{1,offered,1024},base,deadline);
    if(negotiated.status!=IoStatus::ok||negotiated.agreed.features!=offered)return false;
    return serve_memory_session(std::move(stream),negotiated.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<StagingBackend>(trace);
    },64,8,8s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,status);
    if(stream){
      auto negotiated=negotiate_client(*stream,{1,requested,1024},base,deadline);
      if(negotiated.status==IoStatus::ok&&negotiated.agreed.features==offered){
        RemoteMemory remote(std::move(stream),negotiated.agreed);
        auto is=[](const MemoryReply& r,MemoryStatus expected){return r.io==IoStatus::ok&&r.status==expected;};
        ok=is(remote.open(0,deadline),MemoryStatus::ok)&&
           is(remote.reserve_staging(false,1,deadline),MemoryStatus::ok);
        if(ok&&control){
          ok=is(remote.reserve_staging(false,2,deadline),MemoryStatus::limit)&&
             is(remote.reserve_staging(false,3,deadline),MemoryStatus::staging_busy);
          if(ok)ok=is(remote.cancel_staging_wait(deadline),MemoryStatus::ok)&&
                   is(remote.reserve_staging(false,1,deadline),MemoryStatus::ok);
        }else if(ok){
          ok=is(remote.cancel_staging_wait(deadline),MemoryStatus::unavailable);
        }
        if(ok){
          auto a=remote.allocate(16,deadline),b=remote.allocate(16,deadline);
          std::array<std::uint8_t,16> data{};
          ok=is(a,MemoryStatus::ok)&&is(b,MemoryStatus::ok);
          if(ok){
            auto upload=remote.upload_async(a.handle,0,data,0,deadline);
            auto copy=remote.copy_async(b.handle,0,a.handle,0,16,0,deadline);
            ok=is(upload,MemoryStatus::ok)&&is(copy,MemoryStatus::ok);
            if(ok&&control){
              ok=upload.handle&&copy.handle&&upload.handle!=copy.handle&&
                 is(remote.query_transfer(upload.handle,deadline),MemoryStatus::not_ready)&&
                 is(remote.query_transfer(copy.handle,deadline),MemoryStatus::not_ready)&&
                 is(remote.context_sync(deadline),MemoryStatus::ok)&&
                 is(remote.query_transfer(upload.handle,deadline),MemoryStatus::ok)&&
                 is(remote.query_transfer(copy.handle,deadline),MemoryStatus::ok)&&
                 is(remote.query_transfer(copy.handle+1,deadline),MemoryStatus::invalid);
            }else if(ok){
              std::array<std::uint64_t,1> ids{1};
              std::array<MemoryStatus,1> states{};
              ok=!upload.handle&&!copy.handle&&
                 is(remote.query_transfers(ids,states,deadline),MemoryStatus::unavailable)&&
                 is(remote.query_transfer(1,deadline),MemoryStatus::unavailable)&&
                 is(remote.context_sync(deadline),MemoryStatus::ok);
            }
            if(ok)ok=is(remote.free(a.handle,deadline),MemoryStatus::ok)&&is(remote.free(b.handle,deadline),MemoryStatus::ok);
          }
        }
        const auto closed=remote.close(deadline);
        ok=ok&&is(closed,MemoryStatus::ok);
      }
    }
  }
  const bool served=worker.get();
  if(!served||!ok||trace.waiting)return false;
  if(control)return trace.transient==4&&trace.limited==1&&trace.busy>1&&trace.cancelled==2;
  return trace.transient==3&&trace.limited==0&&trace.busy==0&&trace.cancelled==0;
}
bool receipt_chunks_roundtrip(const TlsConfig& client,const TlsConfig& server,bool v2,bool direct=false){
  auto pair=make_loopback_pair();
  if(!pair.client||!pair.server)return false;
  const auto features=feature_memory|feature_sync|feature_sync_query|feature_async_d2d|
                          feature_async_h2d|feature_legacy_stream|feature_transfer_receipts|feature_transfer_query_batch|feature_dependency_retire|feature_submission_batch|(v2?(feature_submission_batch_v2|feature_submission_batch_staging|feature_async_d2h|feature_download_collect_batch|feature_transfer_credits|feature_staging_reserve|feature_staging_control):0u);
  auto deadline=std::chrono::steady_clock::now()+8s;
  StagingTrace trace;
  // Receipt success fixture must not inherit the deliberate reservation
  // rejection/timeout script used by staging_roundtrip.
  trace.allow_upload_reservations=true;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,status);
    if(!stream)return false;
    auto agreed=negotiate_server(*stream,{1,features,1024},features,deadline);
    if(agreed.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),agreed.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<StagingBackend>(trace);
    },8192,8,8s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,status);
    if(stream){
      auto agreed=negotiate_client(*stream,{1,features,1024},features,deadline);
      if(agreed.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),agreed.agreed);remote.enable_tls_exchange(direct);
        auto is=[](const MemoryReply& r,MemoryStatus s){return r.io==IoStatus::ok&&r.status==s;};
        if(is(remote.open(0,deadline),MemoryStatus::ok)){
          auto a=remote.allocate(2500,deadline);
          std::array<std::uint8_t,2500> data{};
          std::array<std::uint64_t,3> receipts{};
          if(is(a,MemoryStatus::ok)){
            auto bad=remote.upload_async_all(a.handle,0,data,0,deadline,std::span<std::uint64_t>(receipts).first(2));
            auto result=remote.upload_async_all(a.handle,0,data,0,deadline,receipts);
            ok=bad.io==IoStatus::ok&&bad.status==MemoryStatus::invalid&&!bad.completed&&
               result.io==IoStatus::ok&&result.status==MemoryStatus::ok&&result.completed==data.size()&&
               receipts[0]&&receipts[0]<receipts[1]&&receipts[1]<receipts[2];
            std::array<std::uint64_t,4> ids{receipts[0],receipts[1],receipts[2],receipts[2]+1};
            std::array<MemoryStatus,4> states{};
            auto malformed=remote.query_transfers(ids,std::span(states).first(3),deadline);
            ok=ok&&is(malformed,MemoryStatus::invalid)&&is(remote.query_transfers(ids,states,deadline),MemoryStatus::ok)&&
               states[0]==MemoryStatus::not_ready&&states[1]==MemoryStatus::not_ready&&states[2]==MemoryStatus::not_ready&&states[3]==MemoryStatus::invalid;
            ok=ok&&is(remote.context_sync(deadline),MemoryStatus::ok)&&
               is(remote.query_transfers(ids,states,deadline),MemoryStatus::ok)&&
               states[0]==MemoryStatus::ok&&states[1]==MemoryStatus::ok&&states[2]==MemoryStatus::ok&&states[3]==MemoryStatus::invalid;
            for(auto id:receipts)ok=ok&&is(remote.query_transfer(id,deadline),MemoryStatus::ok);
            auto b=remote.allocate(2500,deadline);
            if(is(b,MemoryStatus::ok)){
              std::array commands{SubmissionCommand::copy(b.handle,0,a.handle,0,16,0),
                 SubmissionCommand::copy(b.handle,2500,a.handle,0,16,0),
                 SubmissionCommand::copy(a.handle,0,b.handle,0,16,0)};
              std::array<SubmissionResult,3> results{};
              ok=ok&&is(remote.submit_batch(commands,results,deadline),MemoryStatus::ok)&&
                 results[0].attempted&&results[0].status==MemoryStatus::ok&&results[0].receipt&&
                 results[1].attempted&&results[1].status==MemoryStatus::invalid&&!results[1].receipt&&!results[2].attempted;
              ok=ok&&is(remote.context_sync(deadline),MemoryStatus::ok)&&
                 is(remote.query_transfer(results[0].receipt,deadline),MemoryStatus::ok)&&is(remote.free(b.handle,deadline),MemoryStatus::ok);
            }else ok=false;
            if(v2){
              auto payload=std::make_shared<const std::vector<std::uint8_t>>(8,0x45);
              std::array commands{SubmissionCommand::upload(a.handle,0,0,payload),
                SubmissionCommand::upload(a.handle,8,0,payload)};
              std::array<SubmissionResult,2> results{};
              ok=ok&&is(remote.submit_batch(commands,results,deadline),MemoryStatus::ok)&&
                 results[0].attempted&&results[0].status==MemoryStatus::ok&&results[0].receipt&&
                 results[1].attempted&&results[1].status==MemoryStatus::ok&&results[1].receipt>results[0].receipt;
              ok=ok&&is(remote.context_sync(deadline),MemoryStatus::ok)&&
                 is(remote.query_transfer(results[1].receipt,deadline),MemoryStatus::ok);
            }
            if(v2&&ok){
              auto d1=remote.download_async(a.handle,0,8,0,deadline);
              auto d2=remote.download_async(a.handle,8,8,0,deadline);
              auto d3=remote.download_async(a.handle,16,8,0,deadline);
              std::array requests{DownloadRequest{d1.handle,8},DownloadRequest{d2.handle,8},DownloadRequest{d3.handle,8}};
              std::array<std::uint8_t,24> scratch{};scratch.fill(0xcc);
              auto duplicate=requests;duplicate[1]=duplicate[0];
              auto bad=remote.collect_download_batch(duplicate,scratch,deadline);
              auto before=remote.metrics();
              auto prefix=remote.collect_download_batch(requests,scratch,deadline);
              ok=is(d1,MemoryStatus::ok)&&is(d2,MemoryStatus::ok)&&is(d3,MemoryStatus::ok)&&
                 bad.io==IoStatus::ok&&bad.status==MemoryStatus::invalid&&!bad.completed&&
                 prefix.io==IoStatus::ok&&prefix.status==MemoryStatus::not_ready&&prefix.completed==8&&
                 scratch[0]==1&&scratch[7]==1&&scratch[8]==0xcc&&scratch[23]==0xcc;
              auto suffix=remote.collect_download_batch(std::span(requests).subspan(1),std::span(scratch).subspan(8),deadline);
              ok=ok&&suffix.io==IoStatus::ok&&suffix.status==MemoryStatus::ok&&suffix.completed==16&&
                 scratch[8]==2&&scratch[23]==3&&is(remote.collect_download(d1.handle,8,deadline),MemoryStatus::invalid);
              auto after=remote.metrics();
              ok=ok&&after.collection_batches-before.collection_batches==2&&after.collection_records-before.collection_records==5&&
                after.collection_ok-before.collection_ok==3&&after.collection_bytes-before.collection_bytes==24&&
                after.collection_partial-before.collection_partial==1&&after.collection_not_ready-before.collection_not_ready==1&&
                after.collection_direct_batches-before.collection_direct_batches==(direct?2u:0u)&&
                after.collection_direct_bytes-before.collection_direct_bytes==(direct?40u:0u);
            }
            ok=ok&&is(remote.free(a.handle,deadline),MemoryStatus::ok);
          }
          const auto closed=remote.close(deadline);ok=ok&&is(closed,MemoryStatus::ok);
        }
      }
    }
  }
  return worker.get()&&ok;
}
// Actual authenticated loopback RPC benchmark, fake device backend.
// Counts are regression assertions; timing is informational, not a CI gate.
bool rpc_batch_benchmark(const TlsConfig& client,const TlsConfig& server){
  auto pair=make_loopback_pair();
  if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_legacy_stream|submission_batch_features|feature_submission_batch_v2|feature_query_pipeline|feature_transfer_query_batch;
  auto deadline=std::chrono::steady_clock::now()+20s;
  StagingTrace trace;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,status);
    if(!stream)return false;
    auto agreed=negotiate_server(*stream,{1,features,1024},features,deadline);
    if(agreed.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),agreed.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<StagingBackend>(trace);
    },8192,8,20s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,status);
    if(stream){
      auto agreed=negotiate_client(*stream,{1,features,1024},features,deadline);
      if(agreed.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),agreed.agreed);
        auto is=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(1024,deadline),b=remote.allocate(1024,deadline);
          if(is(a)&&is(b)){
            constexpr std::size_t count=8;
            std::array<SubmissionCommand,count> commands{};
            std::array<SubmissionResult,count> results{};
            for(std::size_t i=0;i<count;++i)commands[i]=SubmissionCommand::copy(b.handle,i*16,a.handle,i*16,16,0);
            remote.reset_metrics();ok=true;
            for(std::size_t i=0;i<count;++i)ok=is(remote.copy_async(b.handle,i*16,a.handle,i*16,16,0,deadline))&&ok;
            auto sequential=remote.metrics();
            ok=is(remote.context_sync(deadline))&&ok;
            remote.reset_metrics();
            auto invalid=remote.submit_batch(commands,std::span(results).first(1),deadline);
            ok=ok&&invalid.io==IoStatus::ok&&invalid.status==MemoryStatus::invalid&&remote.metrics().requests==0;
            ok=is(remote.submit_batch(commands,results,deadline))&&ok;
            auto batched=remote.metrics();
            for(auto result:results)ok=ok&&result.attempted&&result.status==MemoryStatus::ok&&result.receipt;
            auto frames=[](const RpcMetrics& m,std::uint64_t n){
              std::uint64_t samples=0;for(auto v:m.latency_bins)samples+=v;
              return m.requests==n&&m.tx_frames==n&&m.rx_frames==n&&samples==n&&!m.io_errors&&!m.status_errors&&!m.invalid_batch_replies;
            };
            ok=ok&&frames(sequential,count)&&frames(batched,1)&&
               sequential.tx_bytes==count*(header_size+48)&&sequential.rx_bytes==count*(header_size+12)&&
               batched.tx_bytes==header_size+count*56&&batched.rx_bytes==header_size+4+count*submission_result_bytes&&
               !sequential.submission_batches&&batched.submission_batches==1&&batched.submission_records==count&&
               batched.submission_ok==count&&!batched.submission_skipped;
            std::cout<<"{\"benchmark\":\"dtod_loopback\",\"backend\":\"fake\",\"commands\":"<<count
                     <<",\"sequential\":"<<sequential.json()<<",\"batched\":"<<batched.json()<<"}\n";
            ok=is(remote.context_sync(deadline))&&ok;
            std::array<std::uint64_t,10> ids{};
            for(std::size_t i=0;i<8;++i)ids[i]=results[i].receipt;
            ids[8]=results[0].receipt;ids[9]=std::numeric_limits<std::uint64_t>::max();
            std::array<MemoryStatus,10> serial{},pipelined{};
            remote.reset_metrics();
            for(std::size_t i=0;i<ids.size();++i){
              auto r=remote.query_transfer(ids[i],deadline);ok=ok&&r.io==IoStatus::ok;serial[i]=r.status;
            }
            auto queries=remote.metrics();
            remote.reset_metrics();
            auto bad_ids=ids;bad_ids.back()=0;
            auto rejected=remote.query_transfers_pipelined(bad_ids,pipelined,deadline);
            ok=ok&&rejected.io==IoStatus::ok&&rejected.status==MemoryStatus::invalid&&!remote.metrics().requests;
            ok=is(remote.query_transfers_pipelined(ids,pipelined,deadline))&&ok;
            auto pipeline=remote.metrics();
            ok=ok&&pipelined==serial&&pipelined[0]==MemoryStatus::ok&&pipelined[9]==MemoryStatus::invalid&&
               pipeline.requests==10&&pipeline.tx_frames==10&&pipeline.rx_frames==10&&pipeline.status_errors==1&&
               pipeline.pipeline_windows==2&&pipeline.pipeline_requests==10&&pipeline.pipeline_peak_inflight==8&&
               !pipeline.pipeline_failures&&pipeline.tx_bytes==queries.tx_bytes&&pipeline.rx_bytes==queries.rx_bytes;
            std::cout<<"{\"benchmark\":\"query_pipeline_loopback\",\"backend\":\"fake\",\"sequential\":"<<queries.json()
                     <<",\"pipelined\":"<<pipeline.json()<<"}\n";
            ok=is(remote.free(a.handle,deadline))&&ok;ok=is(remote.free(b.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  return worker.get()&&ok;
}
// The test peer reads the entire window before replying. This proves that
// the client sends multiple requests without waiting for the first reply.
// Inject a duplicate response ID, truncated response, or fatal status.
bool query_pipeline_fault(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|query_pipeline_features;
  auto deadline=std::chrono::steady_clock::now()+5s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;
    auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto agreed=negotiate_server(*stream,{1,features,1024},features,deadline);
    if(agreed.status!=IoStatus::ok)return false;
    std::array<Frame,3> frames{};
    for(auto& f:frames)if(read_frame(*stream,f,1024)!=IoStatus::ok||f.header.opcode!=static_cast<unsigned>(MemoryOp::transfer_query)||f.payload.size()!=8)return false;
    if(frames[0].header.request_id+1!=frames[1].header.request_id||frames[1].header.request_id+1!=frames[2].header.request_id)return false;
    auto send=[&](std::uint32_t id,MemoryStatus status){
      return write_frame(*stream,Frame{{memory_reply_opcode,id,4},{0,0,0,static_cast<std::uint8_t>(status)}},1024)==IoStatus::ok;
    };
    if(!send(frames[0].header.request_id,MemoryStatus::ok))return false;
    if(mode==1)return send(frames[0].header.request_id,MemoryStatus::ok);
    if(mode==2)return true; // lost suffix
    if(mode==3)return send(frames[1].header.request_id,MemoryStatus::driver_error);
    return send(frames[1].header.request_id,MemoryStatus::not_ready)&&send(frames[2].header.request_id,MemoryStatus::invalid);
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto agreed=negotiate_client(*stream,{1,features,1024},features,deadline);
      if(agreed.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),agreed.agreed);
        std::array<std::uint64_t,3> ids{1,2,3};std::array<MemoryStatus,3> out{};
        auto r=remote.query_transfers_pipelined(ids,out,deadline);
        auto m=remote.metrics();
        if(!mode)ok=r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&
          out==std::array{MemoryStatus::ok,MemoryStatus::not_ready,MemoryStatus::invalid}&&!m.pipeline_failures&&m.rx_frames==3;
        else{
          ok=(mode==1?r.io==IoStatus::invalid_frame:mode==2?r.io!=IoStatus::ok:r.io==IoStatus::error&&r.status==MemoryStatus::driver_error)&&
            out==std::array{MemoryStatus::invalid,MemoryStatus::invalid,MemoryStatus::invalid}&&m.pipeline_failures==1;
          auto next=remote.query_transfer(1,deadline);
          ok=ok&&next.io==IoStatus::invalid_frame&&remote.metrics().requests==3;
        }
        ok=ok&&m.requests==3&&m.tx_frames==3&&m.pipeline_peak_inflight==3;
      }
    }
  }
  return worker.get()&&ok;
}
// Exercise real dispatcher and session range validation over authenticated
// transport with a deterministic GPU-free read backend.
struct ReadBackend final:MemoryBackend{
  bool scoped_peer_supported()const noexcept override{return true;}
  MemoryStatus synchronize_context()override{return MemoryStatus::ok;}
  MemoryStatus peer_download_completed(DeviceAddress p,std::span<std::uint8_t> out)override{return download(p,out);}
  MemoryStatus allocate(std::size_t,DeviceAddress& out)override{out=4096;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::unavailable;}
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::unavailable;}
  MemoryStatus download(DeviceAddress address,std::span<std::uint8_t> out)override{
    for(std::size_t i=0;i<out.size();++i)out[i]=static_cast<std::uint8_t>((address+i)%251);
    return MemoryStatus::ok;
  }
};
bool read_pipeline_roundtrip(const TlsConfig& client,const TlsConfig& server,bool enabled,bool scheduler=false,bool grouped=false,bool streaming=false,bool automatic=false,bool scoped=false){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  const auto marker=scheduler?feature_capability_extensions:0u;
  const auto scope_features=scoped?(feature_sync|feature_dependency_retire|feature_capability_extensions):0u;
  const auto requested=feature_memory|feature_read_pipeline|marker|scope_features;
  auto offered=feature_memory|(enabled?feature_read_pipeline:0u)|marker|scope_features;
  auto extensions=scheduler?memory_extensions(streaming):CapabilityExtensions{};
  if(!grouped)extensions.words[0]&=~(std::uint32_t{1}<<extension_read_response_window);
  auto deadline=std::chrono::steady_clock::now()+5s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto agreed=negotiate_server(*stream,{1,offered,1024,extensions},feature_memory,deadline);
    if(agreed.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),agreed.agreed,[](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<ReadBackend>();
    },16384,8,5s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto agreed=negotiate_client(*stream,{1,requested,1024,extensions},feature_memory,deadline);
      if(agreed.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),agreed.agreed);
        if(!automatic)remote.enable_read_scheduler(scheduler);
        auto is=[](auto r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(16384,deadline);
          if(is(a)){
            std::vector<std::uint8_t> serial(9*1020+17),output(serial.size(),0xff);
            bool baseline=true;
            for(std::size_t i=0;i<serial.size();){
              auto n=std::min<std::size_t>(1020,serial.size()-i);
              auto r=remote.download(a.handle,7+i,n,deadline);
              if(!is(r)||r.data.size()!=n){baseline=false;break;}
              std::copy(r.data.begin(),r.data.end(),serial.begin()+i);i+=n;
            }
            remote.reset_metrics();
            auto result=scoped?remote.collective_download_all(a.handle,7,output,deadline):(automatic?remote.download_all(a.handle,7,output,deadline):remote.download_pipelined(a.handle,7,output,deadline));
            if(enabled){
              auto m=remote.metrics();
              ok=baseline&&is(result)&&result.completed==output.size()&&serial==output&&
                m.pipeline_windows==2&&m.pipeline_requests==10&&m.pipeline_peak_inflight==8&&
                m.requests==(grouped?2u:10u)&&m.tx_frames==(grouped?2u:10u)&&m.rx_frames==10&&!m.pipeline_failures&&
                m.rx_bytes==output.size()+10*(header_size+4);
              if(grouped)ok=ok&&m.read_response_groups==2&&m.read_response_records==10&&
                m.tx_bytes==2*(header_size+read_response_window_header)+10*24;
              if(streaming)ok=ok&&m.read_stream_groups==2;
              if(scheduler)ok=ok&&m.read_scheduler_windows==2&&m.read_scheduler_reordered==(grouped&&!streaming?1u:0u)&&
                m.read_scheduler_request_peak<=read_scheduler_request_budget&&m.read_scheduler_reply_peak<=read_scheduler_reply_budget;
              for(std::size_t i=0;i<output.size();++i)ok=ok&&output[i]==(4096+7+i)%251;
            }else{
              ok=baseline&&result.io==IoStatus::ok&&result.status==MemoryStatus::unavailable&&
                !result.completed&&!remote.metrics().requests&&output.front()==0xff;
              auto fallback=remote.download_all(a.handle,7,output,deadline);
              ok=ok&&is(fallback)&&fallback.completed==output.size()&&output==serial&&!remote.metrics().pipeline_requests;
            }
            if(scoped){
              std::array<std::uint8_t,17> single{};
              auto r=remote.collective_download_all(a.handle,7,single,deadline);
              ok=ok&&is(r)&&r.completed==single.size()&&std::equal(single.begin(),single.end(),serial.begin());
            }
            ok=is(remote.free(a.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  return worker.get()&&ok;
}
// The second backend read cannot finish until the first authenticated
// response arrives at the client. This proves execution/send overlap,
// rather than merely running the old group on another thread.
struct StreamOverlapBackend final:MemoryBackend{
  std::shared_future<void> first_received;
  std::thread::id owner,network;
  bool& destroyed_on_owner;
  unsigned reads=0;
  StreamOverlapBackend(std::shared_future<void> received,std::thread::id net,bool& destroyed):
    first_received(std::move(received)),owner(std::this_thread::get_id()),network(net),destroyed_on_owner(destroyed){}
  ~StreamOverlapBackend()override{destroyed_on_owner=std::this_thread::get_id()==owner&&owner!=network;}
  MemoryStatus allocate(std::size_t,DeviceAddress& out)override{out=4096;return check();}
  MemoryStatus free(DeviceAddress)override{return check();}
  MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::unavailable;}
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::unavailable;}
  MemoryStatus check()const{return std::this_thread::get_id()==owner&&owner!=network?MemoryStatus::ok:MemoryStatus::driver_error;}
  MemoryStatus download(DeviceAddress,std::span<std::uint8_t> out)override{
    if(check()!=MemoryStatus::ok)return MemoryStatus::driver_error;
    if(++reads==2&&first_received.wait_for(3s)!=std::future_status::ready)return MemoryStatus::driver_error;
    std::fill(out.begin(),out.end(),static_cast<std::uint8_t>(reads));return MemoryStatus::ok;
  }
};
bool stream_worker_overlap(const TlsConfig& client,const TlsConfig& server){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_read_pipeline|feature_capability_extensions;
  auto deadline=std::chrono::steady_clock::now()+8s;
  std::promise<void> received;auto signal=received.get_future().share();
  bool destroyed=false;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,1024,memory_extensions(true)},features,deadline);
    if(n.status!=IoStatus::ok||!read_stream_window_enabled(n.agreed))return false;
    const auto network=std::this_thread::get_id();
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<StreamOverlapBackend>(signal,network,destroyed);
    },4096,8,8s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream&&negotiate_client(*stream,{1,features,1024,memory_extensions(true)},features,deadline).status==IoStatus::ok){
      auto send=[&](MemoryOp op,std::uint32_t id,std::vector<std::uint8_t> data){
        return write_frame(*stream,Frame{{static_cast<std::uint32_t>(op),id,static_cast<std::uint32_t>(data.size())},std::move(data)},1024)==IoStatus::ok;
      };
      auto read=[&](std::uint32_t id,Frame& f){return read_frame(*stream,f,1024)==IoStatus::ok&&f.header.request_id==id&&
        f.header.opcode==memory_reply_opcode&&f.payload.size()>=4&&std::all_of(f.payload.begin(),f.payload.begin()+4,[](auto b){return b==0;});};
      Frame f{};
      if(send(MemoryOp::open,2,{0,0,0,0})&&read(2,f)&&
         send(MemoryOp::allocate,3,{0,0,0,0,0,0,0,64})&&read(3,f)&&f.payload.size()==12){
        std::vector<std::uint8_t> body{0,0,0,36,0,0,0,2};
        for(unsigned i=0;i<2;++i){
          body.insert(body.end(),f.payload.begin()+4,f.payload.end());
          body.insert(body.end(),{0,0,0,0,0,0,0,static_cast<std::uint8_t>(i*8),0,0,0,0,0,0,0,8});
        }
        if(send(MemoryOp::read_stream_window,4,std::move(body))&&read(4,f)&&f.payload.size()==12&&f.payload[4]==1){
          received.set_value();
          ok=read(5,f)&&f.payload.size()==12&&f.payload[4]==2&&send(MemoryOp::close,6,{})&&read(6,f);
        }
      }
    }
  }
  return worker.get()&&ok&&destroyed;
}
// Withhold replies until all requests arrive, then fault the second reply.
// No bytes beyond the positively validated first chunk may be published.
bool read_pipeline_fault(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_read_pipeline;
  auto deadline=std::chrono::steady_clock::now()+5s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    if(negotiate_server(*stream,{1,features,1024},features,deadline).status!=IoStatus::ok)return false;
    std::array<Frame,3> requests{};
    for(auto& r:requests)if(read_frame(*stream,r,1024)!=IoStatus::ok||
      r.header.opcode!=static_cast<unsigned>(MemoryOp::download)||r.payload.size()!=24)return false;
    auto send=[&](std::uint32_t id,std::size_t bytes,std::uint8_t value,MemoryStatus status){
      Frame r{{memory_reply_opcode,id,static_cast<std::uint32_t>(bytes+4)},std::vector<std::uint8_t>(bytes+4,value)};
      r.payload[0]=r.payload[1]=r.payload[2]=0;r.payload[3]=static_cast<std::uint8_t>(status);
      return write_frame(*stream,r,1024)==IoStatus::ok;
    };
    if(!send(requests[0].header.request_id,1020,1,MemoryStatus::ok))return false;
    if(mode==0)return send(requests[0].header.request_id,1020,2,MemoryStatus::ok);
    if(mode==1)return true;
    if(mode==2)return send(requests[1].header.request_id,0,0,MemoryStatus::invalid);
    return send(requests[1].header.request_id,1019,2,MemoryStatus::ok);
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto agreed=negotiate_client(*stream,{1,features,1024},features,deadline);
      if(agreed.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),agreed.agreed);
        std::vector<std::uint8_t> output(2045,0xff);
        auto result=remote.download_pipelined(1,0,output,deadline);
        auto m=remote.metrics();
        ok=result.io!=IoStatus::ok&&result.completed==1020&&
          std::all_of(output.begin(),output.begin()+1020,[](auto b){return b==1;})&&
          std::all_of(output.begin()+1020,output.end(),[](auto b){return b==0xff;})&&
          m.pipeline_requests==3&&m.pipeline_peak_inflight==3&&m.pipeline_failures==1;
        if(mode==2)ok=ok&&result.status==MemoryStatus::invalid;
        auto next=remote.download(1,0,1,deadline);
        ok=ok&&next.io==IoStatus::invalid_frame&&remote.metrics().requests==3;
      }
    }
  }
  return worker.get()&&ok;
}
// Large reads consume two reply credits. The peer responds to the second
// before the first, then receives the third only after prefix publication.
bool read_scheduler_fault(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_read_pipeline|feature_capability_extensions;
  constexpr auto frame=static_cast<std::uint32_t>(read_pipeline_chunk+4);
  auto extensions=memory_extensions();
  extensions.words[0]&=~(std::uint32_t{1}<<extension_read_response_window);
  auto deadline=std::chrono::steady_clock::now()+15s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,frame,extensions},features,deadline);
    if(n.status!=IoStatus::ok||!read_scheduler_enabled(n.agreed)||read_response_window_enabled(n.agreed))return false;
    Frame a{},b{},c{};
    auto read=[&](Frame& f){return read_frame(*stream,f,frame)==IoStatus::ok&&f.header.opcode==static_cast<unsigned>(MemoryOp::download)&&f.payload.size()==24;};
    if(!read(a)||!read(b)||b.header.request_id!=a.header.request_id+1)return false;
    auto send=[&](std::uint32_t id,std::size_t bytes,std::uint8_t value){
      Frame f{{memory_reply_opcode,id,static_cast<std::uint32_t>(4+bytes)},std::vector<std::uint8_t>(4+bytes,value)};
      std::fill_n(f.payload.begin(),4,0);return write_frame(*stream,f,frame)==IoStatus::ok;
    };
    if(!send(b.header.request_id,read_pipeline_chunk,2))return false;
    if(mode==1){ // duplicate buffered ID: client rejects header, not body
      WireHeader bytes=*encode({memory_reply_opcode,b.header.request_id,4});
      return stream->write_exact(bytes)==IoStatus::ok;
    }
    if(mode==2)return true; // missing prefix: second reply must not be published
    if(mode==3){ // unsolicited ID not yet issued, even though part of the logical window
      WireHeader bytes=*encode({memory_reply_opcode,b.header.request_id+1,4});
      return stream->write_exact(bytes)==IoStatus::ok;
    }
    if(!send(a.header.request_id,read_pipeline_chunk,1)||!read(c)||c.header.request_id!=b.header.request_id+1)return false;
    return send(c.header.request_id,17,3);
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,frame,extensions},features,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);remote.enable_read_scheduler();
        std::vector<std::uint8_t> out(2*read_pipeline_chunk+17,0xff);
        auto r=remote.download_pipelined(1,0,out,deadline);auto m=remote.metrics();
        ok=m.read_scheduler_windows==1&&m.read_scheduler_reordered==1&&m.pipeline_peak_inflight==2&&
          m.read_scheduler_reply_peak==read_scheduler_reply_budget&&m.read_scheduler_request_peak==2*(header_size+24);
        if(!mode){
          ok=ok&&r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.completed==out.size()&&m.pipeline_requests==3&&!m.pipeline_failures&&
            std::all_of(out.begin(),out.begin()+read_pipeline_chunk,[](auto b){return b==1;})&&
            std::all_of(out.begin()+read_pipeline_chunk,out.begin()+2*read_pipeline_chunk,[](auto b){return b==2;})&&
            std::all_of(out.end()-17,out.end(),[](auto b){return b==3;});
        }else{
          ok=ok&&r.io!=IoStatus::ok&&!r.completed&&m.pipeline_requests==2&&m.pipeline_failures==1&&
            std::all_of(out.begin(),out.end(),[](auto b){return b==0xff;});
          if(mode!=2)ok=ok&&r.io==IoStatus::invalid_frame;
          ok=ok&&remote.download(1,0,1,deadline).io==IoStatus::invalid_frame;
        }
      }
    }
  }
  return worker.get()&&ok;
}
// Exercise real server fail-stop behavior, including an error after one
// successful write and a later window that cannot be admitted.
struct CollectiveGate{
  std::atomic<unsigned> arrived{0};
  std::promise<void> promise;
  std::shared_future<void> ready=promise.get_future().share();
  bool enter(){if(arrived.fetch_add(1)==1)promise.set_value();return ready.wait_for(3s)==std::future_status::ready;}
};
struct WriteTrace {unsigned calls=0,fail_at=0;std::vector<std::uint8_t> bytes;CollectiveGate* gate=nullptr;unsigned fences=0;};
struct WriteBackend final:MemoryBackend{
  WriteTrace& trace;
  explicit WriteBackend(WriteTrace& t):trace(t){}
  bool scoped_peer_supported()const noexcept override{return true;}
  MemoryStatus peer_upload_completed(DeviceAddress p,std::span<const std::uint8_t> in)override{return upload(p,in);}
  MemoryStatus allocate(std::size_t n,DeviceAddress& p)override{p=4096;trace.bytes.assign(n,0xcc);return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress p,std::span<const std::uint8_t> in)override{
    if(++trace.calls==trace.fail_at)return MemoryStatus::limit;
    std::copy(in.begin(),in.end(),trace.bytes.begin()+(p-4096));return MemoryStatus::ok;
  }
  MemoryStatus download(DeviceAddress p,std::span<std::uint8_t> out)override{
    if(trace.gate){auto* gate=trace.gate;trace.gate=nullptr;if(!gate->enter())return MemoryStatus::driver_error;}
    std::copy_n(trace.bytes.begin()+(p-4096),out.size(),out.begin());return MemoryStatus::ok;
  }
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::unavailable;}
  MemoryStatus copy_async(DeviceAddress dst,DeviceAddress src,std::size_t bytes,NativeObject)override{
    std::copy_n(trace.bytes.begin()+(src-4096),bytes,trace.bytes.begin()+(dst-4096));return MemoryStatus::ok;
  }
  MemoryStatus create_sync(SyncKind kind,NativeObject& out)override{if(kind!=SyncKind::stream)return MemoryStatus::unavailable;out=1;return MemoryStatus::ok;}
  MemoryStatus destroy_sync(SyncKind,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus synchronize(SyncKind kind,NativeObject)override{if(kind!=SyncKind::stream)return MemoryStatus::unavailable;++trace.fences;return MemoryStatus::ok;}
  MemoryStatus synchronize_context()override{return MemoryStatus::ok;}
};
// Two independently authenticated sessions. A rank-local allocation
// handle can have the same numeric value in both sessions.
struct TreeOverlapGate {
  std::atomic<unsigned> copies{0},reductions{0};
  std::promise<void> promise;
  std::shared_future<void> reduced=promise.get_future().share();
  bool fail=false,cross_round=false;
  std::atomic<bool> gated_fence{false};
  std::promise<void> fifth_copy;
  std::shared_future<void> next_round=fifth_copy.get_future().share();
  bool enter_copy(){
    auto previous=copies.fetch_add(1);
    if(previous==4)fifth_copy.set_value();
    return previous!=1||reduced.wait_for(3s)==std::future_status::ready;
  }
  bool enter_fence(){
    // The first fence after the complete four-edge initial ring
    // round waits for an independent pair in the following round.
    // A matching-wide fence barrier would time out here.
    if(cross_round&&copies.load()>=4&&!gated_fence.exchange(true))
      return next_round.wait_for(3s)==std::future_status::ready;
    return true;
  }
  bool enter_reduce(){if(reductions.fetch_add(1)==0){promise.set_value();return !fail;}return true;}
};
struct AsyncCopyGate{std::promise<void> entered,release;std::shared_future<void> ready=release.get_future().share();};
struct ReduceTrace{AsyncCopyGate* async_gate=nullptr;TreeOverlapGate* overlap=nullptr;unsigned prepares=0,adds=0,peer_copies=0,context_fences=0,stream_fences=0,async_adds=0,event_records=0;std::size_t live=0;bool supported=true,native_peer=false,ipc=false,scoped_native=false,scoped_host=false;unsigned scoped_peer_copies=0,host_uploads=0,host_downloads=0,pipeline_calls=0,pipeline_chunks=0;};
struct ReduceBackend final:MemoryBackend{
  ReduceTrace& trace;DeviceAddress next=4096;NativeObject next_sync=1;
  std::map<DeviceAddress,std::vector<std::uint8_t>> buffers;
  explicit ReduceBackend(ReduceTrace& t):trace(t){}
  MemoryStatus allocate(std::size_t n,DeviceAddress& out)override{
    out=next;next+=n+4096;buffers.emplace(out,std::vector<std::uint8_t>(n));++trace.live;return MemoryStatus::ok;
  }
  MemoryStatus free(DeviceAddress p)override{if(!buffers.erase(p))return MemoryStatus::invalid;--trace.live;return MemoryStatus::ok;}
  std::span<std::uint8_t> range(DeviceAddress p,std::size_t n){
    auto i=buffers.upper_bound(p);if(i==buffers.begin())return {};--i;
    auto offset=p-i->first;if(offset>i->second.size()||n>i->second.size()-offset)return {};
    return std::span(i->second).subspan(static_cast<std::size_t>(offset),n);
  }
  MemoryStatus upload(DeviceAddress p,std::span<const std::uint8_t> bytes)override{
    auto v=range(p,bytes.size());if(v.size()!=bytes.size())return MemoryStatus::invalid;std::copy(bytes.begin(),bytes.end(),v.begin());return MemoryStatus::ok;
  }
  MemoryStatus download(DeviceAddress p,std::span<std::uint8_t> bytes)override{
    auto v=range(p,bytes.size());if(v.size()!=bytes.size())return MemoryStatus::invalid;std::copy(v.begin(),v.end(),bytes.begin());return MemoryStatus::ok;
  }
  MemoryStatus copy(DeviceAddress dst,DeviceAddress src,std::size_t n)override{
    auto a=range(dst,n),b=range(src,n);if(a.size()!=n||b.size()!=n)return MemoryStatus::invalid;std::copy(b.begin(),b.end(),a.begin());return MemoryStatus::ok;
  }
  MemoryStatus copy_peer_from(const MemoryBackend& source,DeviceAddress dst,DeviceAddress src,std::size_t n)override{
    if(!trace.native_peer)return MemoryStatus::unavailable;
    if(trace.overlap&&!trace.overlap->enter_copy())return MemoryStatus::driver_error;
    auto other=dynamic_cast<const ReduceBackend*>(&source);if(!other)return MemoryStatus::unavailable;
    auto i=other->buffers.upper_bound(src);if(i==other->buffers.begin())return MemoryStatus::invalid;--i;
    auto offset=src-i->first;if(offset>i->second.size()||n>i->second.size()-offset)return MemoryStatus::invalid;
    auto out=range(dst,n);if(out.size()!=n)return MemoryStatus::invalid;
    std::copy_n(i->second.begin()+offset,n,out.begin());++trace.peer_copies;return MemoryStatus::ok;
  }
  bool scoped_peer_supported()const noexcept override{return trace.scoped_native||trace.scoped_host;}
  MemoryStatus peer_upload_completed(DeviceAddress p,std::span<const std::uint8_t> bytes)override{if(!trace.scoped_host)return MemoryStatus::unavailable;++trace.host_uploads;return upload(p,bytes);}
  MemoryStatus peer_download_completed(DeviceAddress p,std::span<std::uint8_t> bytes)override{if(!trace.scoped_host)return MemoryStatus::unavailable;++trace.host_downloads;return download(p,bytes);}
  MemoryStatus peer_download_pipeline(DeviceAddress p,std::size_t n,const PeerDownloadSink& sink)override{
    constexpr std::size_t chunk=256*1024;
    if(!trace.scoped_host||n<=chunk)return MemoryStatus::unavailable;
    auto data=range(p,n);if(data.size()!=n)return MemoryStatus::invalid;
    ++trace.pipeline_calls;
    if(trace.async_gate&&trace.pipeline_calls==1){trace.async_gate->entered.set_value();if(trace.async_gate->ready.wait_for(5s)!=std::future_status::ready)return MemoryStatus::driver_error;}
    for(std::size_t off=0;off<n;off+=chunk){++trace.pipeline_chunks;if(!sink(data.subspan(off,std::min(chunk,n-off))))return MemoryStatus::driver_error;}
    return MemoryStatus::ok;
  }
  bool native_peer_stream_supported()const noexcept override{return trace.scoped_native;}
  MemoryStatus copy_peer_completed(const MemoryBackend& source,DeviceAddress dst,DeviceAddress src,std::size_t n)override{
    auto rc=copy_peer_from(source,dst,src,n);if(rc==MemoryStatus::ok)++trace.scoped_peer_copies;return rc;
  }
  bool ipc_supported()const noexcept override{return trace.ipc;}
  MemoryStatus ipc_export(DeviceAddress src,std::size_t n,int& fd)override{
#ifdef __linux__
    if(!trace.ipc)return MemoryStatus::unavailable;
    auto bytes=range(src,n);if(bytes.size()!=n)return MemoryStatus::invalid;
    auto file=std::tmpfile();if(!file)return MemoryStatus::driver_error;
    auto raw=::fileno(file);
    bool ok=::ftruncate(raw,ipc_scratch_bytes)==0&&::pwrite(raw,bytes.data(),n,0)==static_cast<ssize_t>(n);
    fd=ok?::dup(raw):-1;std::fclose(file);return fd>=0?MemoryStatus::ok:MemoryStatus::driver_error;
#else
    return MemoryStatus::unavailable;
#endif
  }
  MemoryStatus ipc_import(DeviceAddress dst,std::size_t n,int fd)override{
#ifdef __linux__
    if(!trace.ipc)return MemoryStatus::unavailable;
    auto bytes=range(dst,n);if(bytes.size()!=n)return MemoryStatus::invalid;
    return ::pread(fd,bytes.data(),n,0)==static_cast<ssize_t>(n)?MemoryStatus::ok:MemoryStatus::driver_error;
#else
    return MemoryStatus::unavailable;
#endif
  }
  MemoryStatus synchronize_context()override{++trace.context_fences;return MemoryStatus::ok;}
  MemoryStatus create_sync(SyncKind,NativeObject& out)override{out=next_sync++;return MemoryStatus::ok;}
  MemoryStatus destroy_sync(SyncKind,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus synchronize(SyncKind,NativeObject)override{
    ++trace.stream_fences;
    if(trace.overlap&&!trace.overlap->enter_fence())return MemoryStatus::driver_error;
    return MemoryStatus::ok;
  }
  MemoryStatus query(SyncKind,NativeObject)override{return MemoryStatus::not_ready;}
  MemoryStatus record(NativeObject,NativeObject)override{++trace.event_records;return MemoryStatus::ok;}
  MemoryStatus wait_event(NativeObject,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus copy_async(DeviceAddress dst,DeviceAddress src,std::size_t n,NativeObject)override{return copy(dst,src,n);}
  MemoryStatus reduce_add_f32_tracked(DeviceAddress dst,DeviceAddress src,std::size_t n,NativeObject,std::uint64_t)override{auto rc=reduce_add_f32(dst,src,n);if(rc==MemoryStatus::ok)++trace.async_adds;return rc;}
  MemoryStatus gpu_location(GpuLocation& out)override{out={};out.uuid[0]=1;constexpr char bus[]="0000:01:00.0";std::copy_n(bus,sizeof(bus),out.pci_bus_id.begin());return MemoryStatus::ok;}
  MemoryStatus gpu_topology(const DeviceUuid& peer,GpuTopology& out)override{out={};out.numa=0;out.pcie_width=16;out.pcie_mgtps=16000;if(peer[0]==2){out.peer_access=1;out.performance_rank=3;out.native_atomics=0;}return MemoryStatus::ok;}
  MemoryStatus nvlink_topology(const DeviceUuid& peer,NvlinkTopology& out)override{out={7,3,3,2,peer[0]==2?1u:0u,peer[0]==2};return MemoryStatus::ok;}
  MemoryStatus prepare_reduce_f32()override{++trace.prepares;return trace.supported?MemoryStatus::ok:MemoryStatus::unavailable;}
  MemoryStatus reduce_add_f32(DeviceAddress dst,DeviceAddress src,std::size_t n)override{
    auto a=range(dst,n),b=range(src,n);if(a.size()!=n||b.size()!=n||n%4)return MemoryStatus::invalid;
    ++trace.adds;
    // Inject an acknowledged refusal to inspect output after failure. A
    // driver_error intentionally invalidates the client control stream.
    if(trace.overlap&&!trace.overlap->enter_reduce())return MemoryStatus::limit;
    auto load=[](std::span<const std::uint8_t> x){std::uint32_t v=0;for(unsigned j=0;j<4;++j)v|=std::uint32_t(x[j])<<(8*j);return std::bit_cast<float>(v);};
    for(std::size_t i=0;i<n;i+=4){auto bits=std::bit_cast<std::uint32_t>(load(a.subspan(i,4))+load(b.subspan(i,4)));
      for(unsigned j=0;j<4;++j)a[i+j]=static_cast<std::uint8_t>(bits>>(8*j));}
    return MemoryStatus::ok;
  }
};
bool async_reduce_roundtrip(const TlsConfig& client,const TlsConfig& server,bool enabled){
  constexpr auto features=feature_memory|feature_sync|feature_capability_extensions|feature_dependency_retire|feature_transfer_receipts|feature_sync_query|feature_async_d2d;
  auto deadline=std::chrono::steady_clock::now()+12s;
  ReduceTrace trace{};
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  auto ext=memory_extensions(true);
  auto server_ext=ext;if(!enabled)server_ext.words[0]&=~(std::uint32_t{1}<<extension_reduce_f32_async);
  auto worker=std::async(std::launch::async,[&,tcp=std::move(pair.server)]()mutable{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,1024,server_ext},features,deadline);
    if(n.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
      status=MemoryStatus::ok;return std::make_unique<ReduceBackend>(trace);
    },1024,16,12s)==IoStatus::ok;
  });
  IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
  if(!stream)return false;
  auto n=negotiate_client(*stream,{1,features,1024,ext},features,deadline);
  if(n.status!=IoStatus::ok)return false;
  RemoteMemory remote(std::move(stream),n.agreed);
  auto good=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  auto status=[](const MemoryReply& r,MemoryStatus expected){return r.io==IoStatus::ok&&r.status==expected;};
  bool ok=good(remote.open(0,deadline));
  auto a=remote.allocate(4,deadline),b=remote.allocate(4,deadline),c=remote.allocate(4,deadline),d=remote.allocate(4,deadline);
  auto s=remote.stream_create(deadline),other=remote.stream_create(deadline),event=remote.event_create(deadline);
  ok=ok&&good(a)&&good(b)&&good(c)&&good(d)&&good(s)&&good(other)&&good(event)&&remote.supports_reduce_f32_async()==enabled;
  std::array<std::uint8_t,4> one{0,0,0x80,0x3f},two{0,0,0,0x40},out{};
  if(ok){
    ok=good(remote.upload(a.handle,0,one,deadline))&&good(remote.upload(b.handle,0,two,deadline))&&
       good(remote.upload(c.handle,0,one,deadline))&&good(remote.upload(d.handle,0,two,deadline));
    auto r=remote.reduce_add_f32_async(a.handle,0,b.handle,0,4,s.handle,deadline);
    if(enabled){
      ok=ok&&good(r)&&r.handle&&status(remote.query_transfer(r.handle,deadline),MemoryStatus::not_ready)&&
        status(remote.free(a.handle,deadline),MemoryStatus::not_ready)&&status(remote.free(b.handle,deadline),MemoryStatus::not_ready);
      auto copy=remote.copy_async(c.handle,0,d.handle,0,4,other.handle,deadline);
      ok=ok&&good(copy)&&copy.handle&&good(remote.stream_sync(other.handle,deadline))&&good(remote.query_transfer(copy.handle,deadline))&&
        status(remote.query_transfer(r.handle,deadline),MemoryStatus::not_ready)&&
        status(remote.stream_destroy(s.handle,deadline),MemoryStatus::not_ready);
      // A cross-stream event wait confirms precisely the earlier reduction.
      ok=ok&&good(remote.event_record(event.handle,s.handle,deadline))&&good(remote.stream_wait_event(other.handle,event.handle,deadline))&&
        good(remote.stream_sync(other.handle,deadline))&&good(remote.query_transfer(r.handle,deadline));
      ok=ok&&status(remote.reduce_add_f32_async(a.handle,0,a.handle,0,4,s.handle,deadline),MemoryStatus::invalid)&&
        status(remote.reduce_add_f32_async(a.handle,0,b.handle,0,4,0,deadline),MemoryStatus::invalid);
      auto read=remote.download_all(a.handle,0,out,deadline);
      ok=ok&&read.io==IoStatus::ok&&read.status==MemoryStatus::ok&&read.completed==4&&out==std::array<std::uint8_t,4>{0,0,0x40,0x40};
    }else ok=ok&&status(r,MemoryStatus::unavailable)&&!r.handle;
    for(auto h:{a.handle,b.handle,c.handle,d.handle})ok=good(remote.free(h,deadline))&&ok;
    ok=good(remote.event_destroy(event.handle,deadline))&&good(remote.stream_destroy(s.handle,deadline))&&good(remote.stream_destroy(other.handle,deadline))&&ok;
  }
  ok=good(remote.close(deadline))&&ok;
  return worker.get()&&ok&&trace.adds==(enabled?1u:0u)&&trace.stream_fences==(enabled?2u:0u)&&!trace.live;
}
bool gpu_collective_roundtrip(const TlsConfig& client,const TlsConfig& server,bool supported){
  constexpr auto features=feature_memory|feature_sync|feature_capability_extensions|feature_read_pipeline|feature_write_pipeline|feature_dependency_retire;
  constexpr std::size_t bytes=64*1024+4;
  auto deadline=std::chrono::steady_clock::now()+12s;
  std::array<ReduceTrace,2> traces{};traces[0].supported=supported;
  std::array<std::future<bool>,2> workers{};std::array<std::unique_ptr<RemoteMemory>,2> remotes{};
  std::array<TensorView,2> tensors{};
  auto ok_reply=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  bool ok=true;
  for(std::size_t i=0;i<2;++i){
    auto pair=make_loopback_pair();if(!pair.client||!pair.server){ok=false;break;}
    workers[i]=std::async(std::launch::async,[&,i,tcp=std::move(pair.server)]()mutable{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);if(!stream)return false;
      auto n=negotiate_server(*stream,{1,features,256*1024,memory_extensions(true)},features,deadline);
      if(n.status!=IoStatus::ok)return false;
      return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
        status=MemoryStatus::ok;return std::make_unique<ReduceBackend>(traces[i]);
      },4*bytes,16,12s)==IoStatus::ok;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);if(!stream){ok=false;break;}
    auto n=negotiate_client(*stream,{1,features,256*1024,memory_extensions(true)},features,deadline);
    if(n.status!=IoStatus::ok){ok=false;break;}
    remotes[i]=std::make_unique<RemoteMemory>(std::move(stream),n.agreed);auto& remote=*remotes[i];
    if(!ok_reply(remote.open(0,deadline))){ok=false;break;}
    auto a=remote.allocate(bytes,deadline);if(!ok_reply(a)){ok=false;break;}
    tensors[i]={&remote,a.handle,0,bytes};
    std::vector<std::uint8_t> data(bytes);
    for(std::size_t j=0;j<bytes;j+=4){data[j+2]=i?0:0x80;data[j+3]=i?0x40:0x3f;}
    auto r=remote.upload_all(a.handle,0,data,deadline);
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||r.completed!=bytes){ok=false;break;}
  }
  if(ok){
    Collective group(64*1024);
    auto bad=remotes[0]->reduce_add_f32(tensors[0].handle,0,tensors[0].handle,0,4,deadline);
    auto r=group.allreduce_sum_f32(tensors,tensors,deadline);
    ok=bad.status==MemoryStatus::invalid&&r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.common_prefix==bytes&&
      r.reduction==(supported?ReductionPath::gpu:ReductionPath::host);
    for(auto v:tensors){
      std::vector<std::uint8_t> result(bytes);auto read=v.session->download_all(v.handle,0,result,deadline);
      ok=ok&&read.io==IoStatus::ok&&read.status==MemoryStatus::ok&&read.completed==bytes;
      for(std::size_t j=0;j<bytes;j+=4)ok=ok&&!result[j]&&!result[j+1]&&result[j+2]==0x40&&result[j+3]==0x40;
      ok=ok_reply(v.session->free(v.handle,deadline))&&ok;
    }
  }
  for(auto& remote:remotes)if(remote){ok=ok_reply(remote->close(deadline))&&ok;remote.reset();}
  for(auto& w:workers)if(w.valid())ok=w.get()&&ok;
  return ok&&traces[0].adds==(supported?2u:0u)&&traces[1].adds==0&&traces[0].prepares>0&&!traces[0].live&&!traces[1].live;
}
bool peer_transfer_roundtrip(const TlsConfig& client,const TlsConfig& server,bool directory=false,bool ipc=false,bool legacy_source=false,bool pipeline=false,bool ordered=false){
  // Dedicated port on loopback; the server only binds it during prepare.
  auto port_probe=TcpListener::bind_ipv4("127.0.0.1",0);
  if(!port_probe)return false;
  auto port=port_probe->port();port_probe.reset();
  const auto features=feature_memory|feature_sync|feature_capability_extensions|feature_read_pipeline|feature_write_pipeline|feature_dependency_retire|
    (ordered?(feature_async_d2d|feature_sync_query|feature_transfer_receipts):0u);
  auto deadline=std::chrono::steady_clock::now()+20s;
  AsyncCopyGate gate;auto entered=gate.entered.get_future();
  std::array<ReduceTrace,2> traces{};for(auto& trace:traces){trace.ipc=ipc;trace.scoped_host=pipeline;}
  if(pipeline)traces[0].async_gate=&gate;
  std::array<std::future<bool>,2> workers{};
  std::array<std::unique_ptr<RemoteMemory>,2> remotes{};
  std::array<TensorView,2> views{};
  auto ok_reply=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  bool ok=true;
  for(std::size_t i=0;i<2;++i){
    auto pair=make_loopback_pair();if(!pair.client||!pair.server){ok=false;break;}
    workers[i]=std::async(std::launch::async,[&,i,tcp=std::move(pair.server)]()mutable{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);if(!stream)return false;
      auto extensions=memory_extensions(true,true,directory);
      if(legacy_source&&i==0)extensions.words[0]&=~(std::uint32_t{1}<<extension_peer_ipc_consent);
      auto n=negotiate_server(*stream,{1,features,256*1024,extensions},features,deadline);
      if(n.status!=IoStatus::ok)return false;
      PeerConfig config{"127.0.0.1","127.0.0.1",port,port,i?server:client};
      if(directory){
        config.local_id=i+1;
        config.peers.push_back(PeerEndpoint{2-i,"127.0.0.1",port,config.tls.peer_dns_name,ipc});
        config.peers.push_back(PeerEndpoint{3,"127.0.0.1",static_cast<std::uint16_t>(port==65535?port-1:port+1),"other.rinfabric.test"});
      }
      auto peer=make_peer_transfer(std::move(config));
      if(!peer)return false;
      return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
        status=MemoryStatus::ok;return std::make_unique<ReduceBackend>(traces[i]);
      },ipc||pipeline?3*1024*1024:512*1024,8,20s,nullptr,std::move(peer))==IoStatus::ok;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);if(!stream){ok=false;break;}
    auto n=negotiate_client(*stream,{1,features,256*1024,memory_extensions(true,true,directory)},features,deadline);
    if(n.status!=IoStatus::ok){ok=false;break;}
    remotes[i]=std::make_unique<RemoteMemory>(std::move(stream),n.agreed);
    if(!ok_reply(remotes[i]->open(0,deadline))){ok=false;break;}
    const std::size_t bytes=pipeline?1024*1024+7:128*1024+7;
    auto a=remotes[i]->allocate(bytes,deadline);if(!ok_reply(a)){ok=false;break;}
    views[i]={remotes[i].get(),a.handle,0,bytes};
  }
  if(ok){
    std::vector<std::uint8_t> data(static_cast<std::size_t>(views[0].bytes)),out(data.size());
    for(std::size_t i=0;i<data.size();++i)data[i]=static_cast<std::uint8_t>(i%251);
    auto uploaded=remotes[0]->upload_all(views[0].handle,0,data,deadline);
    ok=uploaded.io==IoStatus::ok&&uploaded.status==MemoryStatus::ok&&uploaded.completed==data.size();
    PeerTicket discarded{};
    if(directory){
      PeerDirectory a{},b{};
      ok=ok&&ok_reply(remotes[0]->peer_directory(a,deadline))&&ok_reply(remotes[1]->peer_directory(b,deadline))&&
        a.id==1&&b.id==2&&a.allowed==(peer_bit(2)|peer_bit(3))&&b.allowed==(peer_bit(1)|peer_bit(3));
      auto unknown=remotes[1]->peer_prepare(views[1].handle,0,8,discarded,deadline,4);
      ok=ok&&unknown.io==IoStatus::ok&&unknown.status==MemoryStatus::invalid;
    }
    ok=ok&&ok_reply(remotes[1]->peer_prepare(views[1].handle,0,8,discarded,deadline,directory?1:0))&&ok_reply(remotes[1]->peer_cancel(deadline));
    auto stale=remotes[1]->peer_receive(deadline);
    ok=ok&&stale.io==IoStatus::ok&&stale.status==MemoryStatus::invalid;
    for(auto& r:remotes)r->reset_metrics();
    Collective group(pipeline?512*1024:64*1024);
    CollectiveResult r{};
    if(pipeline){
      std::array<AsyncTensorRange,1> in{{{views[0].handle,0,views[0].bytes}}},out{{{views[1].handle,0,views[1].bytes}}};
      MemoryStatus admission;
      auto invalid=AsyncCollectiveJob::start(group,AsyncCollectiveOp::copy,remotes,in,{},0,deadline,admission);
      ok=ok&&!invalid&&admission==MemoryStatus::invalid&&remotes[0]&&remotes[1];
      auto job=AsyncCollectiveJob::start(group,AsyncCollectiveOp::copy,remotes,in,out,0,deadline,admission);
      if(job){
        ok=ok&&admission==MemoryStatus::ok&&!remotes[0]&&!remotes[1];
        const bool blocked=entered.wait_for(5s)==std::future_status::ready;
        ok=ok&&blocked&&!job->query()&&!job->wait_until(std::chrono::steady_clock::now())&&
          job->take_sessions(remotes)==MemoryStatus::not_ready;
        gate.release.set_value();
        auto result=job->wait_until(deadline);
        ok=ok&&result.has_value();
        // On unexpected test timeout join the job before ending workers;
        // do not dereference the deliberately empty owner slots.
        if(!result){job.reset();for(auto& worker:workers)if(worker.valid())worker.get();return false;}
        r=*result;
        if(job->take_sessions(remotes)!=MemoryStatus::ok){job.reset();for(auto& worker:workers)if(worker.valid())worker.get();return false;}
        ok=ok&&job->take_sessions(remotes)==MemoryStatus::invalid;
      }else{gate.release.set_value();ok=false;}
    }else r=group.copy_between(views[0],views[1],deadline);
    ok=ok&&r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.common_prefix==data.size()&&r.direct_bytes==data.size();
    for(auto& remote:remotes){auto m=remote->metrics();ok=ok&&m.tx_bytes+m.rx_bytes<4096;}
    if(directory){
      for(auto& remote:remotes){PeerTransportStats stats{};ok=ok&&ok_reply(remote->peer_stats(stats,deadline))&&stats.handshakes==1&&stats.reuses==2&&stats.bytes==data.size();}
      auto second=group.copy_between(views[0],views[1],deadline);
      ok=ok&&second.io==IoStatus::ok&&second.status==MemoryStatus::ok&&second.direct_bytes==data.size()&&second.peer_channel_probes==1&&!second.peer_channel_resets;
      for(auto& remote:remotes){PeerTransportStats stats{};ok=ok&&ok_reply(remote->peer_stats(stats,deadline))&&stats.handshakes==1&&stats.reuses==5&&stats.bytes==2*data.size();}
      PeerLinkTable links{};
      ok=ok&&ok_reply(remotes[0]->peer_link_samples(links,deadline))&&links[1].samples==6&&links[1].bytes==2*data.size()&&links[1].admission_ns>=6&&links[1].payload_ns>=6&&!links[2].samples;
      ok=ok&&ok_reply(remotes[1]->peer_link_samples(links,deadline))&&!links[0].samples;
      // Drop just the outgoing cache. The next copy must probe the stale
      // incoming socket, coordinate both resets, then authenticate anew.
      ok=ok&&ok_reply(remotes[0]->peer_channel_reset(2,true,deadline));
      auto third=group.copy_between(views[0],views[1],deadline);
      ok=ok&&third.io==IoStatus::ok&&third.status==MemoryStatus::ok&&third.direct_bytes==data.size()&&third.peer_channel_probes==1&&third.peer_channel_resets==1;
      for(auto& remote:remotes){PeerTransportStats stats{};ok=ok&&ok_reply(remote->peer_stats(stats,deadline))&&stats.handshakes==2&&stats.reuses==7&&stats.bytes==3*data.size();}
      ok=ok&&ok_reply(remotes[0]->peer_link_samples(links,deadline))&&links[1].samples==9&&links[1].bytes==3*data.size();
      PeerIpcStats a{},b{};ok=ok&&ok_reply(remotes[0]->peer_ipc_stats(a,deadline))&&ok_reply(remotes[1]->peer_ipc_stats(b,deadline))&&a.exported_bytes==(ipc&&!legacy_source?3*data.size():0)&&b.imported_bytes==(ipc&&!legacy_source?3*data.size():0)&&!a.imported_bytes&&!b.exported_bytes;
      PeerRouteStats from_routes{},to_routes{},unused_routes{};
      const auto tls_bytes=ipc&&!legacy_source?0:3*data.size();
      ok=ok&&ok_reply(remotes[0]->peer_route_stats(2,from_routes,deadline))&&ok_reply(remotes[1]->peer_route_stats(1,to_routes,deadline))&&
        ok_reply(remotes[0]->peer_route_stats(3,unused_routes,deadline))&&
        from_routes.outgoing.routes[0].bytes==tls_bytes&&to_routes.incoming.routes[0].bytes==tls_bytes&&
        from_routes.outgoing.routes[0].transfers==(tls_bytes?9:0)&&to_routes.incoming.routes[0].transfers==(tls_bytes?9:0)&&
        !from_routes.incoming.routes[0].bytes&&!to_routes.outgoing.routes[0].bytes&&!unused_routes.outgoing.routes[0].bytes&&
        !from_routes.outgoing.routes[1].bytes&&!from_routes.outgoing.routes[2].bytes;
      ok=ok&&remotes[0]->supports_peer_route_stats_v2()&&remotes[1]->supports_peer_route_stats_v2();
      for(std::size_t j=3;j<peer_route_count;++j)ok=ok&&!from_routes.outgoing.routes[j].bytes&&!to_routes.incoming.routes[j].bytes;
      auto invalid_route=remotes[0]->peer_route_stats(4,unused_routes,deadline);
      ok=ok&&invalid_route.io==IoStatus::ok&&invalid_route.status==MemoryStatus::invalid;
      GpuLocation location{};ok=ok&&ok_reply(remotes[0]->gpu_location(location,deadline))&&location.uuid[0]==1&&location.pci_bus_id[5]=='0';
      GpuTopology gpu{};DeviceUuid target{};target[0]=2;
      ok=ok&&ok_reply(remotes[0]->gpu_topology(target,gpu,deadline))&&gpu.numa==0&&gpu.pcie_width==16&&gpu.pcie_mgtps==16000&&gpu.peer_access==1&&gpu.performance_rank==3&&gpu.native_atomics==0;
      target[0]=9;ok=ok&&ok_reply(remotes[0]->gpu_topology(target,gpu,deadline))&&gpu.peer_access==topology_unknown&&gpu.performance_rank==topology_unknown;
      NvlinkTopology links_info{};target[0]=2;
      ok=ok&&ok_reply(remotes[0]->nvlink_topology(target,links_info,deadline))&&links_info.inspected==7&&links_info.active==3&&links_info.switch_links==2&&links_info.peer_links==1&&links_info.target_present;
      target[0]=9;ok=ok&&ok_reply(remotes[0]->nvlink_topology(target,links_info,deadline))&&!links_info.target_present&&!links_info.peer_links;
    }
    if(ordered&&ok){
      auto& src=*remotes[0];auto& dst=*remotes[1];
      auto ss=src.stream_create(deadline),se=src.event_create(deadline);
      auto ds=dst.stream_create(deadline),de=dst.event_create(deadline),side=dst.stream_create(deadline);
      auto a=dst.allocate(4,deadline),b=dst.allocate(4,deadline);
      const std::array<std::uint8_t,4> expected{1,2,3,4};
      ok=ok&&ok_reply(ss)&&ok_reply(se)&&ok_reply(ds)&&ok_reply(de)&&ok_reply(side)&&ok_reply(a)&&ok_reply(b)&&
        dst.supports_peer_side_work()&&ok_reply(dst.upload(a.handle,0,expected,deadline));
      PeerTicket ticket{};
      // Directory case reuses the already authenticated channel from
      // the previous collective, so no fresh TCP accept can service work.
      ok=ok&&ok_reply(dst.peer_prepare(views[1].handle,0,4,ticket,deadline,directory?1:0,directory));
      if(ok){
        auto receive=dst.peer_receive_ordered(ds.handle,de.handle,deadline);
        ok=ok&&ok_reply(receive)&&receive.handle;
        if(ok){
          auto submit=[&](std::uint64_t target,std::uint64_t stream){
            while(std::chrono::steady_clock::now()<deadline){
              auto result=dst.peer_side_work(receive.handle,MemoryOp::copy_async,target,0,a.handle,0,4,stream,deadline);
              if(result.io!=IoStatus::ok||result.status!=MemoryStatus::limit)return result;
              std::this_thread::sleep_for(1ms);
            }
            return MemoryReply{IoStatus::ok,MemoryStatus::limit};
          };
          // Before the sender starts, the owner can submit independent
          // work in either fresh TCP accept or cached TLS header wait.
          const bool rejected=submit(views[1].handle,side.handle).status==MemoryStatus::invalid;
          auto side_result=submit(b.handle,side.handle);
          const bool admitted=ok_reply(side_result)&&side_result.handle&&
            dst.peer_completion(receive.handle,deadline).status==MemoryStatus::not_ready;
          // Always release the receive rendezvous, even on assertion failure.
          auto send=src.peer_send_ordered(views[0].handle,0,4,ticket,ss.handle,se.handle,deadline,directory?2:0,directory);
          auto poll=[&](RemoteMemory& remote,std::uint64_t receipt){
            while(std::chrono::steady_clock::now()<deadline){
              auto result=remote.peer_completion(receipt,deadline);
              if(result.io!=IoStatus::ok||result.status!=MemoryStatus::not_ready)return result;
              std::this_thread::sleep_for(1ms);
            }
            return MemoryReply{IoStatus::timeout,MemoryStatus::driver_error};
          };
          auto sr=ok_reply(send)?poll(src,send.handle):send;
          auto dr=poll(dst,receive.handle);
          ok=ok&&rejected&&admitted&&ok_reply(sr)&&ok_reply(dr);
          if(ok){
            std::array<std::uint8_t,4> actual{};
            auto read_side=dst.stream_sync(side.handle,deadline);
            auto query=dst.query_transfer(side_result.handle,deadline);
            auto downloaded=dst.download_all(b.handle,0,actual,deadline);
            ok=ok_reply(read_side)&&ok_reply(query)&&downloaded.io==IoStatus::ok&&downloaded.status==MemoryStatus::ok&&actual==expected;
            if(directory){
              for(auto& remote:remotes){PeerTransportStats stats{};ok=ok&&ok_reply(remote->peer_stats(stats,deadline))&&stats.handshakes==2&&stats.reuses==8;}
            }
          }
        }
      }
      if(ok){
        // Invert the rendezvous: the listener is prepared but the receiver
        // owner does not start until sender-side work has been admitted.
        auto side_s=src.stream_create(deadline),sa=src.allocate(4,deadline),sb=src.allocate(4,deadline);
        ok=src.supports_peer_send_side_work()&&ok_reply(side_s)&&ok_reply(sa)&&ok_reply(sb)&&ok_reply(src.upload(sa.handle,0,expected,deadline))&&
          ok_reply(dst.peer_prepare(views[1].handle,0,4,ticket,deadline,directory?1:0,directory));
        if(ok){
          auto send=src.peer_send_ordered(views[0].handle,0,4,ticket,ss.handle,se.handle,deadline,directory?2:0,directory);
          auto submit=[&](std::uint64_t target,std::uint64_t stream){
            while(std::chrono::steady_clock::now()<deadline){
              auto r=src.peer_side_work(send.handle,MemoryOp::copy_async,target,0,sa.handle,0,4,stream,deadline);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::limit)return r;
              std::this_thread::sleep_for(1ms);
            }
            return MemoryReply{IoStatus::ok,MemoryStatus::limit};
          };
          const bool rejected=submit(views[0].handle,side_s.handle).status==MemoryStatus::invalid&&submit(sb.handle,ss.handle).status==MemoryStatus::invalid;
          auto work=submit(sb.handle,side_s.handle);
          const bool admitted=ok_reply(work)&&work.handle&&src.peer_completion(send.handle,deadline).status==MemoryStatus::not_ready;
          auto receive=dst.peer_receive_ordered(ds.handle,de.handle,deadline);
          auto poll=[&](RemoteMemory& remote,MemoryReply start){
            if(!ok_reply(start))return start;
            while(std::chrono::steady_clock::now()<deadline){
              auto r=remote.peer_completion(start.handle,deadline);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::not_ready)return r;
              std::this_thread::sleep_for(1ms);
            }
            return MemoryReply{IoStatus::timeout,MemoryStatus::driver_error};
          };
          auto sr=poll(src,send),dr=poll(dst,receive);
          ok=rejected&&admitted&&ok_reply(sr)&&ok_reply(dr);
          if(ok){
            std::array<std::uint8_t,4> actual{};
            ok=ok_reply(src.stream_sync(side_s.handle,deadline))&&ok_reply(src.query_transfer(work.handle,deadline));
            auto read=src.download_all(sb.handle,0,actual,deadline);
            ok=ok&&read.io==IoStatus::ok&&read.status==MemoryStatus::ok&&actual==expected;
            if(directory){for(auto& remote:remotes){PeerTransportStats stats{};ok=ok&&ok_reply(remote->peer_stats(stats,deadline))&&stats.handshakes==2&&stats.reuses==9;}}
          }
        }
        if(ok)ok=ok_reply(src.free(sa.handle,deadline))&&ok_reply(src.free(sb.handle,deadline))&&ok_reply(src.stream_destroy(side_s.handle,deadline));
      }
      if(ok){
        ok=ok_reply(src.event_sync(se.handle,deadline))&&ok_reply(dst.event_sync(de.handle,deadline))&&
          ok_reply(dst.free(a.handle,deadline))&&ok_reply(dst.free(b.handle,deadline))&&
          ok_reply(dst.stream_destroy(side.handle,deadline))&&ok_reply(src.event_destroy(se.handle,deadline))&&
          ok_reply(dst.event_destroy(de.handle,deadline))&&ok_reply(src.stream_destroy(ss.handle,deadline))&&ok_reply(dst.stream_destroy(ds.handle,deadline));
      }
    }
    auto read=remotes[1]->download_all(views[1].handle,0,out,deadline);
    ok=ok&&read.io==IoStatus::ok&&read.status==MemoryStatus::ok&&read.completed==out.size()&&out==data;
    if(pipeline&&ok){
      std::array<AsyncTensorRange,2> ranges{{{views[0].handle,0,views[0].bytes},{views[1].handle,0,views[1].bytes}}};
      MemoryStatus admission;
      auto job=AsyncCollectiveJob::start(group,AsyncCollectiveOp::broadcast,remotes,ranges,{},0,deadline,admission);
      if(!job)ok=false;
      else{
        auto result=job->wait_until(deadline);
        if(!result||job->take_sessions(remotes)!=MemoryStatus::ok){job.reset();for(auto& w:workers)if(w.valid())w.get();return false;}
        ok=ok&&result->io==IoStatus::ok&&result->status==MemoryStatus::ok&&result->common_prefix==data.size();
      }
    }
    for(auto v:views)ok=ok_reply(v.session->free(v.handle,deadline))&&ok;
  }
  for(auto& remote:remotes)if(remote){ok=ok_reply(remote->close(deadline))&&ok;remote.reset();}
  for(auto& w:workers)if(w.valid())ok=w.get()&&ok;
  // Direct copy uses five authenticated fragments; directory-less
  // broadcast now also uses scoped host relay. Two 512 KiB tiles each
  // need three upload-window chunks at a 256 KiB frame limit, plus tail.
  const auto window_chunk=upload_window_chunk(256*1024);
  const auto relay_uploads=2*((512*1024+window_chunk-1)/window_chunk)+1;
  return ok&&!traces[0].live&&!traces[1].live&&(!pipeline||(traces[0].pipeline_calls==2&&traces[0].pipeline_chunks==4&&traces[1].host_uploads==5+relay_uploads));
}
bool local_peer_roundtrip(const TlsConfig& client,const TlsConfig& server,bool native,bool hybrid=false,bool async=false,bool ordered=false){
  constexpr std::array<std::uint16_t,2> ports{30001,30002};
  auto group=make_local_peer_group(ports,5);if(!group)return false;
  const auto features=feature_memory|feature_sync|feature_capability_extensions|feature_dependency_retire|feature_read_pipeline|feature_write_pipeline|
    (ordered?(feature_async_d2d|feature_sync_query|feature_transfer_receipts):0u);
  auto deadline=std::chrono::steady_clock::now()+15s;
  std::array<ReduceTrace,2> traces{};traces[1].native_peer=native;
  traces[0].scoped_native=traces[1].scoped_native=native&&!hybrid;
  traces[0].scoped_host=traces[1].scoped_host=!native;
  std::array<std::future<bool>,2> workers{};std::array<std::unique_ptr<RemoteMemory>,2> remotes{};
  std::array<TensorView,2> views{};
  auto good=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  bool ok=true;
  for(std::size_t i=0;i<2;++i){
    auto peer=make_local_peer(group,i+5);if(!peer||make_local_peer(group,i+5)){ok=false;break;}
    if(hybrid){
      PeerConfig cfg{"127.0.0.1","",static_cast<std::uint16_t>(30101+i),0,i?server:client};
      cfg.local_id=i+5;cfg.peers.push_back({9,"127.0.0.1",30109,cfg.tls.peer_dns_name});
      peer=make_hybrid_peer(std::move(peer),make_peer_transfer(std::move(cfg)));if(!peer){ok=false;break;}
    }
    auto pair=make_loopback_pair();if(!pair.client||!pair.server){ok=false;break;}
    workers[i]=std::async(std::launch::async,[&,i,tcp=std::move(pair.server),peer=std::move(peer)]()mutable{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);if(!stream)return false;
      auto n=negotiate_server(*stream,{1,features,256*1024,memory_extensions(true,true,true,hybrid)},features,deadline);
      if(n.status!=IoStatus::ok)return false;
      return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
        status=MemoryStatus::ok;return std::make_unique<ReduceBackend>(traces[i]);
      },512*1024,8,15s,nullptr,std::move(peer))==IoStatus::ok;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);if(!stream){ok=false;break;}
    auto n=negotiate_client(*stream,{1,features,256*1024,memory_extensions(true,true)},features,deadline);
    if(n.status!=IoStatus::ok){ok=false;break;}
    remotes[i]=std::make_unique<RemoteMemory>(std::move(stream),n.agreed);
    if(!good(remotes[i]->open(0,deadline))){ok=false;break;}
    auto a=remotes[i]->allocate(64*1024+7,deadline);if(!good(a)){ok=false;break;}
    views[i]={remotes[i].get(),a.handle,0,64*1024+7};
  }
  if(ok){
    std::vector<std::uint8_t> data(static_cast<std::size_t>(views[0].bytes)),out(data.size());
    for(std::size_t i=0;i<data.size();++i)data[i]=static_cast<std::uint8_t>(i%251);
    auto upload=remotes[0]->upload_all(views[0].handle,0,data,deadline);
    ok=upload.io==IoStatus::ok&&upload.status==MemoryStatus::ok&&upload.completed==data.size();
    for(std::size_t i=0;i<2;++i){PeerDirectory dir{};std::uint64_t mask=0;
      ok=ok&&good(remotes[i]->peer_directory(dir,deadline))&&good(remotes[i]->peer_locality(mask,deadline))&&dir.id==i+5&&mask==(peer_bit(5)|peer_bit(6))&&dir.allowed==(peer_bit(6-i)|(hybrid?peer_bit(9):0));}
    PeerTicket cancelled{};ok=ok&&good(remotes[1]->peer_prepare(views[1].handle,0,4,cancelled,deadline,5))&&good(remotes[1]->peer_cancel(deadline));
    auto stale=remotes[0]->peer_send(views[0].handle,0,4,cancelled,deadline,6);
    ok=ok&&stale.io==IoStatus::ok&&stale.status==MemoryStatus::invalid;
    for(auto& remote:remotes)remote->reset_metrics();
    if(async){
      auto& src=*remotes[0];auto& dst=*remotes[1];
      ok=ok&&src.supports_peer_completion()&&dst.supports_peer_completion();
      std::array<std::uint64_t,2> streams{},events{};
      std::uint64_t independent_stream=0,independent_receipt=0,extra_src=0,extra_dst=0;
      std::uint64_t side_stream=0,side_src=0,side_dst=0,side_receipt=0;
      if(ordered){
        for(std::size_t i=0;i<2;++i){auto s=remotes[i]->stream_create(deadline),e=remotes[i]->event_create(deadline);ok=ok&&good(s)&&good(e)&&remotes[i]->supports_peer_ordered();streams[i]=s.handle;events[i]=e.handle;}
        auto ss=dst.stream_create(deadline),sa=dst.allocate(4,deadline),sb=dst.allocate(4,deadline);
        side_stream=ss.handle;side_src=sa.handle;side_dst=sb.handle;
        const std::array<std::uint8_t,4> one{0,0,0x80,0x3f};
        ok=ok&&good(ss)&&good(sa)&&good(sb)&&good(dst.upload(side_src,0,one,deadline))&&dst.supports_peer_side_work();
        // An independent tracked copy is not retired by the ordered peer
        // stream fence or completion event on a scoped native backend.
        if(native){
          auto s=src.stream_create(deadline),a=src.allocate(4,deadline),b=src.allocate(4,deadline);
          independent_stream=s.handle;extra_src=a.handle;extra_dst=b.handle;
          ok=ok&&good(s)&&good(a)&&good(b);
          auto copy=src.copy_async(b.handle,0,a.handle,0,4,s.handle,deadline);
          independent_receipt=copy.handle;ok=ok&&good(copy)&&copy.handle;
        }
      }
      for(std::size_t at=0;at<data.size()&&ok;){
        const auto n=std::min<std::size_t>(64*1024,data.size()-at);
        PeerTicket ticket{};
        ok=good(dst.peer_prepare(views[1].handle,at,n,ticket,deadline,5));
        auto receive=ordered?dst.peer_receive_ordered(streams[1],events[1],deadline):dst.peer_receive_start(deadline);
        ok=ok&&good(receive)&&receive.handle&&
          dst.peer_completion(receive.handle,deadline).status==MemoryStatus::not_ready&&
          dst.peer_completion(receive.handle+1,deadline).status==MemoryStatus::invalid&&
          dst.allocate(4,deadline).status==MemoryStatus::limit;
        if(ordered&&ok){
          // No sender has been started: a successful side receipt proves
          // actual owner submission during the receive rendezvous.
          auto side=[&](std::uint64_t target,std::uint64_t stream){
            for(unsigned i=0;i<20;++i){
              auto r=dst.peer_side_work(receive.handle,MemoryOp::copy_async,target,0,side_src,0,4,stream,deadline);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::limit)return r;
            }
            return MemoryReply{IoStatus::ok,MemoryStatus::limit};
          };
          ok=ok&&side(views[1].handle,side_stream).status==MemoryStatus::invalid&&side(side_dst,streams[1]).status==MemoryStatus::invalid;
          auto r=side(side_dst,side_stream);side_receipt=r.handle;
          ok=ok&&good(r)&&side_receipt&&dst.peer_completion(receive.handle,deadline).status==MemoryStatus::not_ready;
        }
        auto send=ordered?src.peer_send_ordered(views[0].handle,at,n,ticket,streams[0],events[0],deadline,6):src.peer_send_start(views[0].handle,at,n,ticket,deadline,6);
        ok=ok&&good(send)&&send.handle;
        auto poll=[&](RemoteMemory& remote,std::uint64_t receipt){
          for(;;){
            auto r=remote.peer_completion(receipt,deadline);
            if(r.io!=IoStatus::ok||r.status!=MemoryStatus::not_ready)return good(r);
            if(std::chrono::steady_clock::now()>=deadline)return false;
            std::this_thread::sleep_for(1ms);
          }
        };
        bool sent=poll(src,send.handle),received=poll(dst,receive.handle);
        ok=ok&&sent&&received&&dst.peer_completion(receive.handle,deadline).status==MemoryStatus::invalid;
        if(ordered){
          ok=ok&&good(src.event_sync(events[0],deadline))&&good(dst.event_sync(events[1],deadline));
          if(native)ok=ok&&src.query_transfer(independent_receipt,deadline).status==MemoryStatus::not_ready;
          if(native)ok=ok&&dst.query_transfer(side_receipt,deadline).status==MemoryStatus::not_ready;
          ok=ok&&good(dst.stream_sync(side_stream,deadline))&&good(dst.query_transfer(side_receipt,deadline));
        }
        at+=n;
      }
      if(ordered){
        if(native){ok=good(src.stream_sync(independent_stream,deadline))&&ok;ok=good(src.free(extra_src,deadline))&&good(src.free(extra_dst,deadline))&&good(src.stream_destroy(independent_stream,deadline))&&ok;}
        std::array<std::uint8_t,4> side_out{};
        auto side_read=dst.download_all(side_dst,0,side_out,deadline);
        ok=ok&&side_read.io==IoStatus::ok&&side_read.status==MemoryStatus::ok&&side_out==std::array<std::uint8_t,4>{0,0,0x80,0x3f};
        ok=good(dst.free(side_src,deadline))&&good(dst.free(side_dst,deadline))&&good(dst.stream_destroy(side_stream,deadline))&&ok;
        for(std::size_t i=0;i<2;++i)ok=good(remotes[i]->event_destroy(events[i],deadline))&&good(remotes[i]->stream_destroy(streams[i],deadline))&&ok;
      }
    }else{
      Collective collective(64*1024);
      auto r=collective.copy_between(views[0],views[1],deadline);
      ok=ok&&r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.common_prefix==data.size()&&r.direct_bytes==data.size();
    }
    for(auto& remote:remotes){auto m=remote->metrics();ok=ok&&m.tx_bytes+m.rx_bytes<(ordered?16384u:4096u);}
    auto read=remotes[1]->download_all(views[1].handle,0,out,deadline);
    ok=ok&&read.io==IoStatus::ok&&read.status==MemoryStatus::ok&&read.completed==out.size()&&out==data;
    for(auto v:views)ok=good(v.session->free(v.handle,deadline))&&ok;
  }
  for(auto& remote:remotes)if(remote){ok=good(remote->close(deadline))&&ok;remote.reset();}
  for(auto& worker:workers)if(worker.valid())ok=worker.get()&&ok;
  return ok&&!traces[0].live&&!traces[1].live&&traces[1].peer_copies==(native?2u:0u)&&
    traces[1].scoped_peer_copies==(native&&!hybrid?2u:0u)&&
    traces[0].host_downloads==(native?0u:2u)&&traces[1].host_uploads==(native?0u:2u)&&traces[0].event_records==(ordered?2u:0u)&&traces[1].event_records==(ordered?2u:0u);
}
// Deterministic dependency gate: the second first-round peer copy
// cannot complete until the first receiver starts reduction. A global
// receive barrier deadlocks until the gate's bounded timeout.
bool tree_overlap_roundtrip(const TlsConfig& client,const TlsConfig& server,bool fail,bool ring=false,bool async=false){
  constexpr std::size_t ranks=4,bytes=64*1024;
  constexpr std::array<std::uint16_t,ranks> ports{30201,30202,30203,30204};
  auto group=make_local_peer_group(ports);if(!group)return false;
  const auto features=feature_memory|feature_sync|feature_capability_extensions|feature_dependency_retire|feature_read_pipeline|feature_write_pipeline|
    (async?(feature_transfer_receipts|feature_sync_query|feature_async_d2d):0u);
  auto deadline=std::chrono::steady_clock::now()+15s;
  TreeOverlapGate gate;gate.fail=fail;gate.cross_round=ring&&async&&!fail;
  std::array<ReduceTrace,ranks> traces{};
  std::array<std::future<bool>,ranks> workers{};
  std::array<std::unique_ptr<RemoteMemory>,ranks> remotes{};
  std::array<TensorView,ranks> views{};
  auto good=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  auto make_data=[](float value){
    std::vector<std::uint8_t> data(bytes);
    auto bits=std::bit_cast<std::uint32_t>(value);
    for(std::size_t j=0;j<data.size();j+=4)for(unsigned k=0;k<4;++k)data[j+k]=static_cast<std::uint8_t>(bits>>(8*k));
    return data;
  };
  bool ok=true;
  for(std::size_t i=0;i<ranks;++i){
    traces[i].native_peer=true;traces[i].overlap=&gate;
    auto peer=make_local_peer(group,i+1);
    auto pair=make_loopback_pair();if(!peer||!pair.client||!pair.server){ok=false;break;}
    workers[i]=std::async(std::launch::async,[&,i,tcp=std::move(pair.server),peer=std::move(peer)]()mutable{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);if(!stream)return false;
      auto n=negotiate_server(*stream,{1,features,256*1024,memory_extensions(true,true,true,false)},features,deadline);
      if(n.status!=IoStatus::ok)return false;
      return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
        status=MemoryStatus::ok;return std::make_unique<ReduceBackend>(traces[i]);
      },4*bytes,16,15s,nullptr,std::move(peer))==IoStatus::ok;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(!stream){ok=false;break;}
    auto n=negotiate_client(*stream,{1,features,256*1024,memory_extensions(true,true)},features,deadline);
    if(n.status!=IoStatus::ok){ok=false;break;}
    remotes[i]=std::make_unique<RemoteMemory>(std::move(stream),n.agreed);
    if(!good(remotes[i]->open(0,deadline))){ok=false;break;}
    auto a=remotes[i]->allocate(bytes,deadline);if(!good(a)){ok=false;break;}
    views[i]={remotes[i].get(),a.handle,0,bytes};
    auto data=make_data(static_cast<float>(i+1));
    auto r=remotes[i]->upload_all(a.handle,0,data,deadline);
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||r.completed!=bytes){ok=false;break;}
  }
  if(ok){
    const auto chunk=ring?bytes/ranks:bytes;
    Collective collective(chunk,4);
    auto r=ring?collective.allreduce_ring_sum_f32(views,views,deadline):collective.allreduce_tree_sum_f32(views,views,deadline);
    if(fail)ok=r.io==IoStatus::ok&&r.status==MemoryStatus::limit&&r.failed_ranks&&!r.common_prefix&&!r.write_uncertain&&r.pipelined_reductions==2&&r.direct_bytes==2*chunk;
    else ok=r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.common_prefix==bytes&&
      r.pipelined_reductions==(ring?12u:3u)&&r.direct_bytes==6*bytes;
    ok=ok&&r.async_reductions==(async?(fail?1u:ring?12u:3u):0u);
    for(std::size_t i=0;i<ranks;++i){
      std::vector<std::uint8_t> out(bytes);
      auto got=remotes[i]->download_all(views[i].handle,0,out,deadline);
      ok=got.io==IoStatus::ok&&got.status==MemoryStatus::ok&&got.completed==bytes&&out==make_data(fail?static_cast<float>(i+1):10.0f)&&ok;
      ok=good(remotes[i]->free(views[i].handle,deadline))&&ok;
    }
  }
  for(auto& remote:remotes)if(remote){ok=good(remote->close(deadline))&&ok;remote.reset();}
  for(auto& worker:workers)if(worker.valid())ok=worker.get()&&ok;
  unsigned adds=0,fences=0;
  for(auto& trace:traces){ok=ok&&!trace.live;adds+=trace.async_adds;fences+=trace.stream_fences;}
  ok=ok&&adds==(async?(fail?1u:ring?12u:3u):0u)&&fences==adds;
  if(gate.cross_round)ok=ok&&gate.gated_fence.load();
  if(!ok)std::cerr<<"collective overlap regression: ring="<<ring<<" fail="<<fail<<" copies="<<gate.copies<<" reductions="<<gate.reductions<<'\n';
  return ok;
}
bool hybrid_tree_roundtrip(const TlsConfig& client,const TlsConfig& server){
  auto p0=TcpListener::bind_ipv4("127.0.0.1",0),p2=TcpListener::bind_ipv4("127.0.0.1",0);
  if(!p0||!p2)return false;
  auto external0=p0->port(),external2=p2->port();p0.reset();p2.reset();
  constexpr std::array<std::uint16_t,2> ports{30001,30002};
  auto group=make_local_peer_group(ports,5);if(!group)return false;
  constexpr auto features=feature_memory|feature_sync|feature_capability_extensions|feature_dependency_retire|feature_read_pipeline|feature_write_pipeline;
  constexpr std::size_t ranks=3,bytes=64*1024+4,chunk=64*1024;
  auto deadline=std::chrono::steady_clock::now()+25s;
  std::array<ReduceTrace,ranks> traces{};traces[0].native_peer=traces[1].native_peer=true;
  std::array<std::future<bool>,ranks> workers{};
  std::array<std::unique_ptr<RemoteMemory>,ranks> remotes{};
  std::array<TensorView,ranks> views{};
  auto good=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  bool ok=true;
  for(std::size_t i=0;i<ranks;++i){
    auto peer=i<2?make_local_peer(group,i+5):nullptr;
    if(i==0||i==2){
      // External tree edges reverse direction; both certificates need
      // clientAuth and serverAuth. Preserve the control-only EKUs.
      // GPU 1 has no external link, so GPU 0 must be leader.
      auto dir=std::filesystem::path(client.ca_file).parent_path();
      const std::string name=i==0?"peer-a":"peer-b";
      TlsConfig credentials{TlsRole::server,client.ca_file,(dir/(name+".pem")).string(),(dir/(name+".key")).string(),i==0?"peer-b.rinfabric.test":"peer-a.rinfabric.test"};
      PeerConfig cfg{"127.0.0.1","",i==0?external0:external2,0,std::move(credentials)};
      cfg.local_id=i==0?5:9;cfg.peers.push_back({i==0?9u:5u,"127.0.0.1",i==0?external2:external0,cfg.tls.peer_dns_name});
      auto external=make_peer_transfer(std::move(cfg));
      peer=i==0?make_hybrid_peer(std::move(peer),std::move(external)):std::move(external);
    }
    if(!peer){ok=false;break;}
    auto pair=make_loopback_pair();if(!pair.client||!pair.server){ok=false;break;}
    workers[i]=std::async(std::launch::async,[&,i,tcp=std::move(pair.server),peer=std::move(peer)]()mutable{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);if(!stream)return false;
      auto n=negotiate_server(*stream,{1,features,256*1024,memory_extensions(true,true,true,i!=1)},features,deadline);
      if(n.status!=IoStatus::ok)return false;
      return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
        status=MemoryStatus::ok;return std::make_unique<ReduceBackend>(traces[i]);
      },512*1024,16,25s,nullptr,std::move(peer))==IoStatus::ok;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);if(!stream){ok=false;break;}
    auto n=negotiate_client(*stream,{1,features,256*1024,memory_extensions(true,true)},features,deadline);
    if(n.status!=IoStatus::ok){ok=false;break;}
    remotes[i]=std::make_unique<RemoteMemory>(std::move(stream),n.agreed);
    if(!good(remotes[i]->open(0,deadline))){ok=false;break;}
    auto a=remotes[i]->allocate(bytes,deadline);if(!good(a)){ok=false;break;}
    views[i]={remotes[i].get(),a.handle,0,bytes};
    std::vector<std::uint8_t> input(bytes);
    for(std::size_t j=0;j<bytes;j+=4){
      auto bits=std::bit_cast<std::uint32_t>(static_cast<float>(i+1+j/4%17));
      for(unsigned k=0;k<4;++k)input[j+k]=static_cast<std::uint8_t>(bits>>(8*k));
    }
    auto upload=remotes[i]->upload_all(a.handle,0,input,deadline);
    if(upload.io!=IoStatus::ok||upload.status!=MemoryStatus::ok||upload.completed!=bytes){ok=false;break;}
  }
  if(ok){
    Collective collective(chunk);CollectivePlan plan{};
    ok=good(collective.plan_allreduce_observed(views,plan,deadline))&&plan.hierarchical&&plan.local_groups==2&&plan.intergroup_tree_edges==1&&plan.tree_direct_edges==2&&plan.preferred==ReductionPath::tree;
    if(!ok)std::cerr<<"hybrid plan: groups="<<plan.local_groups<<" intergroup="<<plan.intergroup_tree_edges<<" direct="<<plan.tree_direct_edges<<" hierarchical="<<plan.hierarchical<<'\n';
    auto r=collective.allreduce_sum_f32(views,views,deadline);
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||r.common_prefix!=bytes||r.direct_bytes!=4*bytes)
      std::cerr<<"hybrid transfer: io="<<static_cast<int>(r.io)<<" status="<<static_cast<int>(r.status)<<" failed="<<r.failed_ranks<<" prefix="<<r.common_prefix<<" direct="<<r.direct_bytes<<'\n';
    ok=ok&&r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.reduction==ReductionPath::tree&&r.hierarchical&&
      r.local_groups==2&&r.intergroup_tree_edges==1&&r.common_prefix==bytes&&r.direct_bytes==4*bytes;
    for(auto v:views){
      std::vector<std::uint8_t> output(bytes);auto read=v.session->download_all(v.handle,0,output,deadline);
      ok=ok&&read.io==IoStatus::ok&&read.status==MemoryStatus::ok&&read.completed==bytes;
      for(std::size_t j=0;j<bytes;j+=4){
        auto bits=std::bit_cast<std::uint32_t>(static_cast<float>(6+3*(j/4%17)));
        for(unsigned k=0;k<4;++k)ok=ok&&output[j+k]==static_cast<std::uint8_t>(bits>>(8*k));
      }
      ok=good(v.session->free(v.handle,deadline))&&ok;
    }
    PeerTransportStats stats{};
    ok=ok&&good(remotes[0]->peer_stats(stats,deadline))&&stats.handshakes==2&&stats.reuses==2&&stats.bytes==2*bytes;
  }
  for(auto& remote:remotes)if(remote){ok=good(remote->close(deadline))&&ok;remote.reset();}
  for(auto& w:workers)if(w.valid())ok=w.get()&&ok;
  if(!ok)std::cerr<<"hybrid tree roundtrip failed\n";
  return ok&&traces[0].peer_copies==2&&traces[1].peer_copies==2&&!traces[0].live&&!traces[1].live&&!traces[2].live;
}
bool ring_collective_roundtrip(const TlsConfig& client,const TlsConfig& server,bool supported,bool tree=false){
  constexpr auto features=feature_memory|feature_sync|feature_capability_extensions|feature_read_pipeline|feature_write_pipeline|feature_dependency_retire;
  constexpr std::size_t ranks=3,shard=87384,bytes=ranks*shard,chunk=64*1024;
  auto deadline=std::chrono::steady_clock::now()+14s;
  std::array<ReduceTrace,ranks> traces{};traces[1].supported=supported;
  std::array<std::future<bool>,ranks> workers{};std::array<std::unique_ptr<RemoteMemory>,ranks> remotes{};
  std::array<TensorView,ranks> tensors{},shards{};
  auto good=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  bool ok=true;
  for(std::size_t i=0;i<ranks;++i){
    auto pair=make_loopback_pair();if(!pair.client||!pair.server){ok=false;break;}
    workers[i]=std::async(std::launch::async,[&,i,tcp=std::move(pair.server)]()mutable{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);if(!stream)return false;
      auto n=negotiate_server(*stream,{1,features,512*1024,memory_extensions(true)},features,deadline);
      if(n.status!=IoStatus::ok)return false;
      return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
        status=MemoryStatus::ok;return std::make_unique<ReduceBackend>(traces[i]);
      },bytes+2*chunk,16,14s)==IoStatus::ok;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);if(!stream){ok=false;break;}
    auto n=negotiate_client(*stream,{1,features,512*1024,memory_extensions(true)},features,deadline);
    if(n.status!=IoStatus::ok){ok=false;break;}
    remotes[i]=std::make_unique<RemoteMemory>(std::move(stream),n.agreed);
    if(!good(remotes[i]->open(0,deadline))){ok=false;break;}
    auto a=remotes[i]->allocate(bytes,deadline);if(!good(a)){ok=false;break;}
    tensors[i]={remotes[i].get(),a.handle,0,bytes};
    shards[i]={remotes[i].get(),a.handle,i*shard,shard};
  }
  auto fill=[&]{
    for(std::size_t i=0;i<ranks;++i){
      std::vector<std::uint8_t> data(bytes);
      for(std::size_t j=0;j<bytes;j+=4){
        auto bits=std::bit_cast<std::uint32_t>(static_cast<float>(1+i+j/4%17));
        for(unsigned k=0;k<4;++k)data[j+k]=static_cast<std::uint8_t>(bits>>(8*k));
      }
      auto r=tensors[i].session->upload_all(tensors[i].handle,0,data,deadline);
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||r.completed!=bytes)return false;
    }
    return true;
  };
  auto verify=[&](std::span<const TensorView> views){
    for(auto v:views){
      std::vector<std::uint8_t> data(static_cast<std::size_t>(v.bytes));
      auto r=v.session->download_all(v.handle,v.offset,data,deadline);
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||r.completed!=v.bytes)return false;
      for(std::size_t j=0;j<data.size();j+=4){
        auto bits=std::bit_cast<std::uint32_t>(static_cast<float>(6+3*((v.offset+j)/4%17)));
        for(unsigned k=0;k<4;++k)if(data[j+k]!=static_cast<std::uint8_t>(bits>>(8*k)))return false;
      }
    }
    return true;
  };
  if(ok&&fill()){
    Collective group(chunk);
    auto invalid=shards;++invalid[1].offset;
    auto bad=group.reduce_scatter_sum_f32(tensors,invalid,deadline);
    if(!tree){
      auto r=group.reduce_scatter_sum_f32(tensors,shards,deadline);
      ok=bad.status==MemoryStatus::invalid&&r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.common_prefix==shard&&
        r.reduction==(supported?ReductionPath::ring:ReductionPath::host)&&verify(shards);
      ok=fill()&&ok;
    }
    auto plan=group.plan_allreduce(tensors);
    ok=ok&&plan.ranks==ranks&&plan.levels==2&&plan.tree_estimated_ns>0&&plan.ring_estimated_ns>0;
    auto ring_order=plan.ring_order;std::sort(ring_order.begin(),ring_order.begin()+ranks);
    for(std::size_t i=0;i<ranks;++i)ok=ok&&ring_order[i]==i;
    auto order=plan.tree_order;std::sort(order.begin(),order.begin()+ranks);
    for(std::size_t i=0;i<ranks;++i)ok=ok&&order[i]==i;
    auto all=tree?group.allreduce_tree_sum_f32(tensors,tensors,deadline):group.allreduce_ring_sum_f32(tensors,tensors,deadline);
    if(supported){
      ok=ok&&all.io==IoStatus::ok&&all.status==MemoryStatus::ok&&all.common_prefix==bytes&&
        all.reduction==(tree?ReductionPath::tree:ReductionPath::ring)&&!all.nonprefix_ranks&&verify(tensors);
    }else{
      ok=ok&&all.status==MemoryStatus::unavailable&&!all.common_prefix;
    }
    for(auto v:tensors)ok=good(v.session->free(v.handle,deadline))&&ok;
  }else ok=false;
  for(auto& remote:remotes)if(remote){ok=good(remote->close(deadline))&&ok;remote.reset();}
  for(auto& w:workers)if(w.valid())ok=w.get()&&ok;
  unsigned adds=0;for(auto& trace:traces){ok=ok&&!trace.live;adds+=trace.adds;}
  ok=ok&&(supported?(tree?adds==2*((bytes+chunk-1)/chunk):std::all_of(traces.begin(),traces.end(),[](const auto& tr){return tr.adds>0;})):adds==0);
  if(!ok)std::cerr<<"ring collective failed, GPU support="<<supported<<"\n";
  return ok;
}
bool collective_roundtrip(const TlsConfig& client,const TlsConfig& server,bool fail){
  constexpr auto features=feature_memory|feature_read_pipeline|feature_write_pipeline|feature_capability_extensions|submission_batch_features|feature_submission_batch_v2;
  auto deadline=std::chrono::steady_clock::now()+12s;
  CollectiveGate gate;
  std::array<WriteTrace,2> traces{};
  for(auto& trace:traces)trace.gate=&gate;
  traces[1].fail_at=fail?2:0;
  std::array<std::future<bool>,2> workers{};
  std::array<std::unique_ptr<RemoteMemory>,2> remotes{};
  std::array<TensorView,2> input{},output{},graph_input{};
  std::array<std::array<SubmissionCommand,1>,2> commands{};
  std::array<std::uint32_t,1> after{};
  std::array<RankGraph,2> graphs{};
  auto is=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  auto transferred=[](const TransferResult& r,std::size_t n){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.completed==n;};
  bool ok=true;
  for(std::size_t i=0;i<2;++i){
    auto pair=make_loopback_pair();
    if(!pair.client||!pair.server){ok=false;break;}
    workers[i]=std::async(std::launch::async,[&,i,tcp=std::move(pair.server)]()mutable{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),server,deadline,io);
      if(!stream)return false;
      auto n=negotiate_server(*stream,{1,features,1024,memory_extensions(true)},features,deadline);
      if(n.status!=IoStatus::ok)return false;
      return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
        status=MemoryStatus::ok;return std::make_unique<WriteBackend>(traces[i]);
      },1024,8,12s)==IoStatus::ok;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(!stream){ok=false;break;}
    auto n=negotiate_client(*stream,{1,features,1024,memory_extensions(true)},features,deadline);
    if(n.status!=IoStatus::ok){ok=false;break;}
    remotes[i]=std::make_unique<RemoteMemory>(std::move(stream),n.agreed);
    auto& remote=*remotes[i];
    if(!is(remote.open(0,deadline))){ok=false;break;}
    auto a=remote.allocate(128,deadline);
    if(!is(a)){ok=false;break;}
    input[i]={&remote,a.handle,0,12};output[i]={&remote,a.handle,32,24};
    graph_input[i]={&remote,a.handle,16,12};
    auto stream_id=remote.stream_create(deadline);
    if(!is(stream_id)){ok=false;break;}
    commands[i][0]=SubmissionCommand::copy(a.handle,16,a.handle,0,12,stream_id.handle);
    graphs[i]={&remote,commands[i],after};
    // rank0 = [1,1,1], rank1 = [2,2,2], little endian binary32.
    std::array<std::uint8_t,12> data{};
    for(std::size_t j=0;j<data.size();j+=4){data[j+2]=i?0:0x80;data[j+3]=i?0x40:0x3f;}
    if(!transferred(remote.upload_all(a.handle,0,data,deadline),data.size())){ok=false;break;}
  }
  if(ok){
    Collective collective(8); // exercise a short final chunk
    auto invalid=output;invalid[1].session=invalid[0].session;
    auto bad=collective.allgather(input,invalid,deadline);
    ok=bad.phase==CollectivePhase::validation&&bad.status==MemoryStatus::invalid;
    GraphGroupResult group{};
    auto invalid_graphs=graphs;invalid_graphs[1].session=invalid_graphs[0].session;
    auto rejected=collective.run_graphs(invalid_graphs,deadline);
    ok=ok&&rejected.status==MemoryStatus::invalid&&!rejected.ranks[0].attempted;
    auto r=collective.allreduce_after_graphs(graphs,graph_input,input,group,deadline);
    ok=ok&&group.status==MemoryStatus::ok&&group.io==IoStatus::ok&&group.ranks[0].fenced&&group.ranks[1].fenced&&
      group.ranks[0].nodes[0].receipt&&group.ranks[1].nodes[0].receipt;
    if(fail){
      ok=ok&&r.io==IoStatus::ok&&r.status==MemoryStatus::limit&&r.phase==CollectivePhase::write&&
        r.failed_rank==1&&r.written[0]==8&&!r.written[1]&&!r.common_prefix&&r.write_uncertain&&r.failed_ranks==2&&r.uncertain_ranks==2;
    }else{
      ok=ok&&r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.common_prefix==12&&r.written[1]==12;
      for(auto v:input){
        std::array<std::uint8_t,12> bytes{};
        ok=transferred(v.session->download_all(v.handle,v.offset,bytes,deadline),bytes.size())&&ok;
        for(std::size_t j=0;j<bytes.size();j+=4)ok=ok&&!bytes[j]&&!bytes[j+1]&&bytes[j+2]==0x40&&bytes[j+3]==0x40;
      }
      // Restore differing rank shards; gather must preserve rank order.
      std::array<std::uint8_t,12> one{},two{};one.fill(0x11);two.fill(0x22);
      ok=transferred(input[0].session->upload_all(input[0].handle,0,one,deadline),one.size())&&ok;
      ok=transferred(input[1].session->upload_all(input[1].handle,0,two,deadline),two.size())&&ok;
      auto gathered=collective.allgather(input,output,deadline);
      ok=ok&&gathered.status==MemoryStatus::ok&&gathered.io==IoStatus::ok&&gathered.common_prefix==24;
      for(auto v:output){
        std::array<std::uint8_t,24> bytes{};
        ok=transferred(v.session->download_all(v.handle,v.offset,bytes,deadline),bytes.size())&&ok;
        ok=ok&&std::equal(one.begin(),one.end(),bytes.begin())&&std::equal(two.begin(),two.end(),bytes.begin()+12);
      }
      auto broadcast=collective.broadcast(input,1,deadline);
      ok=ok&&broadcast.status==MemoryStatus::ok&&broadcast.io==IoStatus::ok&&broadcast.common_prefix==12;
      std::array<std::uint8_t,12> bytes{};
      ok=transferred(input[0].session->download_all(input[0].handle,0,bytes,deadline),bytes.size())&&ok&&bytes==two;
    }
  }
  for(auto& remote:remotes)if(remote){ok=is(remote->close(deadline))&&ok;remote.reset();}
  for(auto& worker:workers)if(worker.valid())ok=worker.get()&&ok;
  ok=ok&&gate.arrived.load()==2&&traces[0].fences==1&&traces[1].fences==1;
  if(!ok)std::cerr<<"collective roundtrip failed; failure injection="<<fail<<"\n";
  return ok;
}
bool write_pipeline_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode,bool pump=false,bool scoped=false){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  const auto features=feature_memory|feature_write_pipeline|(scoped?(feature_sync|feature_dependency_retire|feature_capability_extensions):0u);
  const auto extensions=scoped?memory_extensions():CapabilityExtensions{};
  const auto offered=mode==3?feature_memory:features;
  auto deadline=std::chrono::steady_clock::now()+5s;
  WriteTrace trace;trace.fail_at=mode==1?2:mode==2?10:0;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto agreed=negotiate_server(*stream,{1,offered,1024,extensions},feature_memory,deadline);
    if(agreed.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),agreed.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<WriteBackend>(trace);
    },16384,8,5s)==IoStatus::ok;
  });
  bool ok=false;std::vector<std::uint8_t> input(10*992+17);
  for(std::size_t i=0;i<input.size();++i)input[i]=static_cast<std::uint8_t>(i%251);
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto agreed=negotiate_client(*stream,{1,features,1024,extensions},feature_memory,deadline);
      if(agreed.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),agreed.agreed);
        auto is=[](const auto& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(16384,deadline);
          if(is(a)){
            remote.enable_tls_exchange(pump);
            remote.reset_metrics();
            auto r=scoped?remote.collective_upload_all(a.handle,7,input,deadline):(pump&&mode!=3?remote.upload_all(a.handle,7,input,deadline):remote.upload_pipelined(a.handle,7,input,deadline));
            auto m=remote.metrics();
            auto prefix=mode==1?992u:mode==2?9u*992u:input.size();
            if(mode==3){
              ok=r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable&&!r.completed&&!m.requests;
              auto fallback=remote.upload_all(a.handle,7,input,deadline);
              ok=ok&&is(fallback)&&fallback.completed==input.size()&&!remote.metrics().pipeline_requests;
            }else{
              ok=r.io==IoStatus::ok&&r.completed==prefix&&r.status==(mode?MemoryStatus::limit:MemoryStatus::ok)&&
                 m.pipeline_windows==(mode==1?1u:2u)&&m.pipeline_requests==(mode==1?8u:11u)&&
                 m.pipeline_peak_inflight==8&&m.tx_frames==m.requests&&m.rx_frames==m.requests&&
                 m.upload_window_ok_bytes==prefix&&m.upload_window_skipped==(mode==1?6u:mode==2?1u:0u)&&
                 m.pipeline_failures==(mode?1u:0u)&&
                 m.tls_exchange_windows==(pump?(mode==1?1u:2u):0u)&&!m.tls_exchange_failures;
            }
            std::vector<std::uint8_t> output(input.size(),0);
            auto read=remote.download_all(a.handle,7,output,deadline);
            ok=ok&&is(read)&&read.completed==output.size()&&std::equal(output.begin(),output.begin()+prefix,input.begin())&&
               std::all_of(output.begin()+prefix,output.end(),[](auto b){return b==0xcc;});
            ok=is(remote.free(a.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  if(!worker.get())return false;
  return ok&&trace.calls==(mode==1?2u:mode==2?10u:mode==3?10u:11u);
}
// A peer accepts all three requests before replying, then loses a reply
// or lies about executing a skipped suffix. The client must disconnect.
bool write_pipeline_fault(const TlsConfig& client,const TlsConfig& server,bool lost,bool pump=false){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_write_pipeline;
  auto deadline=std::chrono::steady_clock::now()+5s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    if(negotiate_server(*stream,{1,features,1024},features,deadline).status!=IoStatus::ok)return false;
    std::array<Frame,3> requests{};
    for(auto& r:requests)if(read_frame(*stream,r,1024)!=IoStatus::ok||r.header.opcode!=static_cast<unsigned>(MemoryOp::upload_window))return false;
    auto send=[&](std::size_t i,MemoryStatus status){
      return write_frame(*stream,Frame{{memory_reply_opcode,requests[i].header.request_id,8},
        {0,0,0,0,0,0,0,static_cast<std::uint8_t>(status)}},1024)==IoStatus::ok;
    };
    if(!send(0,MemoryStatus::ok))return false;
    if(lost)return true;
    return send(1,MemoryStatus::limit)&&send(2,MemoryStatus::ok);
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto agreed=negotiate_client(*stream,{1,features,1024},features,deadline);
      if(agreed.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),agreed.agreed);
        remote.enable_tls_exchange(pump);
        std::vector<std::uint8_t> data(1985,1);
        auto r=remote.upload_pipelined(1,0,data,deadline);
        auto m=remote.metrics();
        ok=r.io!=IoStatus::ok&&r.completed==992&&m.pipeline_requests==3&&m.pipeline_failures==1&&
           m.upload_window_ok_bytes==992&&m.tls_exchange_windows==(pump?1u:0u)&&
           m.tls_exchange_failures==(pump&&lost?1u:0u)&&remote.upload(1,0,std::span<const std::uint8_t>(data).first(1),deadline).io==IoStatus::invalid_frame;
      }
    }
  }
  return worker.get()&&ok;
}
// Exercise both handshake versions over mTLS, including application IDs
// after negotiation. No actual operation is enabled by these test bits.
bool extension_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto base=feature_memory;
  Capabilities c{1,base|feature_capability_extensions,1024},s{1,base|feature_capability_extensions,512};
  c.extensions.set(0);c.extensions.set(40);c.extensions.set(255);
  s.extensions.set(40);s.extensions.set(127);s.extensions.set(255);
  CapabilityExtensions expected{},client_required{},server_required{};
  expected.set(40);expected.set(255);
  if(mode==1){s.features=base;s.extensions={};expected={};}
  if(mode==2){c.features=base;c.extensions={};expected={};}
  if(mode==3)client_required.set(0);
  if(mode==4)server_required.set(127);
  auto deadline=std::chrono::steady_clock::now()+5s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,s,base,deadline,server_required);
    if(mode==4)return n.status==IoStatus::invalid_frame;
    if(n.status!=IoStatus::ok||n.agreed.extensions!=expected||n.agreed.frame_limit!=512||
       n.agreed.features!=(mode==1||mode==2?base:base|feature_capability_extensions))return false;
    Frame request{};
    auto rc=read_frame(*stream,request,512);
    if(mode==3)return rc!=IoStatus::ok;
    return rc==IoStatus::ok&&request.header.request_id==2&&request.header.opcode==99&&
      request.payload==std::vector<std::uint8_t>{42}&&write_frame(*stream,request,512)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,c,base,deadline,client_required);
      if(mode==3||mode==4)ok=n.status!=IoStatus::ok;
      else{
        Frame request{{99,2,1},{42}},reply{};
        ok=n.status==IoStatus::ok&&n.agreed.extensions==expected&&n.agreed.frame_limit==512&&
          n.agreed.features==(mode==1||mode==2?base:base|feature_capability_extensions)&&
          write_frame(*stream,request,512)==IoStatus::ok&&read_frame(*stream,reply,512)==IoStatus::ok&&
          reply.header.request_id==2&&reply.payload==request.payload;
      }
    }
  }
  return worker.get()&&ok;
}
// A malformed extension welcome or a bit the client did not advertise
// cannot silently downgrade to legacy mode.
bool command_window_roundtrip(const TlsConfig& client,const TlsConfig& server,bool supported,bool pump=false){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_legacy_stream|submission_batch_features|feature_submission_batch_v2|feature_capability_extensions;
  auto offered=memory_extensions();if(!supported)offered.words[0]&=~(std::uint32_t{1}<<extension_command_window);
  auto deadline=std::chrono::steady_clock::now()+8s;
  StagingTrace trace;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,1024,offered},feature_memory,deadline);
    if(n.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<StagingBackend>(trace);
    },128,8,8s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,1024,memory_extensions()},feature_memory,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);
        auto is=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(16,deadline),b=remote.allocate(16,deadline);
          if(is(a)&&is(b)){
            remote.enable_tls_exchange(pump);
            std::array commands{SubmissionCommand::copy(b.handle,0,a.handle,0,4,0),
              SubmissionCommand::record(999,0),SubmissionCommand::copy(b.handle,4,a.handle,4,4,0)};
            std::array<SubmissionResult,3> out{};
            remote.reset_metrics();
            auto r=remote.submit_command_window(commands,out,deadline);
            if(supported){
              auto m=remote.metrics();
              ok=is(r)&&out[0].attempted&&out[0].status==MemoryStatus::ok&&out[0].receipt&&
                out[1].attempted&&out[1].status==MemoryStatus::invalid&&!out[1].receipt&&!out[2].attempted&&
                m.pipeline_requests==3&&m.pipeline_windows==1&&m.submission_ok==1&&m.submission_skipped==1&&
                m.tls_exchange_windows==(pump?1u:0u)&&!m.tls_exchange_failures;
            }else ok=r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable&&!remote.metrics().requests;
            ok=is(remote.context_sync(deadline))&&ok;
            ok=is(remote.free(a.handle,deadline))&&is(remote.free(b.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  return worker.get()&&ok;
}
// Simultaneous large transfers exceed ordinary socket buffer capacity.
// Both owners run the pump; neither side starts with a blocking write.
bool tls_duplex_roundtrip(const TlsConfig& client,const TlsConfig& server){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  auto deadline=std::chrono::steady_clock::now()+20s;
  auto exchange=[&](std::unique_ptr<TcpStream> tcp,const TlsConfig& cfg,std::size_t send_size,std::size_t recv_size,unsigned seed,unsigned peer_seed){
    IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp),cfg,deadline,io);if(!stream)return false;
    std::vector<std::uint8_t> tx(send_size),rx(recv_size,0);
    auto value=[](std::size_t i,unsigned s){return static_cast<std::uint8_t>((i*17+s)%251);};
    for(std::size_t i=0;i<tx.size();++i)tx[i]=value(i,seed);
    std::array<std::span<const std::uint8_t>,3> parts{std::span(tx).first(13),{},std::span(tx).subspan(13)};
    auto r=stream->exchange_exact(parts,rx);
    if(r.status!=IoStatus::ok||r.accepted!=tx.size()||r.received!=rx.size())return false;
    for(std::size_t i=0;i<rx.size();++i)if(rx[i]!=value(i,peer_seed))return false;
    // Ordinary framing remains usable after the pump drained its output.
    Frame f{{99,12,1},{42}},reply{};
    if(cfg.role==TlsRole::client)return write_frame(*stream,f)==IoStatus::ok&&read_frame(*stream,reply)==IoStatus::ok&&reply.payload==f.payload;
    return read_frame(*stream,reply)==IoStatus::ok&&reply.payload==f.payload&&write_frame(*stream,reply)==IoStatus::ok;
  };
  constexpr std::size_t a=6*1024*1024+17,b=5*1024*1024+23;
  auto worker=std::async(std::launch::async,[&]{return exchange(std::move(pair.server),server,b,a,71,19);});
  bool ok=exchange(std::move(pair.client),client,a,b,19,71);
  return worker.get()&&ok;
}
bool bulk_window_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_capability_extensions;
  constexpr std::uint32_t frame=static_cast<std::uint32_t>(read_pipeline_chunk+bulk_window_header);
  auto offered=memory_extensions();if(mode==2)offered.words[0]&=~(std::uint32_t{1}<<extension_bulk_window);
  auto deadline=std::chrono::steady_clock::now()+15s;
  WriteTrace trace;trace.fail_at=mode==1?2:0;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,frame,offered},feature_memory,deadline);
    if(n.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<WriteBackend>(trace);
    },2*read_pipeline_chunk,8,15s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,frame,memory_extensions()},feature_memory,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);
        auto is=[](const auto& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(2*read_pipeline_chunk,deadline);
          if(is(a)){
            std::vector<std::uint8_t> x(read_pipeline_chunk,19),y(read_pipeline_chunk,71),out(x.size(),0xff),out2(y.size(),0xff);
            std::array<BulkTransfer,4> jobs{{{a.handle,0,x,{}},{a.handle,0,{},out},
              {a.handle,x.size(),y,{}},{a.handle,x.size(),{},out2}}};
            std::array<BulkResult,4> results{};
            remote.reset_metrics();
            auto r=remote.transfer_bulk_window(jobs,results,deadline);auto m=remote.metrics();
            if(mode==2)ok=r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable&&!m.requests;
            else{
              ok=is(r)&&results[0].attempted&&results[0].status==MemoryStatus::ok&&results[1].attempted&&
                results[1].status==MemoryStatus::ok&&out==x&&results[2].attempted&&m.bulk_windows==1&&
                m.bulk_tx_peak<=bulk_window_budget&&m.bulk_rx_peak<=bulk_window_budget&&m.tls_exchange_windows==1;
              if(mode==1)ok=ok&&results[2].status==MemoryStatus::limit&&!results[3].attempted&&
                m.bulk_skipped==1&&m.bulk_upload_bytes==x.size()&&m.bulk_download_bytes==x.size()&&
                std::all_of(out2.begin(),out2.end(),[](auto b){return b==0xff;});
              else{
                ok=ok&&results[2].status==MemoryStatus::ok&&results[3].attempted&&results[3].status==MemoryStatus::ok&&out2==y;
                remote.enable_bulk_window();remote.reset_metrics();
                std::vector<std::uint8_t> check(2*x.size(),0);
                auto downloaded=remote.download_all(a.handle,0,check,deadline);
                ok=ok&&is(downloaded)&&downloaded.completed==check.size()&&remote.metrics().bulk_windows==1&&
                  std::equal(x.begin(),x.end(),check.begin())&&std::equal(y.begin(),y.end(),check.begin()+x.size());
              }
            }
            if(mode!=1){
              std::array<std::uint8_t,8> packed{1,2,3,4,5,6,7,8},roundtrip{};
              remote.reset_metrics();
              auto written=remote.transfer_strided(a.handle,9,x.size(),4,packed,{},deadline);
              auto read=remote.transfer_strided(a.handle,9,x.size(),4,{},roundtrip,deadline);
              auto metrics=remote.metrics();
              ok=ok&&is(written)&&written.completed==8&&is(read)&&read.completed==8&&roundtrip==packed&&
                metrics.bulk_windows==(mode==2?0u:2u);
              auto invalid=remote.transfer_strided(a.handle,0,2,4,packed,{},deadline);
              ok=ok&&invalid.status==MemoryStatus::invalid&&!invalid.completed&&remote.metrics().requests==metrics.requests;
            }
            ok=is(remote.free(a.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  return worker.get()&&ok&&trace.calls==(mode==0?4u:2u);
}
// Real v2 dispatcher: the same mixed batch shape emitted by the proxy
// queue, with owned upload bytes, separate receipt/download namespaces,
// and an invalid suffix that must never be executed.
bool staged_scatter_roundtrip(const TlsConfig& client,const TlsConfig& server,bool scatter,bool automatic=false,bool streaming=false){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  const auto features=feature_memory|feature_legacy_stream|submission_staging_features|feature_async_h2d|feature_async_d2h|(streaming?feature_capability_extensions:0u);
  const auto extensions=streaming?memory_extensions(true):CapabilityExtensions{};
  constexpr std::uint32_t frame=2*read_pipeline_chunk;
  auto deadline=std::chrono::steady_clock::now()+10s;
  StagingTrace trace;trace.allow_upload_reservations=true;trace.allow_download_reservations=true;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,frame,extensions},features,deadline);
    if(n.status!=IoStatus::ok)return false;
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& s){
      s=MemoryStatus::ok;return std::make_unique<StagingBackend>(trace);
    },4*read_pipeline_chunk,8,10s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,frame,extensions},features,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);if(!automatic)remote.enable_tls_exchange(scatter);
        auto is=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(read_pipeline_chunk,deadline),b=remote.allocate(read_pipeline_chunk,deadline);
          if(is(a)&&is(b)){
            auto payload=std::make_shared<std::vector<std::uint8_t>>(read_pipeline_chunk);
            for(std::size_t i=0;i<payload->size();++i)(*payload)[i]=static_cast<std::uint8_t>(i%251);
            std::array commands{SubmissionCommand::upload(a.handle,0,0,payload),
              SubmissionCommand::copy(b.handle,0,a.handle,0,8,0),
              SubmissionCommand::download(b.handle,0,8,0),
              SubmissionCommand::copy(b.handle,read_pipeline_chunk,a.handle,0,8,0),
              SubmissionCommand::upload(b.handle,0,0,payload)};
            // Keep the skipped upload small enough for the v2 frame limit.
            commands[4]=SubmissionCommand::upload_slice(b.handle,0,0,payload,0,8);
            std::array<SubmissionResult,5> results{};
            remote.reset_metrics();
            auto r=remote.submit_batch(commands,results,deadline);auto m=remote.metrics();
            ok=is(r)&&results[0].attempted&&results[0].status==MemoryStatus::ok&&results[0].receipt&&
               results[1].attempted&&results[1].status==MemoryStatus::ok&&results[1].receipt>results[0].receipt&&
               results[2].attempted&&results[2].status==MemoryStatus::ok&&results[2].receipt&&
               results[3].attempted&&results[3].status==MemoryStatus::invalid&&!results[4].attempted&&
               m.requests==1&&m.tx_frames==1&&m.rx_frames==1&&m.submission_ok==3&&m.submission_skipped==1&&
               m.staged_scatter_batches==(scatter?1u:0u)&&m.tls_exchange_windows==(scatter?1u:0u)&&
               m.staged_scatter_upload_bytes==(scatter?payload->size()+8:0u)&&
               m.submission_stream_batches==(streaming?1u:0u);
            ok=is(remote.context_sync(deadline))&&ok;
            auto collected=remote.collect_download(results[2].receipt,8,deadline);
            ok=is(collected)&&collected.data==std::vector<std::uint8_t>(8,1)&&ok;
            ok=is(remote.free(a.handle,deadline))&&is(remote.free(b.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  return worker.get()&&ok&&trace.checked_uploads==1;
}
struct GraphTrace {
  std::vector<std::size_t> copies;
  std::vector<std::pair<NativeObject,NativeObject>> records,waits;
  unsigned created_events=0,destroyed_events=0,fail_at=0;
  std::vector<char> work;unsigned grants=0,released=0;bool fail_download=false;
};
struct GraphBackend final:MemoryBackend{
  GraphTrace& trace;DeviceAddress next=4096;NativeObject object=1;
  std::uint64_t ticket=0;bool grant=false;
  explicit GraphBackend(GraphTrace& t):trace(t){}
  MemoryStatus allocate(std::size_t n,DeviceAddress& out)override{out=next;next+=n+4096;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::unavailable;}
  MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::unavailable;}
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::unavailable;}
  MemoryStatus copy_async(DeviceAddress,DeviceAddress,std::size_t n,NativeObject)override{
    trace.work.push_back('C');trace.copies.push_back(n);return trace.copies.size()==trace.fail_at?MemoryStatus::limit:MemoryStatus::ok;
  }
  MemoryStatus create_sync(SyncKind kind,NativeObject& out)override{
    out=object++;if(kind==SyncKind::event)++trace.created_events;return MemoryStatus::ok;
  }
  MemoryStatus destroy_sync(SyncKind kind,NativeObject)override{if(kind==SyncKind::event)++trace.destroyed_events;return MemoryStatus::ok;}
  MemoryStatus record(NativeObject event,NativeObject stream)override{trace.records.emplace_back(event,stream);return MemoryStatus::ok;}
  MemoryStatus wait_event(NativeObject stream,NativeObject event)override{trace.waits.emplace_back(event,stream);return MemoryStatus::ok;}
  MemoryStatus synchronize_context()override{return MemoryStatus::ok;}
  MemoryStatus transfer_credits(TransferCredits& out)override{out={8,8};return MemoryStatus::ok;}
  MemoryStatus begin_staging_wave(bool,std::uint64_t n)override{
    if(grant||n!=1)return MemoryStatus::limit;grant=true;++trace.grants;return MemoryStatus::ok;
  }
  void end_staging_wave()noexcept override{if(grant){grant=false;++trace.released;}}
  MemoryStatus upload_async(DeviceAddress,std::span<const std::uint8_t> b,NativeObject)override{
    if(!grant||b.size()!=8||!std::all_of(b.begin(),b.end(),[](auto x){return x==0x45;}))return MemoryStatus::invalid;
    trace.work.push_back('U');return MemoryStatus::ok;
  }
  MemoryStatus download_async(DeviceAddress,std::size_t n,NativeObject,std::uint64_t id)override{
    if(!grant||n!=8)return MemoryStatus::invalid;
    trace.work.push_back('D');if(trace.fail_download)return MemoryStatus::limit;
    ticket=id;return MemoryStatus::ok;
  }
  MemoryStatus collect_download(std::uint64_t id,std::span<std::uint8_t> b)override{
    if(!ticket||ticket!=id||b.size()!=8)return MemoryStatus::invalid;
    ticket=0;std::fill(b.begin(),b.end(),0x23);return MemoryStatus::ok;
  }
  MemoryStatus load_ptx(std::string_view,NativeObject& out)override{out=object++;return MemoryStatus::ok;}
  MemoryStatus unload_module(NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus get_function(NativeObject,std::string_view,NativeObject& out)override{out=object++;return MemoryStatus::ok;}
  MemoryStatus launch(NativeObject,NativeObject,LaunchShape,std::span<const KernelArg> args)override{
    if(args.size()!=1||args[0].kind!=ArgKind::buffer)return MemoryStatus::invalid;
    trace.work.push_back('K');return MemoryStatus::ok;
  }
};
bool copy_graph_roundtrip(const TlsConfig& client,const TlsConfig& server,bool fail){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|submission_batch_features|feature_capability_extensions;
  auto deadline=std::chrono::steady_clock::now()+8s;
  GraphTrace trace;trace.fail_at=fail?2:0;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,1024,memory_extensions(true)},features,deadline);
    if(n.status!=IoStatus::ok||!copy_graph_enabled(n.agreed))return false;
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
      status=MemoryStatus::ok;return std::make_unique<GraphBackend>(trace);
    },4096,32,8s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,1024,memory_extensions(true)},features,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);
        auto is=[](const MemoryReply& r,MemoryStatus status=MemoryStatus::ok){return r.io==IoStatus::ok&&r.status==status;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(128,deadline),b=remote.allocate(128,deadline),c=remote.allocate(128,deadline),d=remote.allocate(128,deadline);
          auto s1=remote.stream_create(deadline),s2=remote.stream_create(deadline);
          if(is(a)&&is(b)&&is(c)&&is(d)&&is(s1)&&is(s2)){
            std::array nodes{CopyGraphNode{b.handle,0,a.handle,0,8,s1.handle},
              CopyGraphNode{c.handle,32,a.handle,32,32,s2.handle},
              CopyGraphNode{d.handle,0,b.handle,0,8,s2.handle},
              CopyGraphNode{c.handle,0,d.handle,0,8,s1.handle}};
            const auto plan=plan_copy_graph(nodes);
            auto bad=nodes;bad[0].after=1;
            auto unknown=nodes;unknown[3].dst=9999;
            std::array<SubmissionResult,4> out{};
            remote.reset_metrics();
            ok=plan&&plan->order[0]==1&&plan->order[1]==0&&plan->order[2]==2&&plan->order[3]==3&&
              plan->event_mask==5&&plan->waves==3&&!plan_copy_graph(bad)&&
              is(remote.submit_copy_graph(bad,out,deadline),MemoryStatus::invalid)&&!remote.metrics().requests&&
              is(remote.submit_copy_graph(unknown,out,deadline),MemoryStatus::invalid)&&is(remote.submit_copy_graph(nodes,out,deadline));
            ok=ok&&out[1].attempted&&out[1].status==MemoryStatus::ok&&out[1].receipt&&
              remote.metrics().copy_graph_batches==2&&remote.metrics().copy_graph_nodes==8;
            if(fail)ok=ok&&out[0].attempted&&out[0].status==MemoryStatus::limit&&!out[0].receipt&&!out[2].attempted&&!out[3].attempted;
            else ok=ok&&out[0].attempted&&out[0].receipt>out[1].receipt&&out[2].receipt>out[0].receipt&&out[3].receipt>out[2].receipt;
            ok=is(remote.context_sync(deadline))&&ok;
            ok=is(remote.stream_destroy(s1.handle,deadline))&&is(remote.stream_destroy(s2.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  const auto served=worker.get();
  const std::vector<std::size_t> expected=fail?std::vector<std::size_t>{32,8}:std::vector<std::size_t>{32,8,8,8};
  return served&&ok&&trace.copies==expected&&trace.created_events==2&&trace.destroyed_events==2&&
    (fail?trace.records.empty()&&trace.waits.empty():
      trace.records.size()==2&&trace.waits.size()==2&&trace.records[0].first==trace.waits[0].first&&
      trace.records[1].first==trace.waits[1].first&&trace.records[0].second!=trace.waits[0].second&&
      trace.records[1].second!=trace.waits[1].second);
}
bool submission_graph_roundtrip(const TlsConfig& client,const TlsConfig& server,bool fail){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|submission_staging_features|feature_staging_wave|feature_async_h2d|feature_async_d2h|feature_kernel|feature_capability_extensions;
  auto deadline=std::chrono::steady_clock::now()+8s;
  GraphTrace trace;trace.fail_download=fail;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,4096,memory_extensions(true)},features,deadline);
    if(n.status!=IoStatus::ok||!submission_graph_enabled(n.agreed))return false;
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
      status=MemoryStatus::ok;return std::make_unique<GraphBackend>(trace);
    },8192,32,8s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,4096,memory_extensions(true)},features,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);
        auto is=[](const MemoryReply& r,MemoryStatus status=MemoryStatus::ok){return r.io==IoStatus::ok&&r.status==status;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(128,deadline),b=remote.allocate(128,deadline),c=remote.allocate(128,deadline);
          auto s1=remote.stream_create(deadline),s2=remote.stream_create(deadline);
          auto module=remote.load_ptx(".version 7.0\n.target sm_70\n.address_size 64\n.visible .entry f(.param .u64 p){ret;}\n",deadline);
          auto fn=remote.get_function(module.handle,"f",deadline);
          if(is(a)&&is(b)&&is(c)&&is(s1)&&is(s2)&&is(module)&&is(fn)){
            auto payload=std::make_shared<const std::vector<std::uint8_t>>(8,0x45);
            std::array args{KernelArg{ArgKind::buffer,b.handle,0}};
            auto kernel=SubmissionCommand::kernel(fn.handle,s2.handle,{{1,1,1},{1,1,1},0},args);
            if(kernel){
              std::array commands{SubmissionCommand::upload(a.handle,0,s1.handle,payload),
                SubmissionCommand::copy(c.handle,32,b.handle,32,32,s2.handle),
                SubmissionCommand::copy(b.handle,0,a.handle,0,8,s2.handle),*kernel,
                SubmissionCommand::download(b.handle,0,8,s1.handle),
                SubmissionCommand::copy(c.handle,0,b.handle,0,8,s1.handle)};
              std::array<std::uint32_t,6> after{};
              auto plan=plan_submission_graph(commands,after,features);
              std::array<SubmissionResult,6> out{};
              auto bad=commands;bad[5].words[0]=99999;
              remote.reset_metrics();
              ok=plan&&plan->schedule.order[0]==1&&plan->schedule.order[1]==0&&plan->schedule.order[2]==2&&
                plan->schedule.order[3]==3&&plan->schedule.predecessors[3]==7&&
                is(remote.submit_graph(bad,after,out,deadline),MemoryStatus::invalid)&&
                is(remote.submit_graph(commands,after,out,deadline))&&out[1].receipt&&out[0].receipt>out[1].receipt&&
                out[2].receipt>out[0].receipt&&out[3].attempted&&out[3].status==MemoryStatus::ok&&!out[3].receipt&&
                remote.metrics().submission_graph_batches==2;
              if(fail)ok=ok&&out[4].attempted&&out[4].status==MemoryStatus::limit&&!out[5].attempted;
              else ok=ok&&out[4].receipt&&out[5].receipt>out[2].receipt;
              ok=is(remote.context_sync(deadline))&&ok;
              if(!fail){
                auto collected=remote.collect_download(out[4].receipt,8,deadline);
                ok=is(collected)&&collected.data==std::vector<std::uint8_t>(8,0x23)&&ok;
              }
            }
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  const auto served=worker.get();
  const std::vector<char> expected=fail?std::vector<char>{'C','U','C','K','D'}:std::vector<char>{'C','U','C','K','D','C'};
  return served&&ok&&trace.work==expected&&trace.grants==2&&trace.released==2&&trace.created_events==trace.destroyed_events&&
    trace.created_events>0&&!trace.waits.empty();
}
bool collection_stream_roundtrip(const TlsConfig& client,const TlsConfig& server,bool direct){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  constexpr auto features=feature_memory|feature_legacy_stream|download_collect_batch_features|feature_capability_extensions;
  constexpr std::uint32_t chunk=64*1024,frame=4*chunk;
  auto deadline=std::chrono::steady_clock::now()+10s;
  StagingTrace trace;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    auto n=negotiate_server(*stream,{1,features,frame,memory_extensions(true)},features,deadline);
    if(n.status!=IoStatus::ok||!collection_stream_enabled(n.agreed))return false;
    return serve_memory_session(std::move(stream),n.agreed,[&](std::uint32_t,MemoryStatus& status){
      status=MemoryStatus::ok;return std::make_unique<StagingBackend>(trace);
    },4*chunk,8,10s)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,frame,memory_extensions(true)},features,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);remote.enable_tls_exchange(direct);
        auto is=[](const MemoryReply& r,MemoryStatus status=MemoryStatus::ok){return r.io==IoStatus::ok&&r.status==status;};
        if(is(remote.open(0,deadline))){
          auto a=remote.allocate(3*chunk,deadline);
          if(is(a)){
            auto d1=remote.download_async(a.handle,0,chunk,0,deadline);
            auto d2=remote.download_async(a.handle,chunk,chunk,0,deadline);
            auto d3=remote.download_async(a.handle,2*chunk,chunk,0,deadline);
            std::array requests{DownloadRequest{d1.handle,chunk},DownloadRequest{d2.handle,chunk},DownloadRequest{d3.handle,chunk}};
            std::vector<std::uint8_t> scratch(3*chunk,0xcc);
            remote.reset_metrics();
            auto duplicate=requests;duplicate[1]=duplicate[0];
            auto bad=remote.collect_download_batch(duplicate,scratch,deadline);
            auto prefix=remote.collect_download_batch(requests,scratch,deadline);
            ok=is(d1)&&is(d2)&&is(d3)&&bad.status==MemoryStatus::invalid&&bad.io==IoStatus::ok&&!bad.completed&&
              prefix.io==IoStatus::ok&&prefix.status==MemoryStatus::not_ready&&prefix.completed==chunk&&
              std::all_of(scratch.begin(),scratch.begin()+chunk,[](auto b){return b==1;})&&
              std::all_of(scratch.begin()+chunk,scratch.end(),[](auto b){return b==0xcc;});
            auto suffix=remote.collect_download_batch(std::span(requests).subspan(1),std::span(scratch).subspan(chunk),deadline);
            auto metrics=remote.metrics();
            ok=ok&&suffix.io==IoStatus::ok&&suffix.status==MemoryStatus::ok&&suffix.completed==2*chunk&&
              std::all_of(scratch.begin()+chunk,scratch.begin()+2*chunk,[](auto b){return b==2;})&&
              std::all_of(scratch.begin()+2*chunk,scratch.end(),[](auto b){return b==3;})&&
              metrics.collection_stream_batches==2&&metrics.requests==2&&metrics.rx_frames==2&&
              metrics.collection_direct_batches==2&&metrics.tls_exchange_windows==(direct?2u:0u)&&
              metrics.collection_bytes==3*chunk&&metrics.rx_bytes==5*chunk+2*(header_size+4)+5*4;
            if(!ok)std::cerr<<"collection_stream: pump="<<direct<<" bad="<<static_cast<int>(bad.io)<<"/"<<static_cast<int>(bad.status)
              <<" prefix="<<static_cast<int>(prefix.io)<<"/"<<static_cast<int>(prefix.status)<<"/"<<prefix.completed
              <<" suffix="<<static_cast<int>(suffix.io)<<"/"<<static_cast<int>(suffix.status)<<"/"<<suffix.completed
              <<" metrics="<<metrics.json()<<"\n";
            ok=is(remote.collect_download(d1.handle,chunk,deadline),MemoryStatus::invalid)&&ok;
            ok=is(remote.free(a.handle,deadline))&&ok;
          }
          ok=is(remote.close(deadline))&&ok;
        }
      }
    }
  }
  return worker.get()&&ok;
}
bool direct_collection_fault(const TlsConfig& client,const TlsConfig& server,unsigned mode,bool streaming=false){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  const auto features=feature_memory|download_collect_batch_features|(streaming?feature_capability_extensions:0u);
  const std::uint32_t nbytes=streaming?64*1024:8,frame=streaming?4*nbytes:1024;
  const auto extensions=streaming?memory_extensions(true):CapabilityExtensions{};
  auto deadline=std::chrono::steady_clock::now()+5s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream||negotiate_server(*stream,{1,features,frame,extensions},features,deadline).status!=IoStatus::ok)return false;
    Frame request{};
    if(read_frame(*stream,request,frame)!=IoStatus::ok||request.header.opcode!=static_cast<unsigned>(streaming?MemoryOp::collection_stream:MemoryOp::download_collect_batch)||request.payload.size()!=32)return false;
    // Two eight-byte downloads: first success, second not_ready.
    const auto size=12+2*nbytes;
    Frame response{{memory_reply_opcode,request.header.request_id,size},std::vector<std::uint8_t>(size)};
    std::fill_n(response.payload.begin()+8,nbytes,0x23);
    response.payload[11+nbytes]=static_cast<std::uint8_t>(MemoryStatus::not_ready);
    if(mode==0)response.payload[12+nbytes]=1; // nonzero padding
    if(mode==1){
      auto hdr=encode(response.header);return hdr&&stream->write_exact(*hdr)==IoStatus::ok&&
        stream->write_exact(std::span(response.payload).first(8+nbytes))==IoStatus::ok;
    }
    if(mode==2){response.header.payload_size=4;response.payload.resize(4);response.payload[3]=static_cast<std::uint8_t>(MemoryStatus::invalid);}
    if(mode==3){
      ++response.header.request_id;
      // Receiver must reject at the header; sending a large body after
      // that deliberate disconnect makes the fault fixture racy.
      auto hdr=encode(response.header);
      return hdr&&stream->write_exact(*hdr)==IoStatus::ok;
    }
    return write_frame(*stream,response,frame)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream){
      auto n=negotiate_client(*stream,{1,features,frame,extensions},features,deadline);
      if(n.status==IoStatus::ok){
        RemoteMemory remote(std::move(stream),n.agreed);remote.enable_tls_exchange();
        std::array requests{DownloadRequest{1,nbytes},DownloadRequest{2,nbytes}};
        std::vector<std::uint8_t> scratch(2*nbytes,0xff);
        auto r=remote.collect_download_batch(requests,scratch,deadline);
        ok=r.io!=IoStatus::ok&&!r.completed&&std::all_of(scratch.begin(),scratch.end(),[](auto b){return b==0xff;})&&
          remote.collect_download_batch(requests,scratch,deadline).io==IoStatus::invalid_frame&&remote.metrics().requests==1;
        if(mode!=1)ok=ok&&r.io==IoStatus::invalid_frame;
      }
    }
  }
  return worker.get()&&ok;
}
bool tls_duplex_timeout(const TlsConfig& client,const TlsConfig& server){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  auto deadline=std::chrono::steady_clock::now()+5s;
  std::promise<void> ready,release;auto started=ready.get_future();auto finish=release.get_future();
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    ready.set_value();if(!stream)return false;
    return finish.wait_until(deadline)==std::future_status::ready;
  });
  IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
  bool ok=false;
  if(stream&&started.wait_until(deadline)==std::future_status::ready){
    stream->set_deadline(std::chrono::steady_clock::now()+100ms);
    std::array<std::uint8_t,1> rx{};
    auto r=stream->exchange_exact({},rx);
    ok=r.status==IoStatus::timeout&&!r.received&&stream->read_exact(rx)==IoStatus::error;
  }
  release.set_value();stream.reset();return worker.get()&&ok;
}
bool extension_fault(const TlsConfig& client,const TlsConfig& server,bool unknown){
  auto pair=make_loopback_pair();if(!pair.client||!pair.server)return false;
  Capabilities caps{1,feature_memory|feature_capability_extensions,1024};
  caps.extensions.set(2);
  auto deadline=std::chrono::steady_clock::now()+5s;
  auto worker=std::async(std::launch::async,[&]{
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
    if(!stream)return false;
    Frame f{};
    if(read_frame(*stream,f,12)!=IoStatus::ok||!decode_capabilities(f,hello_opcode)||
       write_frame(*stream,encode_capabilities(welcome_opcode,caps),12)!=IoStatus::ok||
       read_frame(*stream,f,extension_payload_limit)!=IoStatus::ok||
       decode_extensions(f,extension_hello_opcode)!=caps.extensions)return false;
    auto bits=caps.extensions;
    if(unknown)bits.set(200);
    auto response=encode_extensions(extension_welcome_opcode,bits);
    if(!unknown)response.payload[3]=2;
    return write_frame(*stream,response,extension_payload_limit)==IoStatus::ok;
  });
  bool ok=false;
  {
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    if(stream)ok=negotiate_client(*stream,caps,feature_memory,deadline).status==IoStatus::invalid_frame;
  }
  return worker.get()&&ok;
}
// Force a handshake read stall by withholding the client hello until
// the owner callback runs. Also verify the callback cannot escape into
// application reads and refusal/exception abort authentication.
bool handshake_progress_roundtrip(const TlsConfig& client,const TlsConfig& server){
  for(unsigned mode=0;mode<3;++mode){
    auto pair=make_loopback_pair();
    if(!pair.client||!pair.server)return false;
    const auto deadline=std::chrono::steady_clock::now()+5s;
    std::promise<void> entered,reading;
    auto ready=entered.get_future(),read_ready=reading.get_future();
    auto worker=std::async(std::launch::async,[&]{
      const auto owner=std::this_thread::get_id();
      unsigned calls=0;
      IoStatus io;
      auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io,[&]{
        if(std::this_thread::get_id()!=owner)return false;
        if(++calls==1)entered.set_value();
        if(mode==2)throw 1;
        return mode==0;
      },2ms);
      if(mode)return !stream&&io==IoStatus::error&&calls==1;
      if(!stream||io!=IoStatus::ok||!calls)return false;
      const auto before=calls;
      reading.set_value();
      Frame f{};
      return read_frame(*stream,f)==IoStatus::ok&&f.header.request_id==123&&
        f.payload==std::vector<std::uint8_t>{7}&&calls==before;
    });
    bool ok=ready.wait_until(deadline)==std::future_status::ready;
    if(!mode&&ok){
      IoStatus io;
      auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
      ok=stream&&io==IoStatus::ok&&read_ready.wait_until(deadline)==std::future_status::ready;
      if(ok){
        // Long enough to trigger the former 2 ms callback if retained.
        std::this_thread::sleep_for(20ms);
        ok=write_frame(*stream,Frame{{3,123,1},{7}})==IoStatus::ok;
      }
    }
    if(!ok)pair.client.reset();
    if(!worker.get()||!ok)return false;
  }
  return true;
}
// A stalled receiver forces TCP backpressure. Resume only once the
// writer callback has run, then verify every plaintext byte exactly once.
bool tls_write_progress_roundtrip(const TlsConfig& client,const TlsConfig& server){
  for(unsigned mode=0;mode<2;++mode){
    auto pair=make_loopback_pair();
    if(!pair.client||!pair.server)return false;
    auto deadline=std::chrono::steady_clock::now()+10s;
    std::promise<void> entered;auto ready=entered.get_future();
    std::vector<std::uint8_t> data(16*1024*1024);
    for(std::size_t i=0;i<data.size();++i)data[i]=static_cast<std::uint8_t>(i^(i>>8));
    auto worker=std::async(std::launch::async,[&]{
      IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,io);
      if(!stream||ready.wait_until(deadline)!=std::future_status::ready)return false;
      if(mode)return true;
      std::vector<std::uint8_t> actual(data.size());
      return stream->read_exact(actual)==IoStatus::ok&&actual==data;
    });
    IoStatus io;auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,io);
    unsigned calls=0;bool ok=false;
    if(stream){
      auto owner=std::this_thread::get_id();
      auto result=stream->write_exact(data,[&]{
        if(std::this_thread::get_id()!=owner)return false;
        if(++calls==1)entered.set_value();
        return mode==0;
      },2ms);
      ok=calls&&(mode?result==IoStatus::error&&stream->write_exact(std::span<const std::uint8_t>(data).first(1))==IoStatus::error:result==IoStatus::ok);
    }
    stream.reset();
    if(!worker.get()||!ok)return false;
  }
  return true;
}
}
// Independent authenticated rank connections; no shared rank buffer or
// process-local pointer is used by the distributed coordinator.
bool adaptive_tile_policy(){
  AdaptiveTile policy;
  constexpr std::size_t tile=1024*1024;constexpr std::uint64_t bytes=tile+4;
  for(unsigned i=0;i<AdaptiveTile::warmup;++i){
    if(policy.propose(2,bytes,tile,4))return false;
    policy.observe(2,bytes,tile,false,100);
  }
  if(!policy.propose(2,bytes,tile,4))return false;
  policy.observe(2,bytes,tile,true,80);
  for(unsigned i=1;i<AdaptiveTile::probe_interval;++i)
    if(!policy.propose(2,bytes,tile,4))return false;
  if(policy.propose(2,bytes,tile,4))return false;
  if(policy.propose(1,bytes,tile,4)||policy.propose(2,bytes+4,tile,4))return false;
  return AdaptiveTile::half(131080,8)==65536&&!policy.propose(2,bytes,65536,4);
}
bool adaptive_tile_roundtrip(const TlsConfig& client,const TlsConfig& server,bool legacy){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,2> tickets{};tickets[0].fill(151);tickets[1].fill(152);
  const auto deadline=std::chrono::steady_clock::now()+25s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,20s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,2,tickets[i],deadline,io,{},true,true,true,!legacy||i==0);
    if(!r)return false;
    constexpr auto tile=distributed_round_budget/2;
    constexpr auto bytes=tile+7;
    for(unsigned round=0;round<=AdaptiveTile::warmup;++round){
      const auto wanted=round==AdaptiveTile::warmup&&!legacy?tile/2:tile;
      unsigned writes=0;
      auto result=r->submit_tiles({1,bytes,0,DistributedType::u8},
        [&](auto off,std::span<std::uint8_t> b){
          if(b.size()!=std::min<std::uint64_t>(wanted,bytes-off))return false;
          std::fill(b.begin(),b.end(),static_cast<std::uint8_t>(i+1));return true;
        },[&](auto off,std::span<const std::uint8_t> b){
          auto shard=off/bytes;
          if(shard>1||b.size()!=std::min<std::uint64_t>(wanted,bytes-off%bytes))return false;
          ++writes;return std::all_of(b.begin(),b.end(),[&](auto x){return x==shard+1;});
        },deadline,{}, {}, {},[]{},i==0);
      if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||
         writes!=2*((bytes+wanted-1)/wanted))return false;
    }
    return r->close(deadline)==IoStatus::ok;
  };
  auto other=std::async(std::launch::async,rank,1);
  const auto x=rank(0),y=other.get();return service.get()==IoStatus::ok&&x&&y;
}
bool adaptive_window_policy(){
  AdaptiveWindow policy;
  constexpr std::uint64_t tile=1024,large=tile*3,short_tail=tile+16;
  WindowTiming bad;bad.add(100,10,115);
  WindowTiming good;good.add(100,100,110);
  WindowTiming empty;
  for(unsigned i=0;i<AdaptiveWindow::min_samples;++i){
    if(!policy.offer(2,large,tile))return false;
    policy.observe(2,large,tile,bad);
  }
  // The veto cannot affect a different operation or extent bucket.
  if(!policy.offer(1,large,tile)||!policy.offer(2,short_tail,tile))return false;
  for(unsigned i=0;i<AdaptiveWindow::skip_rounds;++i)
    if(policy.offer(2,large,tile))return false;
  // A declined group or missing worker yields no sample; offers
  // remain enabled rather than oscillating out of phase with peers.
  for(unsigned i=0;i<8;++i){
    if(!policy.offer(2,large,tile))return false;
    policy.observe(2,large,tile,empty);
  }
  policy.observe(2,large,tile,good);
  if(!policy.offer(2,large,tile))return false;
  policy.observe(2,large,tile,good);
  if(!policy.offer(2,large,tile))return false;
  // Sender-only/single tile and unsupported key do not poison history.
  return policy.offer(2,tile,tile)&&policy.offer(99,large,tile);
}
bool tile_prefetch_lifecycle(){
  std::array<std::uint8_t,4> buf{};
  std::atomic<bool> entered{false},stopped{false},finished{false};
  auto load=[&](std::uint64_t off,std::size_t n,std::span<std::uint8_t> b){
    if(off==0){b[0]=static_cast<std::uint8_t>(n);return true;}
    if(off==1)return false;
    if(off==2)throw std::runtime_error("test");
    entered.store(true);
    while(!stopped.load())std::this_thread::yield();
    finished.store(true);return false;
  };
  auto stop=[&]{stopped.store(true);};
  {
    TilePrefetch worker(load,stop);
    if(worker.wait()||worker.start(0,0,buf)||!worker.start(0,4,buf)||
       worker.start(0,4,buf)||!worker.wait()||buf[0]!=4||
       !worker.start(1,4,buf)||worker.wait()||!worker.start(2,4,buf)||worker.wait())return false;
    if(!worker.start(3,4,buf))return false;
    auto end=std::chrono::steady_clock::now()+2s;
    while(!entered.load()&&std::chrono::steady_clock::now()<end)std::this_thread::yield();
    if(!entered.load())return false;
    // Destructor must signal an executing read and join it.
  }
  return stopped.load()&&finished.load();
}
bool distributed_roundtrip(const TlsConfig& client,const TlsConfig& server,bool mismatch=false,bool bad_ticket=false,bool tiled=false,bool fault=false,unsigned write_fault=0){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,2> tickets{};tickets[0].fill(13);tickets[1].fill(27);
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  // Only one invalid join is needed. Avoid racing a second TLS
  // handshake against an already failed service.
  if(bad_ticket){
    auto ticket=tickets[1];ticket[0]^=1;
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,1,2,ticket,deadline,io);
    return !r&&service.get()==IoStatus::invalid_frame;
  }
  std::atomic<unsigned> finished_writes{0};
  auto rank=[&](std::size_t i){
    auto ticket=tickets[i];
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,2,ticket,deadline,io);
    if(!r)return false;
    auto word=[](float f){
      auto bits=std::bit_cast<std::uint32_t>(f);
      return std::array<std::uint8_t,4>{static_cast<std::uint8_t>(bits),static_cast<std::uint8_t>(bits>>8),
        static_cast<std::uint8_t>(bits>>16),static_cast<std::uint8_t>(bits>>24)};
    };
    std::array<std::uint8_t,4> out{91,91,91,91},input=word(float(i+1));
    if(mismatch){
      auto op=i?0u:2u;
      auto in=i?std::span<const std::uint8_t>{}:std::span<const std::uint8_t>(input);
      return r->submit({op,4,0},in,out,deadline)!=IoStatus::ok&&out==std::array<std::uint8_t,4>{91,91,91,91};
    }
    if(write_fault){
      // Both ranks must reach the local write phase. Fail either a
      // write or its completion fence, or verify positive global ack.
      bool wrote=false,fenced=false;
      auto result=r->submit_tiles({2,4,0},[&](std::uint64_t off,std::span<std::uint8_t> b){
        if(off||b.size()!=input.size())return false;
        std::copy(input.begin(),input.end(),b.begin());return true;
      },[&](std::uint64_t off,std::span<const std::uint8_t> b){
        if(off||b.size()!=out.size())return false;
        std::copy(b.begin(),b.end(),out.begin());wrote=true;
        return !(write_fault==1&&i==1);
      },deadline,[&]{
        fenced=true;
        if(write_fault==2&&i==1)return false;
        ++finished_writes;return true;
      });
      if(write_fault<=2)return wrote&&out==word(3)&&result.io!=IoStatus::ok&&
        !result.completed&&result.write_uncertain&&(fenced==(write_fault!=1||i!=1));
      return wrote&&fenced&&out==word(3)&&result.io==IoStatus::ok&&result.completed==4&&
        !result.write_uncertain&&finished_writes.load()==2&&r->close(deadline)==IoStatus::ok;
    }
    if(tiled){
      // Exceed the aggregate budget in all four operations, including
      // nonuniform tail tiles and rank-major gather/scatter offsets.
      const std::size_t bytes=distributed_round_budget+12;
      auto fill_words=[&](std::span<std::uint8_t> b,float f){
        auto w=word(f);for(std::size_t j=0;j<b.size();j+=4)std::copy(w.begin(),w.end(),b.begin()+j);
      };
      auto check_words=[&](std::span<const std::uint8_t> b,float f){
        auto w=word(f);for(std::size_t j=0;j<b.size();j+=4)if(!std::equal(w.begin(),w.end(),b.begin()+j))return false;
        return true;
      };
      if(fault){
        const std::size_t tile=distributed_round_budget/2;
        auto result=r->submit_tiles({2,bytes,0},[&](std::uint64_t off,std::span<std::uint8_t> b){
          if(i==1&&off>=tile)return false;
          fill_words(b,float(i+1));return true;
        },[&](std::uint64_t off,std::span<const std::uint8_t> b){
          return off==0&&b.size()==tile&&check_words(b,3);
        },deadline);
        return result.io!=IoStatus::ok&&result.completed==tile&&!result.write_uncertain;
      }
      // Opt-in read-ahead: verify the next tile has already been
      // staged when the current write begins, even for exact in-place.
      {
        std::vector<std::uint8_t> data(bytes);
        fill_words(data,float(i+1));
        std::atomic<bool> reading{false},stopped{false};
        std::atomic<unsigned> read_count{0};
        unsigned writes=0;
        std::thread::id worker_id{};
        const auto caller=std::this_thread::get_id();
        auto result=r->submit_tiles({2,bytes,0},
          [&](std::uint64_t off,std::span<std::uint8_t> b){
            if(reading.exchange(true))return false;
            const auto id=std::this_thread::get_id();
            if(off){
              if(id==caller||(worker_id!=std::thread::id{}&&worker_id!=id)){reading.store(false);return false;}
              worker_id=id;
            }else if(id!=caller){reading.store(false);return false;}
            std::copy_n(data.begin()+off,b.size(),b.begin());
            ++read_count;reading.store(false);return true;
          },[&](std::uint64_t off,std::span<const std::uint8_t> b){
            if(reading.load()||read_count.load()!=std::min<unsigned>(writes+2,3)||!check_words(b,3))return false;
            std::copy(b.begin(),b.end(),data.begin()+off);++writes;return true;
          },deadline,{}, {}, {},[&]{stopped.store(true);});
        if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||
           reading.load()||stopped.load()||read_count.load()!=3||writes!=3||worker_id==std::thread::id{}||!check_words(data,3))return false;
      }
      // V12 two-tile window: validate exact in-place result and odd tail.
      // All ranks offer the window; the first output runs on a worker.
      {
        std::vector<std::uint8_t> data(bytes);
        fill_words(data,float(i+1));
        const auto caller=std::this_thread::get_id();
        std::atomic<unsigned> writes{0},worker_writes{0};
        auto result=r->submit_tiles({2,bytes,0},
          [&](auto off,std::span<std::uint8_t> b){
            std::copy_n(data.begin()+off,b.size(),b.begin());return true;
          },[&](auto off,std::span<const std::uint8_t> b){
            if(!check_words(b,3))return false;
            if(std::this_thread::get_id()!=caller)++worker_writes;
            std::copy(b.begin(),b.end(),data.begin()+off);++writes;return true;
          },deadline,{}, {}, {},[]{},true);
        if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||
           writes!=3||worker_writes!=1||!check_words(data,3))return false;
      }
      // Different values on either side of the tile boundary expose
      // erroneous offsets, not just successful transfer sizes.
      std::vector<std::uint8_t> big(bytes),gather(bytes*2);
      auto init=[&](std::span<std::uint8_t> b,float base){
        fill_words(b.first(bytes-12),base);fill_words(b.last(12),base+10);
      };
      auto verify=[&](std::span<const std::uint8_t> b,float base,float tail){
        return check_words(b.first(bytes-12),base)&&check_words(b.last(12),tail);
      };
      init(big,float(i+1));
      auto result=r->submit_progress({2,bytes,0},big,big,deadline);
      if(result.io!=IoStatus::ok||result.completed!=bytes||!verify(big,3,23))return false;
      init(big,float(i+1));
      result=r->submit_progress({1,bytes,0},big,gather,deadline);
      if(result.io!=IoStatus::ok||result.completed!=bytes||
         !verify(std::span(gather).first(bytes),1,11)||!verify(std::span(gather).last(bytes),2,12))return false;
      init(std::span(gather).first(bytes),float(i+1));init(std::span(gather).last(bytes),float((i+1)*10));
      result=r->submit_progress({3,bytes,0},gather,std::span(gather).subspan(i*bytes,bytes),deadline);
      if(result.io!=IoStatus::ok||result.completed!=bytes||!verify(std::span(gather).subspan(i*bytes,bytes),i?30:3,i?50:23))return false;
      init(big,float(i+1));
      result=r->submit_progress({0,bytes,1},i?std::span<const std::uint8_t>(big):std::span<const std::uint8_t>{},big,deadline);
      return result.io==IoStatus::ok&&result.completed==bytes&&verify(big,2,12)&&r->close(deadline)==IoStatus::ok;
    }
    if(r->submit({2,4,0},input,out,deadline)!=IoStatus::ok||out!=word(3))return false;
    std::array<std::uint8_t,8> all{};
    if(r->submit({1,4,0},input,all,deadline)!=IoStatus::ok)return false;
    auto first=word(1),second=word(2);
    if(!std::equal(first.begin(),first.end(),all.begin())||!std::equal(second.begin(),second.end(),all.begin()+4))return false;
    auto other=word(float((i+1)*10));
    std::copy(input.begin(),input.end(),all.begin());std::copy(other.begin(),other.end(),all.begin()+4);
    if(r->submit({3,4,0},all,out,deadline)!=IoStatus::ok||out!=word(i?30:3))return false;
    if(r->submit({0,4,1},i?std::span<const std::uint8_t>(input):std::span<const std::uint8_t>{},out,deadline)!=IoStatus::ok||out!=word(2))return false;
    return r->close(deadline)==IoStatus::ok;
  };
  auto r1=std::async(std::launch::async,rank,1);
  const bool r0=rank(0),other=r1.get();
  const auto status=service.get();
  return r0&&other&&((fault||(write_fault&&write_fault<=2))?status!=IoStatus::ok:mismatch?status==IoStatus::invalid_frame:status==IoStatus::ok);
}
bool distributed_half_roundtrip(const TlsConfig& client,const TlsConfig& server,bool mismatch){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,3> tickets{};for(std::size_t i=0;i<3;++i)tickets[i].fill(static_cast<std::uint8_t>(30+i));
  auto deadline=std::chrono::steady_clock::now()+10s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,5s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,3,tickets[i],deadline,io);
    if(!r)return false;
    auto set=[](std::span<std::uint8_t> b,std::size_t at,std::uint16_t v){b[at]=static_cast<std::uint8_t>(v);b[at+1]=static_cast<std::uint8_t>(v>>8);};
    auto get=[](std::span<const std::uint8_t> b,std::size_t at){return unsigned(b[at])|(unsigned(b[at+1])<<8);};
    std::array<std::uint8_t,12> input{},output{};
    if(mismatch){
      output.fill(91);
      auto res=r->submit_progress({2,2,0,i==1?DistributedType::bf16:DistributedType::f16},
        std::span(input).first(2),std::span(output).first(2),deadline);
      return res.io!=IoStatus::ok&&!res.completed&&!res.write_uncertain&&output[0]==91&&output[1]==91;
    }
    for(auto type:{DistributedType::f16,DistributedType::bf16}){
      const bool half=type==DistributedType::f16;
      const std::uint16_t one=half?0x3c00:0x3f80,half_ulp=half?0x1000:0x3b80;
      // Two half-ULPs must accumulate before narrowing. Also exercise
      // subnormals, exact ties, signed zero, overflow, and NaN.
      set(input,0,i?half_ulp:one);
      set(input,2,1);
      set(input,4,i==1?half_ulp:i==2?0:one);
      set(input,6,0x8000);
      set(input,8,half?0x7bff:0x7f7f);
      set(input,10,i==1?(half?0x7e01:0x7fc1):one);
      auto res=r->submit_progress({2,input.size(),0,type},input,output,deadline);
      const auto inf=half?0x7c00u:0x7f80u;
      if(res.io!=IoStatus::ok||res.completed!=input.size()||res.write_uncertain||
         get(output,0)!=unsigned(one+1)||get(output,2)!=3||get(output,4)!=one||
         get(output,6)!=0x8000||get(output,8)!=inf||(get(output,10)&(inf|(half?0x200u:0x40u)))!=(inf|(half?0x200u:0x40u)))return false;
      // Shards at different offsets, exact in-place output.
      std::array<std::uint8_t,6> shards{};
      for(std::size_t j=0;j<3;++j)set(shards,j*2,i==j?one:half_ulp);
      auto own=std::span(shards).subspan(i*2,2);
      res=r->submit_progress({3,2,0,type},shards,own,deadline);
      if(res.io!=IoStatus::ok||get(own,0)!=unsigned(one+1))return false;
    }
    return r->close(deadline)==IoStatus::ok;
  };
  auto r1=std::async(std::launch::async,rank,1),r2=std::async(std::launch::async,rank,2);
  auto r0=rank(0);auto b=r1.get(),c=r2.get();auto status=service.get();
  return r0&&b&&c&&status==(mismatch?IoStatus::invalid_frame:IoStatus::ok);
}
bool distributed_reduction_roundtrip(const TlsConfig& client,const TlsConfig& server,bool mismatch){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,2> tickets{};tickets[0].fill(41);tickets[1].fill(42);
  auto deadline=std::chrono::steady_clock::now()+10s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,5s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,2,tickets[i],deadline,io);
    if(!r)return false;
    using T=DistributedType;using R=DistributedReduction;
    // Values 2 and 4 (rank-local shards 4 and 8 for scatter shard 1).
    // Expected SUM=6, PROD=8, MAX=4, MIN=2, AVG=3.
    const std::array<R,5> ops{R::sum,R::prod,R::max,R::min,R::avg};
    const std::array<unsigned,5> expected{6,8,4,2,3},scatter_expected{12,32,8,4,6};
    auto bits=[](T type,unsigned v)->std::uint64_t{
      if(type==T::f64)return std::bit_cast<std::uint64_t>(double(v));
      if(type==T::f32)return std::bit_cast<std::uint32_t>(float(v));
      if(type==T::bf16)return std::bit_cast<std::uint32_t>(float(v))>>16;
      // All test values are exact binary16 integers.
      unsigned exponent=0;for(unsigned n=v;n>1;n>>=1)++exponent;
      return ((exponent+15)<<10)|((v-(1u<<exponent))<<(10-exponent));
    };
    auto set=[](std::span<std::uint8_t> out,std::uint64_t value){
      for(std::size_t j=0;j<out.size();++j)out[j]=static_cast<std::uint8_t>(value>>(8*j));
    };
    auto equal=[](std::span<const std::uint8_t> out,std::uint64_t value){
      for(std::size_t j=0;j<out.size();++j)if(out[j]!=static_cast<std::uint8_t>(value>>(8*j)))return false;
      return true;
    };
    if(mismatch){
      std::array<std::uint8_t,4> in{},out{91,91,91,91};
      set(in,bits(T::f32,2));
      auto result=r->submit_progress({2,4,0,T::f32,i?R::max:R::min},in,out,deadline);
      return result.io!=IoStatus::ok&&!result.completed&&!result.write_uncertain&&out==std::array<std::uint8_t,4>{91,91,91,91};
    }
    for(auto type:{T::f16,T::bf16,T::f32,T::f64}){
      const auto width=distributed_width(type,2);
      std::array<std::uint8_t,16> input{};
      std::array<std::uint8_t,8> output{};
      auto one=std::span(input).first(width);auto out=std::span(output).first(width);
      for(std::size_t j=0;j<ops.size();++j){
        set(one,bits(type,i?4:2));
        auto result=r->submit_progress({2,width,0,type,ops[j]},one,out,deadline);
        if(result.io!=IoStatus::ok||result.completed!=width||result.write_uncertain||!equal(out,bits(type,expected[j])))return false;
        set(one,bits(type,i?4:2));
        set(std::span(input).subspan(width,width),bits(type,i?8:4));
        auto own=std::span(input).subspan(i*width,width);
        result=r->submit_progress({3,width,0,type,ops[j]},std::span(input).first(2*width),own,deadline);
        if(result.io!=IoStatus::ok||result.completed!=width||!equal(own,bits(type,i?scatter_expected[j]:expected[j])))return false;
      }
    }
    // FP64 sum must retain precision beyond the FP32 mantissa.
    std::array<std::uint8_t,8> in{},out{};
    set(in,std::bit_cast<std::uint64_t>(i?1.0:16777216.0));
    if(r->submit({2,8,0,T::f64,R::sum},in,out,deadline)!=IoStatus::ok||
       !equal(out,std::bit_cast<std::uint64_t>(16777217.0)))return false;
    // Single-NaN handling and deterministic signed-zero selection.
    for(auto op:{R::max,R::min}){
      set(in,i?0x7ff8000000000000ull:std::bit_cast<std::uint64_t>(2.0));
      if(r->submit({2,8,0,T::f64,op},in,out,deadline)!=IoStatus::ok||!equal(out,std::bit_cast<std::uint64_t>(2.0)))return false;
      set(in,i?0x8000000000000000ull:0);
      if(r->submit({2,8,0,T::f64,op},in,out,deadline)!=IoStatus::ok||!equal(out,op==R::min?0x8000000000000000ull:0))return false;
    }
    return r->close(deadline)==IoStatus::ok;
  };
  auto r1=std::async(std::launch::async,rank,1);
  const bool r0=rank(0),other=r1.get();
  return r0&&other&&service.get()==(mismatch?IoStatus::invalid_frame:IoStatus::ok);
}
bool distributed_integer_roundtrip(const TlsConfig& client,const TlsConfig& server){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,3> tickets{};for(std::size_t i=0;i<3;++i)tickets[i].fill(static_cast<std::uint8_t>(51+i));
  auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,3,tickets[i],deadline,io);
    if(!r)return false;
    using T=DistributedType;using R=DistributedReduction;
    const std::array<R,5> ops{R::sum,R::prod,R::max,R::min,R::avg};
    auto set=[](std::span<std::uint8_t> b,std::uint64_t v){
      for(std::size_t j=0;j<b.size();++j)b[j]=static_cast<std::uint8_t>(v>>(8*j));
    };
    auto equal=[](std::span<const std::uint8_t> b,std::uint64_t v){
      for(std::size_t j=0;j<b.size();++j)if(b[j]!=static_cast<std::uint8_t>(v>>(8*j)))return false;
      return true;
    };
    for(auto type:{T::i8,T::u8,T::i32,T::u32,T::i64,T::u64}){
      const auto w=distributed_width(type,2);
      const auto mask=std::numeric_limits<std::uint64_t>::max()>>(64-8*w);
      const auto sign=std::uint64_t{1}<<(8*w-1);
      const bool is_signed=type==T::i8||type==T::i32||type==T::i64;
      const auto largest=is_signed?sign-1:mask;
      const auto smallest=is_signed?sign:0;
      // Use separate lanes for unsigned overflow, negative signed
      // ordering, exact wide average and mixed-sign truncation.
      const std::array<std::array<std::uint64_t,3>,5> values{{
        {2,3,4},{largest,largest,largest},{smallest,smallest,smallest},
        {mask,2,0},{mask,mask,0}}};
      const std::array<std::array<std::uint64_t,5>,5> expected{{
        {9,24,4,2,3},
        {(largest+largest+largest)&mask,(largest*largest*largest)&mask,largest,largest,largest},
        {(smallest+smallest+smallest)&mask,(smallest*smallest*smallest)&mask,smallest,smallest,smallest},
        {1,0,is_signed?2:mask,is_signed?mask:0,is_signed?0:mask/3+(mask%3+2)/3},
        {(mask+mask)&mask,0,is_signed?0:mask,is_signed?mask:0,is_signed?0:(mask/3)*2+(mask%3*2)/3}}};
      std::array<std::uint8_t,40> input{},output{};
      auto one=std::span(input).first(5*w);auto out=std::span(output).first(5*w);
      for(std::size_t j=0;j<ops.size();++j){
        for(std::size_t lane=0;lane<values.size();++lane)set(one.subspan(lane*w,w),values[lane][i]);
        auto result=r->submit_progress({2,one.size(),0,type,ops[j]},one,out,deadline);
        if(result.io!=IoStatus::ok||result.completed!=one.size()||result.write_uncertain)return false;
        for(std::size_t lane=0;lane<values.size();++lane)
          if(!equal(out.subspan(lane*w,w),expected[lane][j]))return false;
        // Distinct rank-major shards, exact local alias for scatter.
        std::array<std::uint8_t,24> scatter{};
        for(std::size_t shard=0;shard<3;++shard)set(std::span(scatter).subspan(shard*w,w),i+shard+1);
        auto own=std::span(scatter).subspan(i*w,w);
        result=r->submit_progress({3,w,0,type,ops[j]},std::span(scatter).first(3*w),own,deadline);
        const std::array<std::uint64_t,5> shard_values{3*i+6,(i+1)*(i+2)*(i+3),i+3,i+1,i+2};
        if(result.io!=IoStatus::ok||result.completed!=w||!equal(own,shard_values[j]))return false;
      }
    }
    return r->close(deadline)==IoStatus::ok;
  };
  auto r1=std::async(std::launch::async,rank,1),r2=std::async(std::launch::async,rank,2);
  auto r0=rank(0);auto b=r1.get(),c=r2.get();auto status=service.get();
  return r0&&b&&c&&status==IoStatus::ok;
}
bool distributed_fp8_roundtrip(const TlsConfig& client,const TlsConfig& server,bool mismatch){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,2> tickets{};tickets[0].fill(61);tickets[1].fill(62);
  auto deadline=std::chrono::steady_clock::now()+10s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,5s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,2,tickets[i],deadline,io);
    if(!r)return false;
    using T=DistributedType;using R=DistributedReduction;
    if(mismatch){
      std::array<std::uint8_t,1> in{0x40},out{91};
      auto result=r->submit_progress({2,1,0,i?T::e4m3:T::e5m2},in,out,deadline);
      return result.io!=IoStatus::ok&&!result.completed&&!result.write_uncertain&&out[0]==91;
    }
    for(auto type:{T::e4m3,T::e5m2}){
      const bool e4=type==T::e4m3;
      const std::uint8_t two=0x40,four=static_cast<std::uint8_t>(e4?0x48:0x44),
        six=static_cast<std::uint8_t>(e4?0x4c:0x46),eight=static_cast<std::uint8_t>(e4?0x50:0x48),
        three=static_cast<std::uint8_t>(e4?0x44:0x42);
      const std::array<R,5> ops{R::sum,R::prod,R::max,R::min,R::avg};
      const std::array<std::uint8_t,5> answers{six,eight,four,two,three};
      for(std::size_t j=0;j<ops.size();++j){
        std::array<std::uint8_t,1> in{i?four:two},out{};
        auto result=r->submit_progress({2,1,0,type,ops[j]},in,out,deadline);
        if(result.io!=IoStatus::ok||result.completed!=1||result.write_uncertain||out[0]!=answers[j])return false;
        std::array<std::uint8_t,2> shards{i?four:two,i?two:four};
        auto own=std::span(shards).subspan(i,1);
        result=r->submit_progress({3,1,0,type,ops[j]},shards,own,deadline);
        if(result.io!=IoStatus::ok||result.completed!=1||own[0]!=answers[j])return false;
      }
      // AllGather and Broadcast are bit-preserving, even for NaNs.
      std::array<std::uint8_t,1> in{static_cast<std::uint8_t>(i?0xff:0x80)},out{};
      std::array<std::uint8_t,2> all{};
      if(r->submit({1,1,0,type},in,all,deadline)!=IoStatus::ok||all[0]!=0x80||all[1]!=0xff)return false;
      if(r->submit({0,1,1,type},i?std::span<const std::uint8_t>(in):std::span<const std::uint8_t>{},out,deadline)!=IoStatus::ok||out[0]!=0xff)return false;
      in[0]=static_cast<std::uint8_t>(e4?0x7e:0x7b);
      if(r->submit({2,1,0,type,R::sum},in,out,deadline)!=IoStatus::ok||out[0]!=(e4?0x7f:0x7c))return false;
    }
    return r->close(deadline)==IoStatus::ok;
  };
  auto r1=std::async(std::launch::async,rank,1);
  const bool r0=rank(0),other=r1.get();auto status=service.get();
  return r0&&other&&status==(mismatch?IoStatus::invalid_frame:IoStatus::ok);
}
bool distributed_bootstrap_roundtrip(const TlsConfig& client,const TlsConfig& server,bool mismatch){
  DistributedBootstrapId id{},second{};
  auto listener=prepare_distributed_bootstrap("127.0.0.1",id);
  auto other=prepare_distributed_bootstrap("127.0.0.1",second);
  if(!listener||!other||id==second||!is_distributed_bootstrap(id))return false;
  DistributedBootstrapEndpoint e{};DistributedTicket a{},b{},c{};
  if(!decode_distributed_bootstrap(id,0,2,e,a)||e.address!="127.0.0.1"||e.port!=listener->port()||
     !decode_distributed_bootstrap(id,1,2,e,b)||!decode_distributed_bootstrap(id,0,3,e,c)||a==b||a==c||
     decode_distributed_bootstrap(id,2,2,e,c))return false;
  auto corrupt=id;corrupt[127]=1;
  if(decode_distributed_bootstrap(corrupt,0,2,e,c)||prepare_distributed_bootstrap("0.0.0.0",corrupt))return false;
  const auto deadline=std::chrono::steady_clock::now()+5s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_bootstrap(*listener,server,id,deadline,5s);});
  if(mismatch){
    // Valid TLS but wrong group secret must not admit any rank.
    DistributedTicket bad{};if(!decode_distributed_bootstrap(second,0,2,e,bad))return false;
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,0,2,bad,deadline,io);
    return !r&&service.get()==IoStatus::invalid_frame;
  }
  auto rank=[&](std::size_t i){
    DistributedBootstrapEndpoint endpoint{};DistributedTicket ticket{};
    if(!decode_distributed_bootstrap(id,i,2,endpoint,ticket))return false;
    IoStatus io;auto r=DistributedRank::connect(endpoint.address,endpoint.port,client,i,2,ticket,deadline,io);
    if(!r)return false;
    std::array<std::uint8_t,1> in{static_cast<std::uint8_t>(i+1)};
    std::array<std::uint8_t,2> out{};
    return r->submit({1,1,0,DistributedType::u8},in,out,deadline)==IoStatus::ok&&
      out==std::array<std::uint8_t,2>{1,2}&&r->close(deadline)==IoStatus::ok;
  };
  // First arriving rank need not be rank zero.
  auto r1=std::async(std::launch::async,rank,1);
  const bool r0=rank(0),r1_ok=r1.get();const auto status=service.get();
  return r0&&r1_ok&&status==IoStatus::ok;
}
// V13 peer window, mixed V12 negotiation, per-round offer mismatch,
// and failed first fence. An unrelated rank never joins the transfer.
bool distributed_direct_roundtrip(const TlsConfig& client,const TlsConfig& server,bool compatible,unsigned reuse_mode=0){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,2> tickets{};tickets[0].fill(171);tickets[1].fill(172);
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,2,tickets[i],deadline,io,{},true,true,true,true,true,true,reuse_mode!=3||i==0);
    if(!r)return false;
    constexpr auto bytes=peer_transfer_limit+7;
    unsigned direct_calls=0,host_calls=0,fences=0,probes=0,resets=0;
    bool enabled=false;
    DistributedDirectPeer direct;direct.directory={i+1,peer_bit(compatible?2-i:3)};
    const bool expect_reuse=reuse_mode==1||reuse_mode==2;
    direct.routes=direct_rdma|direct_aead|(reuse_mode?(direct_reuse|direct_rdma_reuse):0u);
    direct.probe=[&](auto peer,bool outgoing){++probes;return peer==2-i&&outgoing==(i==0)?(reuse_mode==2&&i==1?0:1):-1;};
    direct.reset=[&](auto peer,bool outgoing){++resets;return peer==2-i&&outgoing==(i==0);};
    direct.enable_reuse=[&]{enabled=true;};
    direct.prepare=[&](auto off,auto n,auto peer,auto routes,PeerTicket& ticket){
      if(i!=1||peer!=1||routes!=(direct_rdma|direct_aead|(expect_reuse?(direct_reuse|direct_rdma_reuse):0u))||enabled!=expect_reuse||n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off))return false;
      ++direct_calls;ticket.port=1234;ticket.token.fill(static_cast<std::uint8_t>(direct_calls));return true;
    };
    direct.send=[&](auto off,auto n,auto peer,const PeerTicket& ticket){
      return enabled==expect_reuse&&i==0&&peer==2&&ticket.port==1234&&ticket.token[0]==++direct_calls&&n==std::min<std::uint64_t>(peer_transfer_limit,bytes-off);
    };
    direct.receive=[&]{return i==1&&direct_calls>fences;};
    DistributedRequest req{i?distributed_recv_op:distributed_send_op,bytes,1-i,DistributedType::u8};
    auto result=r->submit_tiles(req,[&](auto,std::span<std::uint8_t> b){++host_calls;std::fill(b.begin(),b.end(),19);return true;},
      [&](auto,std::span<const std::uint8_t> b){++host_calls;return std::all_of(b.begin(),b.end(),[](auto x){return x==19;});},
      deadline,[&]{++fences;return true;},{},{},{},false,&direct);
    return result.io==IoStatus::ok&&result.completed==bytes&&!result.write_uncertain&&
      (compatible?direct_calls==2&&!host_calls:!direct_calls&&host_calls>0)&&
      (i==0||fences==(compatible?2u:1u))&&enabled==expect_reuse&&probes==(expect_reuse?1u:0u)&&
      resets==(reuse_mode==2?1u:0u)&&r->close(deadline)==IoStatus::ok;
  };
  auto other=std::async(std::launch::async,rank,1);
  const auto x=rank(0),y=other.get();return service.get()==IoStatus::ok&&x&&y;
}
bool distributed_direct_batch_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,2> tickets{};tickets[0].fill(181);tickets[1].fill(182);
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,2,tickets[i],deadline,io,{},true,true,true,true,true,true,true,mode!=2||i==0);
    if(!r)return false;
    constexpr auto bytes=peer_transfer_limit+7;
    std::array<DistributedPeerMessage,2> messages{{{i==0,1-i,DistributedType::u8,bytes},{i==0,1-i,DistributedType::u8,17}}};
    std::array<DistributedDirectPeer,2> directs{};
    std::array<unsigned,2> calls{},probes{},resets{};std::array<bool,2> reuse{};
    unsigned host=0,fences=0;
    for(std::size_t j=0;j<directs.size();++j){
      auto& d=directs[j];d.directory={i+1,peer_bit(mode==1||(mode==4&&j==1)?3:2-i)};d.routes=direct_rdma|direct_aead|direct_reuse|direct_rdma_reuse;
      d.probe=[&,j](auto peer,bool outgoing){++probes[j];return peer==2-i&&outgoing==(i==0)?(j==0?0:1):-1;};
      d.reset=[&,j](auto peer,bool outgoing){++resets[j];return peer==2-i&&outgoing==(i==0);};
      d.enable_reuse=[&,j]{reuse[j]=true;};
      d.prepare=[&,j](auto off,auto n,auto peer,auto routes,PeerTicket& ticket){
        if(i!=1||!reuse[j]||peer!=1||routes!=directs[j].routes||n!=std::min<std::uint64_t>(peer_transfer_limit,messages[j].bytes-off))return false;
        ticket.port=1234;ticket.token.fill(static_cast<std::uint8_t>(10*j+ ++calls[j]));return true;
      };
      d.send=[&,j](auto off,auto n,auto peer,const PeerTicket& ticket){
        return i==0&&reuse[j]&&peer==2&&ticket.port==1234&&ticket.token[0]==10*j+ ++calls[j]&&n==std::min<std::uint64_t>(peer_transfer_limit,messages[j].bytes-off);
      };
      d.receive=[&]{return i==1;};
    }
    auto result=r->submit_peer_batch(messages,[&](auto,auto,std::span<std::uint8_t> b){++host;std::fill(b.begin(),b.end(),23);return true;},
      [&](auto,auto,std::span<const std::uint8_t> b){++host;return std::all_of(b.begin(),b.end(),[](auto x){return x==23;});},
      deadline,[&]{++fences;return mode!=3;},{},directs);
    if(mode==3)return result.io!=IoStatus::ok&&!result.completed&&(i==0||result.write_uncertain)&&!host;
    if(result.io!=IoStatus::ok||result.completed!=bytes+17||result.write_uncertain)return false;
    if(mode==0){
      if(host||calls!=std::array<unsigned,2>{2,1}||probes!=std::array<unsigned,2>{1,1}||
         resets!=std::array<unsigned,2>{1,0}||!reuse[0]||!reuse[1]||(i==1&&fences!=3))return false;
    }else if(mode==4){
      if(!host||calls!=std::array<unsigned,2>{2,0}||probes!=std::array<unsigned,2>{1,0}||
         resets!=std::array<unsigned,2>{1,0}||!reuse[0]||reuse[1])return false;
    }else if(!host||calls!=std::array<unsigned,2>{}||probes!=std::array<unsigned,2>{})return false;
    return r->close(deadline)==IoStatus::ok;
  };
  auto other=std::async(std::launch::async,rank,1);
  const auto x=rank(0),y=other.get();const auto rc=service.get();
  return x&&y&&(mode==3?rc!=IoStatus::ok:rc==IoStatus::ok);
}
bool distributed_peer_window_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,3> tickets{};for(std::size_t i=0;i<3;++i)tickets[i].fill(static_cast<std::uint8_t>(111+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::promise<void> done;auto finished=done.get_future().share();
  auto rank=[&](std::size_t i){
    using T=DistributedType;
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,3,tickets[i],deadline,io,{},mode!=1||i!=2);
    if(!r){if(i==0)done.set_value();return false;}
    if(i==2){
      if(finished.wait_until(deadline)!=std::future_status::ready)return false;
      if(mode==3)return true;
    }else{
      const auto bytes=distributed_round_budget+7;
      std::vector<std::uint8_t> data(bytes,0);
      const auto caller=std::this_thread::get_id();
      unsigned writes=0,worker_writes=0;
      DistributedProgress result;
      if(i==0){
        result=r->submit_tiles({distributed_send_op,bytes,1,T::u8},
          [](auto off,std::span<std::uint8_t> b){
            for(std::size_t j=0;j<b.size();++j)b[j]=static_cast<std::uint8_t>((off+j)%251);return true;
          },{},deadline,{},{},{},[]{},mode!=2);
        done.set_value();
      }else{
        result=r->submit_tiles({distributed_recv_op,bytes,0,T::u8},{},
          [&](auto off,std::span<const std::uint8_t> b){
            if(std::this_thread::get_id()!=caller)++worker_writes;
            std::copy(b.begin(),b.end(),data.begin()+off);++writes;return true;
          },deadline,[&]{return mode!=3;},{},{},[]{},true);
      }
      if(mode==3){
        if(result.io==IoStatus::ok||result.completed)return false;
        if(i==0)return !result.write_uncertain;
        return result.write_uncertain&&writes==1&&worker_writes==1&&
          std::all_of(data.end()-7,data.end(),[](auto b){return b==0;});
      }
      if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain)return false;
      if(i==1){
        if(writes!=2||worker_writes!=(mode==0?1u:0u))return false;
        for(std::size_t j=0;j<bytes;++j)if(data[j]!=j%251)return false;
      }
    }
    std::array<std::uint8_t,1> one{static_cast<std::uint8_t>(i)};std::array<std::uint8_t,3> all{};
    return r->submit({1,1,0,T::u8},one,all,deadline)==IoStatus::ok&&
      all==std::array<std::uint8_t,3>{0,1,2}&&r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2);
  const auto r0=rank(0),r1=a.get(),r2=b.get();const auto result=service.get();
  return r0&&r1&&r2&&(mode==3?result!=IoStatus::ok:result==IoStatus::ok);
}
bool distributed_peer_roundtrip(const TlsConfig& client,const TlsConfig& server,bool mismatch,bool write_fault=false){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,3> tickets{};for(std::size_t i=0;i<3;++i)tickets[i].fill(static_cast<std::uint8_t>(71+i));
  auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::promise<void> pair_done;
  auto paired=pair_done.get_future().share();
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,3,tickets[i],deadline,io);
    if(!r){if(i==0)pair_done.set_value();return false;}
    using T=DistributedType;
    if(mismatch||write_fault){
      if(i==2){
        // Unrelated rank must not be needed to admit this pair.
        paired.wait();return true;
      }
      std::array<std::uint8_t,2> in{11,22},out{91,91};
      DistributedProgress result;
      if(i==0){
        result=r->submit_progress({distributed_send_op,2,1,T::u8},in,{},deadline);
        pair_done.set_value();
        return result.io!=IoStatus::ok&&!result.completed&&!result.write_uncertain;
      }
      if(mismatch){
        result=r->submit_progress({distributed_recv_op,2,0,T::i8},{},out,deadline);
        return result.io!=IoStatus::ok&&!result.completed&&!result.write_uncertain&&out==std::array<std::uint8_t,2>{91,91};
      }
      result=r->submit_tiles({distributed_recv_op,2,0,T::u8},{},
        [&](std::uint64_t,std::span<const std::uint8_t> b){std::copy(b.begin(),b.end(),out.begin());return true;},
        deadline,[]{return false;});
      return result.io!=IoStatus::ok&&!result.completed&&result.write_uncertain&&out==in;
    }
    bool ok=true;
    if(i<2){
      // A transfer larger than the server scratch budget, including a
      // short final tile. Rank 2 waits for pair completion, so an
      // accidental all-rank barrier would fail this regression.
      const std::size_t bytes=distributed_round_budget+7;
      std::vector<std::uint8_t> data(bytes);
      if(i==0){
        for(std::size_t j=0;j<bytes;++j)data[j]=static_cast<std::uint8_t>(j%251);
        auto result=r->submit_progress({distributed_send_op,bytes,1,T::u8},data,{},deadline);
        ok=result.io==IoStatus::ok&&result.completed==bytes&&!result.write_uncertain;
        pair_done.set_value();
      }else{
        auto result=r->submit_progress({distributed_recv_op,bytes,0,T::u8},{},data,deadline);
        ok=result.io==IoStatus::ok&&result.completed==bytes&&!result.write_uncertain;
        for(std::size_t j=0;j<bytes&&ok;++j)ok=data[j]==static_cast<std::uint8_t>(j%251);
      }
    }else paired.wait();
    if(!ok)return false;
    // Rank 0 enters a collective while rank 1 sends to rank 2;
    // per-rank request sequence numbers are deliberately different.
    std::array<std::uint8_t,1> payload{77};
    if(i==1&&r->submit({distributed_send_op,1,2,T::u8},payload,{},deadline)!=IoStatus::ok)return false;
    if(i==2){payload[0]=0;if(r->submit({distributed_recv_op,1,1,T::u8},{},payload,deadline)!=IoStatus::ok||payload[0]!=77)return false;}
    payload[0]=static_cast<std::uint8_t>(i+1);
    std::array<std::uint8_t,3> all{};
    return r->submit({1,1,0,T::u8},payload,all,deadline)==IoStatus::ok&&
      all==std::array<std::uint8_t,3>{1,2,3}&&r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2);
  const auto r0=rank(0),r1=a.get(),r2=b.get();const auto result=service.get();
  return r0&&r1&&r2&&(write_fault?result!=IoStatus::ok:mismatch?result==IoStatus::invalid_frame:result==IoStatus::ok);
}
bool distributed_duplex_roundtrip(const TlsConfig& client,const TlsConfig& server,bool fault,bool window=false){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,4> tickets{};for(std::size_t i=0;i<4;++i)tickets[i].fill(static_cast<std::uint8_t>(81+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::promise<void> first_pair_entered,other_pair_entered;
  auto first=first_pair_entered.get_future().share(),other=other_pair_entered.get_future().share();
  std::atomic<unsigned> finished{0};
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,4,tickets[i],deadline,io);
    if(!r)return false;
    using T=DistributedType;
    const auto peer=i^1u;
    if(fault){
      std::array<std::uint8_t,1> in{static_cast<std::uint8_t>(i+10)},out{};
      if(i>=2){
        first.wait_until(deadline);
        return true;
      }
      auto result=r->submit_tiles({distributed_exchange_op,1,peer,T::u8},
        [&](std::uint64_t,std::span<std::uint8_t> b){b[0]=in[0];return true;},
        [&](std::uint64_t,std::span<const std::uint8_t> b){out[0]=b[0];return true;},
        deadline,[&]{return i==0;});
      if(i==0)first_pair_entered.set_value();
      return result.io!=IoStatus::ok&&!result.completed&&result.write_uncertain&&out[0]==peer+10;
    }
    // Pair 1 is deliberately delayed until pair 0 is already executing.
    // Pair 0 cannot finish until pair 1 enters its completion callback:
    // this detects a serial dispatcher or fixed wave barrier.
    if(i>=2&&first.wait_until(deadline)!=std::future_status::ready)return false;
    const std::size_t bytes=distributed_round_budget/2+13;
    std::vector<std::uint8_t> buffer(bytes,static_cast<std::uint8_t>(i+1));
    auto result=r->submit_tiles({distributed_exchange_op,bytes,peer,T::u8},
      [&](std::uint64_t off,std::span<std::uint8_t> b){
        std::copy_n(buffer.begin()+static_cast<std::size_t>(off),b.size(),b.begin());return true;
      },[&](std::uint64_t off,std::span<const std::uint8_t> b){
        std::copy(b.begin(),b.end(),buffer.begin()+static_cast<std::size_t>(off));return true;
      },deadline,[&]{
        if(finished.fetch_or(1u<<i)&(1u<<i))return true;
        if(i==0){first_pair_entered.set_value();return other.wait_until(deadline)==std::future_status::ready;}
        if(i==2)other_pair_entered.set_value();
        return true;
      },{},{},[]{},window);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||
       !std::all_of(buffer.begin(),buffer.end(),[&](auto b){return b==peer+1;}))return false;
    // Ordinary span in-place exchange uses the same transport path.
    std::array<std::uint8_t,1> one{static_cast<std::uint8_t>(i+20)};
    if(r->submit({distributed_exchange_op,1,peer,T::u8},one,one,deadline)!=IoStatus::ok||one[0]!=peer+20)return false;
    std::array<std::uint8_t,4> all{};one[0]=static_cast<std::uint8_t>(i);
    return r->submit({1,1,0,T::u8},one,all,deadline)==IoStatus::ok&&
      all==std::array<std::uint8_t,4>{0,1,2,3}&&r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2),c=std::async(std::launch::async,rank,3);
  auto r0=rank(0),r1=a.get(),r2=b.get(),r3=c.get();auto status=service.get();
  return r0&&r1&&r2&&r3&&(fault?status!=IoStatus::ok:status==IoStatus::ok);
}
bool distributed_direct_cycle_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,3> tickets{};for(std::size_t i=0;i<3;++i)tickets[i].fill(static_cast<std::uint8_t>(191+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,3,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,mode!=2||i!=1);
    if(!r)return false;
    constexpr auto bytes=peer_transfer_limit+7;
    const auto dst=(i+1)%3,src=(i+2)%3;
    unsigned sent=0,received=0,prepared=0,probes=0,resets=0,host=0,fences=0;
    bool reuse=false;
    DistributedDirectPeer d;
    d.cycle_disjoint=mode!=3||i!=1;
    d.directory={i+1,mode==1&&i==1?peer_bit(1):(peer_bit(dst+1)|peer_bit(src+1))};
    d.routes=direct_rdma|direct_aead|direct_reuse|direct_rdma_reuse;
    d.probe=[&](auto peer,bool out){++probes;return peer==(out?dst+1:src+1)?(i==0?0:1):-1;};
    d.reset=[&](auto peer,bool out){++resets;return peer==(out?dst+1:src+1);};
    d.enable_reuse=[&]{reuse=true;};
    d.prepare=[&](auto off,auto n,auto peer,auto routes,PeerTicket& ticket){
      if(!reuse||peer!=src+1||routes!=d.routes||off!=prepared*std::uint64_t(peer_transfer_limit)||
         n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off))return false;
      ++prepared;ticket.port=static_cast<std::uint16_t>(100+i);
      ticket.token.fill(static_cast<std::uint8_t>(prepared));return true;
    };
    d.send=[&](auto off,auto n,auto peer,const PeerTicket& ticket){
      if(!reuse||peer!=dst+1||ticket.port!=100+dst||ticket.token[0]!=sent+1||
         off!=sent*std::uint64_t(peer_transfer_limit)||n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off))return false;
      ++sent;return true;
    };
    d.receive=[&]{return ++received==prepared;};
    auto result=r->submit_tiles({distributed_cycle_op,bytes,dst,DistributedType::u8,DistributedReduction::sum,src},
      [&](auto,std::span<std::uint8_t> b){++host;std::fill(b.begin(),b.end(),static_cast<std::uint8_t>(i+1));return true;},
      [&](auto,std::span<const std::uint8_t> b){++host;return std::all_of(b.begin(),b.end(),[&](auto v){return v==src+1;});},
      deadline,[&]{++fences;return mode!=4||i!=1||fences!=2;},{},{},{},false,&d);
    if(mode==4)return result.io!=IoStatus::ok&&result.completed==peer_transfer_limit&&!host&&
      (i!=1||result.write_uncertain);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain)return false;
    if(mode==0){
      if(host||sent!=2||received!=2||prepared!=2||probes!=2||resets!=2||!reuse||fences!=2)return false;
    }else if(!host||sent||received||prepared||probes||resets||reuse)return false;
    return r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2);
  const auto x=rank(0),y=a.get(),z=b.get();const auto rc=service.get();
  return x&&y&&z&&(mode==4?rc!=IoStatus::ok:rc==IoStatus::ok);
}
bool distributed_direct_cycle_parallel(const TlsConfig& client,const TlsConfig& server,std::size_t ranks,bool fault){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::vector<DistributedTicket> tickets(ranks);
  for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(201+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::promise<void> one,three;
  auto first=one.get_future().share(),other=three.get_future().share();
  std::atomic<std::uint64_t> fenced{0},second_wave_sends{0};
  std::atomic<unsigned> active{0},peak{0};
  const auto all=(std::uint64_t{1}<<ranks)-1;
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io);
    if(!r)return false;
    constexpr auto bytes=peer_transfer_limit+7;
    const auto dst=(i+1)%ranks,src=(i+ranks-1)%ranks;
    unsigned sends=0,receives=0,prepares=0;
    DistributedDirectPeer d;
    d.directory={i+1,peer_bit(dst+1)|peer_bit(src+1)};d.routes=direct_rdma|direct_aead;
    d.cycle_disjoint=true;
    d.prepare=[&](auto off,auto n,auto peer,auto routes,PeerTicket& t){
      if(peer!=src+1||routes!=d.routes||off!=std::uint64_t(prepares)*peer_transfer_limit||
         n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off))return false;
      if(off&&fenced.load()!=all)return false;
      ++prepares;t.port=static_cast<std::uint16_t>(150+i);t.token.fill(static_cast<std::uint8_t>(prepares));return true;
    };
    d.send=[&](auto off,auto n,auto peer,const PeerTicket& t){
      if(peer!=dst+1||t.port!=150+dst||t.token[0]!=sends+1||off!=std::uint64_t(sends)*peer_transfer_limit||
         n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off))return false;
      if(off&&fenced.load()!=all)return false;
      if(off&&(i%2||i==ranks-1))second_wave_sends.fetch_or(std::uint64_t{1}<<i);
      ++sends;return true;
    };
    d.receive=[&]{return ++receives==prepares;};
    auto result=r->submit_tiles({distributed_cycle_op,bytes,dst,DistributedType::u8,DistributedReduction::sum,src},
      [](auto,std::span<std::uint8_t>){return false;},[](auto,std::span<const std::uint8_t>){return false;},
      deadline,[&]{
        const auto concurrent=active.fetch_add(1)+1;
        struct Leave {std::atomic<unsigned>& active;~Leave(){active.fetch_sub(1);}} leave{active};
        auto seen=peak.load();while(seen<concurrent&&!peak.compare_exchange_weak(seen,concurrent)){}
        if(receives==1){
          if(i==1){one.set_value();if(other.wait_until(deadline)!=std::future_status::ready)return false;}
          if(i==3){three.set_value();if(first.wait_until(deadline)!=std::future_status::ready)return false;}
          fenced.fetch_or(std::uint64_t{1}<<i);
        }
        return !fault||i!=1||receives!=2;
      },{},{},{},false,&d);
    if(fault)return result.io!=IoStatus::ok&&result.completed==peer_transfer_limit&&
      (i!=1||result.write_uncertain);
    return result.io==IoStatus::ok&&result.completed==bytes&&!result.write_uncertain&&sends==2&&receives==2&&prepares==2&&
      r->close(deadline)==IoStatus::ok;
  };
  std::vector<std::future<bool>> workers;
  for(std::size_t i=0;i<ranks;++i)workers.push_back(std::async(std::launch::async,rank,i));
  bool ok=true;for(auto& worker:workers)ok=worker.get()&&ok;
  const auto rc=service.get();
  return ok&&peak.load()>=2&&peak.load()<=distributed_cycle_parallelism&&
    (fault?rc!=IoStatus::ok&&!second_wave_sends.load():rc==IoStatus::ok);
}
bool distributed_inplace_cycle(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  constexpr std::size_t ranks=4,bytes=peer_transfer_limit+7;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};
  for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(221+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::array<std::vector<std::uint8_t>,ranks> output,mail;
  std::array<std::atomic<unsigned>,ranks> available{};
  std::array<std::atomic<std::uint64_t>,2> staged{};
  std::array<std::atomic<unsigned>,2> send_count{};
  for(std::size_t i=0;i<ranks;++i){output[i].assign(bytes,static_cast<std::uint8_t>(i+1));mail[i].resize(peer_transfer_limit);}
  const std::uint64_t required=mode==1?5:15;
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,mode!=2||i!=1);
    if(!r)return false;
    const auto dst=(i+1)%ranks,src=(i+ranks-1)%ranks;
    const bool inplace=mode!=1||i%2==0;
    const std::vector<std::uint8_t> input(bytes,static_cast<std::uint8_t>(i+1));
    std::vector<std::uint8_t> scratch(peer_transfer_limit);
    unsigned snapshots=0,prepared=0,sends=0,receives=0,host=0,fences=0;
    std::uint64_t receive_off=0;std::size_t receive_bytes=0;
    DistributedDirectPeer d;d.directory={i+1,peer_bit(dst+1)|peer_bit(src+1)};
    d.routes=direct_rdma|direct_aead;d.cycle_disjoint=!inplace;
    if(inplace&&(mode!=3||i!=1))d.cycle_stage=[&](auto off,auto n){
      if(off!=std::uint64_t(snapshots)*peer_transfer_limit||n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off))return false;
      ++snapshots;
      if(mode==4&&i==1&&off)return false;
      std::copy_n(output[i].begin()+off,n,scratch.begin());
      staged[off/peer_transfer_limit].fetch_or(std::uint64_t{1}<<i);return true;
    };
    d.prepare=[&](auto off,auto n,auto peer,auto routes,PeerTicket& t){
      if(peer!=src+1||routes!=d.routes||off!=std::uint64_t(prepared)*peer_transfer_limit||
         n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off))return false;
      receive_off=off;receive_bytes=n;++prepared;t.port=static_cast<std::uint16_t>(170+i);
      t.token.fill(static_cast<std::uint8_t>(prepared));return true;
    };
    d.send=[&](auto off,auto n,auto peer,const PeerTicket& t){
      if(peer!=dst+1||t.port!=170+dst||t.token[0]!=sends+1||
         off!=std::uint64_t(sends)*peer_transfer_limit||n!=std::min<std::uint64_t>(peer_transfer_limit,bytes-off)||
         staged[off/peer_transfer_limit].load()!=required)return false;
      if(inplace)std::copy_n(scratch.begin(),n,mail[dst].begin());
      else std::copy_n(input.begin()+off,n,mail[dst].begin());
      ++sends;++send_count[off/peer_transfer_limit];available[dst].store(sends);return true;
    };
    d.receive=[&]{
      while(available[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);
      if(available[i].load()!=prepared)return false;
      std::copy_n(mail[i].begin(),receive_bytes,output[i].begin()+receive_off);++receives;return true;
    };
    auto result=r->submit_tiles({distributed_cycle_op,bytes,dst,DistributedType::u8,DistributedReduction::sum,src},
      [&](auto off,std::span<std::uint8_t> b){++host;const auto& in=inplace?output[i]:input;std::copy_n(in.begin()+off,b.size(),b.begin());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::copy(b.begin(),b.end(),output[i].begin()+off);return true;},
      deadline,[&]{++fences;return mode!=5||i!=1||fences!=2;},{},{},{},false,&d);
    const bool prefix=std::all_of(output[i].begin(),output[i].begin()+peer_transfer_limit,[&](auto v){return v==src+1;});
    if(mode==4)return result.io!=IoStatus::ok&&result.completed==peer_transfer_limit&&prefix&&!host&&
      !result.write_uncertain&&std::all_of(output[i].end()-7,output[i].end(),[&](auto v){return v==i+1;});
    if(mode==5)return result.io!=IoStatus::ok&&result.completed==peer_transfer_limit&&prefix&&!host&&(i!=1||result.write_uncertain);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!prefix||
       !std::all_of(output[i].end()-7,output[i].end(),[&](auto v){return v==src+1;}))return false;
    if(mode==2||mode==3){if(!host||snapshots||sends||receives||prepared)return false;}
    else if(host||sends!=2||receives!=2||prepared!=2||snapshots!=(inplace?2u:0u))return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> workers;
  for(std::size_t i=0;i<ranks;++i)workers[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& w:workers)ok=w.get()&&ok;
  const auto rc=service.get();
  return ok&&(mode>=4?rc!=IoStatus::ok:rc==IoStatus::ok)&&
    (mode!=4||send_count[1].load()==0);
}
bool distributed_gpu_reduce_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  constexpr std::size_t ranks=3,bytes=distributed_gpu_reduce_tile+4;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(231+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,mode!=2||i!=1);
    if(!r)return false;
    const float value=i==0?16777216.f:i==1?1.f:-16777216.f;
    std::vector<std::uint8_t> output(bytes);
    const auto raw=std::bit_cast<std::array<std::uint8_t,4>>(value);
    for(std::size_t j=0;j<bytes;j+=4)std::copy(raw.begin(),raw.end(),output.begin()+j);
    std::vector<float> accumulator;
    unsigned starts=0,adds=0,reads=0,host_reads=0,fences=0;
    DistributedGpuReduce gpu;
    if(i==0&&mode!=1){
      gpu.begin=[&](auto off,auto n){
        if(off!=std::uint64_t(starts)*distributed_gpu_reduce_tile)return false;
        ++starts;accumulator.assign(n/4,value);return true;
      };
      gpu.add=[&](std::span<const std::uint8_t> data){
        ++adds;if(mode==3&&starts==2)return false;
        if(data.size()!=accumulator.size()*4)return false;
        for(std::size_t j=0;j<accumulator.size();++j){
          std::array<std::uint8_t,4> b{};std::copy_n(data.begin()+4*j,4,b.begin());
          accumulator[j]+=std::bit_cast<float>(b);
        }return true;
      };
      gpu.read=[&](std::span<std::uint8_t> data){
        ++reads;if(data.size()!=accumulator.size()*4)return false;
        for(std::size_t j=0;j<accumulator.size();++j){
          const auto b=std::bit_cast<std::array<std::uint8_t,4>>(accumulator[j]);std::copy(b.begin(),b.end(),data.begin()+4*j);
        }return true;
      };
    }
    auto result=r->submit_tiles({2,bytes,0,DistributedType::f32,DistributedReduction::sum},
      [&](auto off,std::span<std::uint8_t> b){++host_reads;std::copy_n(output.begin()+off,b.size(),b.begin());return true;},
      [&](auto off,std::span<const std::uint8_t> b){std::copy(b.begin(),b.end(),output.begin()+off);return true;},
      deadline,[&]{++fences;return mode!=4||i!=1||fences!=2;},{},{},{},false,nullptr,&gpu);
    const bool prefix=std::all_of(output.begin(),output.begin()+distributed_gpu_reduce_tile,[](auto v){return v==0;});
    if(mode>=3)return result.io!=IoStatus::ok&&result.completed==distributed_gpu_reduce_tile&&prefix&&
      (mode!=3||!result.write_uncertain)&&(mode!=4||i!=1||result.write_uncertain);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!prefix||
       !std::all_of(output.end()-4,output.end(),[](auto v){return v==0;}))return false;
    if(mode==0){if(i==0?(host_reads||starts!=2||adds!=4||reads!=2):host_reads!=2)return false;}
    else if(!host_reads||starts||adds||reads)return false;
    return r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2);
  const auto x=rank(0),y=a.get(),z=b.get();const auto rc=service.get();
  return x&&y&&z&&(mode>=3?rc!=IoStatus::ok:rc==IoStatus::ok);
}
bool distributed_fp64_root_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode,DistributedReduction reduction=DistributedReduction::sum){
  constexpr std::size_t ranks=3,bytes=distributed_gpu_reduce_tile+8;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(231+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,reduction!=DistributedReduction::sum||mode!=2||i!=1,true,true,reduction==DistributedReduction::sum||mode!=2||i!=1);
    if(!r||(reduction==DistributedReduction::sum?r->supports_fp64_reduce():r->supports_arithmetic())!=(mode!=2))return false;
    const double value=reduction==DistributedReduction::prod?double(i+2):reduction==DistributedReduction::avg?double(i+1):i==0?0x1p40:i==1?1.0:-0x1p40;
    const double expected=reduction==DistributedReduction::prod?24.0:reduction==DistributedReduction::avg?2.0:1.0;
    std::vector<double> out(bytes/8,value),acc;
    unsigned starts=0,adds=0,reads=0,host=0;
    DistributedGpuReduce gpu;
    if(i==0&&mode!=1){
      gpu.begin=[&](auto off,auto n){if(off!=std::uint64_t(starts)*distributed_gpu_reduce_tile||n%8)return false;++starts;acc.assign(n/8,value);return true;};
      gpu.add=[&](std::span<const std::uint8_t> b){++adds;if(b.size()!=acc.size()*8)return false;for(std::size_t j=0;j<acc.size();++j){double x;std::memcpy(&x,b.data()+8*j,8);if(reduction==DistributedReduction::prod)acc[j]*=x;else acc[j]+=x;}return true;};
      gpu.read=[&](std::span<std::uint8_t> b){++reads;if(b.size()!=acc.size()*8)return false;if(reduction==DistributedReduction::avg)for(auto& x:acc)x/=ranks;std::memcpy(b.data(),acc.data(),b.size());return true;};
    }
    auto result=r->submit_tiles({2,bytes,0,DistributedType::f64,reduction},
      [&](auto off,std::span<std::uint8_t> b){++host;std::memcpy(b.data(),out.data()+off/8,b.size());return true;},
      [&](auto off,std::span<const std::uint8_t> b){std::memcpy(out.data()+off/8,b.data(),b.size());return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,&gpu);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!std::all_of(out.begin(),out.end(),[&](double x){return x==expected;}))return false;
    if(i==0){if(mode==0?(host||starts!=2||adds!=4||reads!=2):(!host||starts||adds||reads))return false;}
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;return ok&&service.get()==IoStatus::ok;
}
bool distributed_fp8_gpu_roundtrip(const TlsConfig& client,const TlsConfig& server,bool e5,bool legacy,bool offer){
  constexpr std::size_t ranks=3,cap=distributed_fp8_reduce_tile,bytes=cap+1;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(171+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  // 32+1-32: both FP8 formats lose 1 if rounded at each addition.
  const std::array<std::uint8_t,3> raw=e5?std::array<std::uint8_t,3>{0x50,0x3c,0xd0}:std::array<std::uint8_t,3>{0x60,0x38,0xe0};
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,!legacy||i!=1);
    if(!r||r->supports_fp8_reduce()==legacy)return false;
    std::vector<std::uint8_t> data(bytes,raw[i]);
    unsigned starts=0,adds=0,reads=0,host=0;std::size_t size=0;float acc=0;
    DistributedGpuReduce gpu;
    if(i==0&&offer){
      gpu.begin=[&](auto off,auto n){if(off!=std::uint64_t(starts)*cap||n>cap)return false;++starts;size=n;acc=32.f;return true;};
      gpu.add=[&](std::span<const std::uint8_t> b){
        if(b.size()!=size||!std::all_of(b.begin(),b.end(),[&](auto v){return v==raw[(adds%2)+1];}))return false;
        acc+=(adds++%2)==0?1.f:-32.f;return true;
      };
      gpu.read=[&](std::span<std::uint8_t> b){if(b.size()!=size||acc!=1.f)return false;++reads;std::fill(b.begin(),b.end(),raw[1]);return true;};
    }
    auto result=r->submit_tiles({2,bytes,0,e5?DistributedType::e5m2:DistributedType::e4m3,DistributedReduction::sum},
      [&](auto off,std::span<std::uint8_t> b){++host;std::copy_n(data.begin()+off,b.size(),b.begin());return true;},
      [&](auto off,std::span<const std::uint8_t> b){std::copy(b.begin(),b.end(),data.begin()+off);return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,&gpu);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!std::all_of(data.begin(),data.end(),[&](auto v){return v==raw[1];}))return false;
    if(i==0){if(legacy||!offer){if(starts||adds||reads||!host)return false;}else if(starts!=2||adds!=4||reads!=2||host)return false;}
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;return ok&&service.get()==IoStatus::ok;
}
bool distributed_narrow_reduce_roundtrip(const TlsConfig& client,const TlsConfig& server,bool bf16,bool legacy){
  constexpr std::size_t ranks=3,bytes=distributed_gpu_reduce_tile+2;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(161+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  // 2048 + 1 - 2048 (FP16), 256 + 1 - 256 (BF16): round-once is 1,
  // rounding after each 16-bit addition would produce zero.
  const std::array<std::uint16_t,3> raw=bf16?std::array<std::uint16_t,3>{0x4380,0x3f80,0xc380}:std::array<std::uint16_t,3>{0x6800,0x3c00,0xe800};
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,!legacy||i!=1);
    if(!r)return false;
    std::vector<std::uint8_t> data(bytes);for(std::size_t j=0;j<bytes;j+=2){data[j]=static_cast<std::uint8_t>(raw[i]);data[j+1]=static_cast<std::uint8_t>(raw[i]>>8);}
    const auto type=bf16?DistributedType::bf16:DistributedType::f16;
    unsigned starts=0,adds=0,reads=0,host=0;std::size_t size=0;float acc=0;
    DistributedGpuReduce gpu;
    if(i==0){
      gpu.begin=[&](auto off,auto n){if(off!=std::uint64_t(starts)*distributed_gpu_reduce_tile)return false;++starts;size=n;acc=bf16?256.f:2048.f;return true;};
      gpu.add=[&](std::span<const std::uint8_t> b){
        if(b.size()!=size)return false;
        const auto expected=raw[(adds%2)+1];for(std::size_t j=0;j<b.size();j+=2)if((b[j]|(unsigned(b[j+1])<<8))!=expected)return false;
        acc+=(adds++%2)==0?1.f:-(bf16?256.f:2048.f);return true;
      };
      gpu.read=[&](std::span<std::uint8_t> b){if(b.size()!=size||acc!=1.f)return false;++reads;for(std::size_t j=0;j<b.size();j+=2){b[j]=static_cast<std::uint8_t>(raw[1]);b[j+1]=static_cast<std::uint8_t>(raw[1]>>8);}return true;};
    }
    auto result=r->submit_tiles({2,bytes,0,type,DistributedReduction::sum},
      [&](auto off,std::span<std::uint8_t> b){++host;std::copy_n(data.begin()+off,b.size(),b.begin());return true;},
      [&](auto off,std::span<const std::uint8_t> b){std::copy(b.begin(),b.end(),data.begin()+off);return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,&gpu);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain)return false;
    for(std::size_t j=0;j<bytes;j+=2)if((data[j]|(unsigned(data[j+1])<<8))!=raw[1])return false;
    if(i==0){if(legacy?(starts||adds||reads||!host):(starts!=2||adds!=4||reads!=2||host))return false;}
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;return ok&&service.get()==IoStatus::ok;
}
bool distributed_narrow_partial_roundtrip(const TlsConfig& client,const TlsConfig& server,bool bf16,bool tree,unsigned mode,bool fp8=false,DistributedReduction reduction=DistributedReduction::sum){
  const bool extra=reduction!=DistributedReduction::sum;
  constexpr std::size_t ranks=4;
  const std::size_t cap=fp8?distributed_fp8_partial_tile:distributed_narrow_partial_tile,width=fp8?1:2,scale=4/width;
  const std::size_t bytes=mode==1?width:mode==2?64:tree?cap+width:ranks*cap+2*width;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(121+i));
  const auto deadline=std::chrono::steady_clock::now()+20s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,15s);});
  const auto type=fp8?(bf16?DistributedType::e5m2:DistributedType::e4m3):(bf16?DistributedType::bf16:DistributedType::f16);
  const auto large=fp8?32.f:bf16?256.f:2048.f;
  const std::array<float,ranks> value=extra?std::array<float,ranks>{1,2,3,4}:std::array<float,ranks>{large,1.f,-large,1.f};
  const std::array<std::uint16_t,ranks> raw=extra?(fp8?(bf16?std::array<std::uint16_t,ranks>{0x3c,0x40,0x42,0x44}:std::array<std::uint16_t,ranks>{0x38,0x40,0x44,0x48}):bf16?std::array<std::uint16_t,ranks>{0x3f80,0x4000,0x4040,0x4080}:std::array<std::uint16_t,ranks>{0x3c00,0x4000,0x4200,0x4400}):fp8?(bf16?std::array<std::uint16_t,ranks>{0x50,0x3c,0xd0,0x3c}:std::array<std::uint16_t,ranks>{0x60,0x38,0xe0,0x38}):bf16?std::array<std::uint16_t,ranks>{0x4380,0x3f80,0xc380,0x3f80}:std::array<std::uint16_t,ranks>{0x6800,0x3c00,0xe800,0x3c00};
  const std::uint16_t expected=extra?(reduction==DistributedReduction::max?raw[3]:reduction==DistributedReduction::min?raw[0]:reduction==DistributedReduction::prod?(fp8?(bf16?0x4e:0x5c):bf16?0x41c0:0x4e00):(fp8?(bf16?0x41:0x42):bf16?0x4020:0x4100)):(fp8?0x40:0x4000);
  const float expected_value=extra?(reduction==DistributedReduction::max?4.f:reduction==DistributedReduction::min?1.f:reduction==DistributedReduction::prod?24.f:2.5f):2.f;
  auto combine=[&](float x,float y){return reduction==DistributedReduction::max?std::max(x,y):reduction==DistributedReduction::min?std::min(x,y):reduction==DistributedReduction::prod?x*y:x+y;};
  std::array<std::vector<std::uint8_t>,ranks> mail;
  for(auto& m:mail)m.resize(scale*cap);
  std::array<std::atomic<unsigned>,ranks> ready{};
  auto rank=[&](std::size_t i){
    IoStatus io;
    auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,extra||fp8||mode!=2||i!=1,true,true,extra||!fp8||mode!=2||i!=1,true,true,true,true,true,true,true,true,!extra||mode!=2||i!=1);
    if(!r||(fp8&&!extra&&r->supports_fp8_partial()!=(mode!=2))||(extra&&r->supports_float_topology()!=(mode!=2)))return false;
    std::vector<std::uint8_t> data(bytes),separate(bytes);
    for(std::size_t j=0;j<bytes;j+=width){data[j]=static_cast<std::uint8_t>(raw[i]);if(width==2)data[j+1]=static_cast<std::uint8_t>(raw[i]>>8);}
    auto& output=mode==0?separate:data;
    std::vector<float> acc,alternate;
    unsigned prepared=0,host=0,partial_sends=0,partial_recvs=0,commits=0;
    std::size_t pending_bytes=0;std::uint64_t pending_off=0;bool pending_partial=false;
    DistributedDirectScatter d;
    const auto neighbors=tree?(i?peer_bit(1):peer_bit(2)|peer_bit(3)|peer_bit(4)):
      peer_bit((i+1)%ranks+1)|peer_bit((i+ranks-1)%ranks+1);
    d.directory={i+1,neighbors};d.routes=direct_rdma;d.tree_enabled=tree;
    auto allowed=[&](auto peer){return (neighbors&peer_bit(peer))!=0;};
    auto send=[&](const void* src,std::size_t len,std::uint64_t peer,const PeerTicket& t){
      if(!allowed(peer)||t.port!=290+peer||len>scale*cap)return false;
      std::memcpy(mail[peer-1].data(),src,len);ready[peer-1].fetch_add(1);return true;
    };
    auto prepare=[&](std::size_t len,std::uint64_t peer,unsigned routes,PeerTicket& t,bool wide){
      if(!allowed(peer)||routes!=d.routes||!len||len>cap||len%width)return false;
      pending_bytes=len;pending_partial=wide;++prepared;
      t.port=static_cast<std::uint16_t>(291+i);t.token.fill(1);return true;
    };
    auto wait=[&]{while(ready[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);return ready[i].load()==prepared;};
    d.local=[&](auto off,auto len,bool first){
      if(!first||off+len>bytes||len%width)return false;
      for(std::size_t j=off;j<off+len;j+=width)if((data[j]|(width==2?(unsigned(data[j+1])<<8):0u))!=raw[i])return false;
      acc.assign(len/width,value[i]);return true;
    };
    d.send=[](auto,auto,auto,const PeerTicket&){return false;};
    d.prepare=[](auto,auto,auto,PeerTicket&){return false;};
    d.receive=[](auto,bool){return false;};
    d.partial_prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){return prepare(len,peer,routes,t,true);};
    d.ring_send=[&](auto len,auto peer,const PeerTicket& t){
      if(acc.size()*width!=len)return false;
      ++partial_sends;return send(acc.data(),scale*len,peer,t);
    };
    d.ring_receive=[&](auto off,auto len){
      if(!pending_partial||pending_bytes!=len||!wait()||off+len>bytes)return false;
      alternate.resize(len/width);std::memcpy(alternate.data(),mail[i].data(),scale*len);
      for(auto& x:alternate)x=combine(x,value[i]);++partial_recvs;return true;
    };
    d.ring_advance=[&](auto len){if(alternate.size()*width!=len)return false;acc.swap(alternate);alternate.clear();return true;};
    d.partial_receive=[&](auto len){
      if(!pending_partial||pending_bytes!=len||!wait()||acc.size()*width!=len)return false;
      for(std::size_t j=0;j<acc.size();++j){float x;std::memcpy(&x,mail[i].data()+4*j,4);acc[j]=combine(acc[j],x);}
      ++partial_recvs;return true;
    };
    d.commit=[&](auto off,auto len){
      if(acc.size()*width!=len||off+len>bytes)return false;
      for(auto x:acc)if((reduction==DistributedReduction::avg?x/ranks:x)!=expected_value)return false;
      for(std::size_t j=off;j<off+len;j+=width){output[j]=static_cast<std::uint8_t>(expected);if(width==2)output[j+1]=static_cast<std::uint8_t>(expected>>8);}++commits;return true;
    };
    d.reduced_send=[&](auto off,auto len,auto peer,const PeerTicket& t){return off+len<=bytes&&send(output.data()+off,len,peer,t);};
    d.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& t){pending_off=off;return off+len<=bytes&&prepare(len,peer,routes,t,false);};
    d.gather_receive=[&]{if(pending_partial||!wait())return false;std::memcpy(output.data()+pending_off,mail[i].data(),pending_bytes);return true;};
    auto result=r->submit_tiles({2,bytes,0,type,reduction},
      [&](auto off,std::span<std::uint8_t> b){++host;std::memcpy(b.data(),data.data()+off,b.size());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::memcpy(output.data()+off,b.data(),b.size());return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,nullptr,&d);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||
       !([&]{for(std::size_t j=0;j<bytes;j+=width)if((output[j]|(width==2?(unsigned(output[j+1])<<8):0u))!=expected)return false;return true;})())return false;
    if(mode==2){if(!host||partial_sends||partial_recvs||commits)return false;}
    else if(host||(!partial_sends&&!partial_recvs)||(tree&&commits!=(i?0u:static_cast<unsigned>((bytes+cap-1)/cap))))return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;return ok&&service.get()==IoStatus::ok;
}
bool distributed_integer_topology_roundtrip(const TlsConfig& client,const TlsConfig& server,bool tree,unsigned mode,DistributedReduction reduction,bool signed_type=false){
  const bool wide=reduction==DistributedReduction::avg;
  using Limbs=std::array<std::uint64_t,2>;
  constexpr std::size_t ranks=4;
  const std::size_t width=8,cap=wide?65536*width:distributed_gpu_reduce_tile,scale=wide?2:1;
  const std::size_t bytes=mode==1?width:mode==2?64:tree?cap+width:ranks*cap+2*width;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(121+i));
  const auto deadline=std::chrono::steady_clock::now()+20s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,15s);});
  const auto type=signed_type?DistributedType::i64:DistributedType::u64;
  constexpr auto max=std::numeric_limits<std::uint64_t>::max();
  const std::array<std::uint64_t,ranks> raw=wide?(signed_type?std::array<std::uint64_t,ranks>{max,max-1,max-1,max-1}:std::array<std::uint64_t,ranks>{max,max,max,max}):std::array<std::uint64_t,ranks>{max,2,3,4};
  const auto expected=wide?max:reduction==DistributedReduction::sum?8:reduction==DistributedReduction::prod?max-23:reduction==DistributedReduction::max?(signed_type?4:max):(signed_type?max:2);
  auto combine=[&](Limbs a,Limbs b){if(wide){auto lo=a[0]+b[0];return Limbs{lo,a[1]+b[1]+(lo<a[0])};}
    const auto sign=signed_type?(std::uint64_t{1}<<63):0;
    return Limbs{reduction==DistributedReduction::sum?a[0]+b[0]:reduction==DistributedReduction::prod?a[0]*b[0]:reduction==DistributedReduction::max?((a[0]^sign)<(b[0]^sign)?b[0]:a[0]):((a[0]^sign)>(b[0]^sign)?b[0]:a[0]),0};};
  auto value=[&](std::size_t i){return Limbs{raw[i],wide&&signed_type&&(raw[i]>>63)?max:0};};
  auto finish=[&](Limbs a){if(!wide)return a[0];auto lo=a[0],hi=a[1];bool neg=signed_type&&(hi>>63);if(neg){lo=~lo+1;hi=~hi+(lo==0);}auto upper=(hi<<32)|(lo>>32),lower=((upper%ranks)<<32)|(lo&0xffffffffu);auto q=((upper/ranks)<<32)|(lower/ranks);return neg?0-q:q;};
  std::array<std::vector<std::uint8_t>,ranks> mail;
  for(auto& m:mail)m.resize(scale*cap);
  std::array<std::atomic<unsigned>,ranks> ready{};
  auto rank=[&](std::size_t i){
    IoStatus io;
    auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,mode!=2||i!=1);
    if(!r||r->supports_integer_topology()!=(mode!=2))return false;
    std::vector<std::uint8_t> data(bytes),separate(bytes);
    for(std::size_t j=0;j<bytes;j+=width)std::memcpy(data.data()+j,&raw[i],8);
    auto& output=mode==0?separate:data;
    std::vector<Limbs> acc,alternate;
    unsigned prepared=0,host=0,partial_sends=0,partial_recvs=0,commits=0;
    std::size_t pending_bytes=0;std::uint64_t pending_off=0;bool pending_partial=false;
    DistributedDirectScatter d;
    const auto neighbors=tree?(i?peer_bit(1):peer_bit(2)|peer_bit(3)|peer_bit(4)):
      peer_bit((i+1)%ranks+1)|peer_bit((i+ranks-1)%ranks+1);
    d.directory={i+1,neighbors};d.routes=direct_rdma;d.tree_enabled=tree;
    auto allowed=[&](auto peer){return (neighbors&peer_bit(peer))!=0;};
    auto send=[&](const void* src,std::size_t len,std::uint64_t peer,const PeerTicket& t){
      if(!allowed(peer)||t.port!=290+peer||len>scale*cap)return false;
      std::memcpy(mail[peer-1].data(),src,len);ready[peer-1].fetch_add(1);return true;
    };
    auto prepare=[&](std::size_t len,std::uint64_t peer,unsigned routes,PeerTicket& t,bool wide){
      if(!allowed(peer)||routes!=d.routes||!len||len>cap||len%width)return false;
      pending_bytes=len;pending_partial=wide;++prepared;
      t.port=static_cast<std::uint16_t>(291+i);t.token.fill(1);return true;
    };
    auto wait=[&]{while(ready[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);return ready[i].load()==prepared;};
    d.local=[&](auto off,auto len,bool first){
      if(!first||off+len>bytes||len%width)return false;
      for(std::size_t j=off;j<off+len;j+=width){std::uint64_t v;std::memcpy(&v,data.data()+j,8);if(v!=raw[i])return false;}
      acc.assign(len/width,value(i));return true;
    };
    d.send=[](auto,auto,auto,const PeerTicket&){return false;};
    d.prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){return !wide&&prepare(len,peer,routes,t,false);};
    d.receive=[&](auto len,bool first){if(wide||first||pending_bytes!=len||!wait()||acc.size()*width!=len)return false;for(std::size_t j=0;j<acc.size();++j){Limbs x{};std::memcpy(x.data(),mail[i].data()+8*j,8);acc[j]=combine(acc[j],x);}++partial_recvs;return true;};
    d.partial_prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){return prepare(len,peer,routes,t,true);};
    d.ring_send=[&](auto len,auto peer,const PeerTicket& t){
      if(acc.size()*width!=len)return false;
      ++partial_sends;if(wide)return send(acc.data(),scale*len,peer,t);std::vector<std::uint64_t> compact;for(auto x:acc)compact.push_back(x[0]);return send(compact.data(),len,peer,t);
    };
    d.ring_receive=[&](auto off,auto len){
      if(pending_partial!=wide||pending_bytes!=len||!wait()||off+len>bytes)return false;
      alternate.assign(len/width,Limbs{});for(std::size_t j=0;j<alternate.size();++j){std::memcpy(alternate[j].data(),mail[i].data()+scale*width*j,scale*width);alternate[j]=combine(alternate[j],value(i));}++partial_recvs;return true;
    };
    d.ring_advance=[&](auto len){if(alternate.size()*width!=len)return false;acc.swap(alternate);alternate.clear();return true;};
    d.partial_receive=[&](auto len){
      if(!pending_partial||pending_bytes!=len||!wait()||acc.size()*width!=len)return false;
      for(std::size_t j=0;j<acc.size();++j){Limbs x{};std::memcpy(x.data(),mail[i].data()+16*j,16);acc[j]=combine(acc[j],x);}
      ++partial_recvs;return true;
    };
    d.commit=[&](auto off,auto len){
      if(acc.size()*width!=len||off+len>bytes)return false;
      for(auto x:acc)if(finish(x)!=expected)return false;
      for(std::size_t j=off;j<off+len;j+=width)std::memcpy(output.data()+j,&expected,8);++commits;return true;
    };
    d.reduced_send=[&](auto off,auto len,auto peer,const PeerTicket& t){return off+len<=bytes&&send(output.data()+off,len,peer,t);};
    d.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& t){pending_off=off;return off+len<=bytes&&prepare(len,peer,routes,t,false);};
    d.gather_receive=[&]{if(pending_partial||!wait())return false;std::memcpy(output.data()+pending_off,mail[i].data(),pending_bytes);return true;};
    auto result=r->submit_tiles({2,bytes,0,type,reduction},
      [&](auto off,std::span<std::uint8_t> b){++host;std::memcpy(b.data(),data.data()+off,b.size());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::memcpy(output.data()+off,b.data(),b.size());return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,nullptr,&d);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||
       !([&]{for(std::size_t j=0;j<bytes;j+=width){std::uint64_t v;std::memcpy(&v,output.data()+j,8);if(v!=expected)return false;}return true;})())return false;
    if(mode==2){if(!host||partial_sends||partial_recvs||commits)return false;}
    else if(host||(!partial_sends&&!partial_recvs)||(tree&&commits!=(i?0u:static_cast<unsigned>((bytes+cap-1)/cap))))return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;return ok&&service.get()==IoStatus::ok;
}
bool distributed_narrow_direct_roundtrip(const TlsConfig& client,const TlsConfig& server,bool bf16,bool scatter_op,unsigned mode,bool fp8=false,bool fp64=false,DistributedReduction reduction=DistributedReduction::sum,bool narrow_extrema=false,bool narrow_arithmetic=false,DistributedType integer_type=DistributedType::legacy){
  const bool integer=integer_type!=DistributedType::legacy;
  const bool integer_average=integer&&reduction==DistributedReduction::avg;
  const bool narrow_case=narrow_extrema||narrow_arithmetic;
  constexpr std::size_t ranks=3;
  const std::size_t width=integer?distributed_width(integer_type,2):fp64?8:reduction!=DistributedReduction::sum&&!narrow_case?4:fp8?1:2;
  const std::size_t cap=integer_average?128*1024*width:fp8?distributed_fp8_reduce_tile:distributed_gpu_reduce_tile;
  const std::size_t bytes=mode==4?width:scatter_op?cap+width:ranks*cap+2*width;
  const bool extrema=reduction!=DistributedReduction::sum;
  const auto expected=reduction==DistributedReduction::max?0:reduction==DistributedReduction::min?2:1;
  const auto type=integer?integer_type:fp64?DistributedType::f64:extrema&&!narrow_case?DistributedType::f32:fp8?(bf16?DistributedType::e5m2:DistributedType::e4m3):(bf16?DistributedType::bf16:DistributedType::f16);
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(141+i));
  const auto deadline=std::chrono::steady_clock::now()+20s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,15s);});
  const auto mask=std::numeric_limits<std::uint64_t>::max()>>(64-8*width);
  const auto sign=integer&&(static_cast<unsigned>(integer_type)&1u)?std::uint64_t{1}<<(8*width-1):0;
  const std::array<std::uint64_t,3> raw=integer_average?(sign?std::array<std::uint64_t,3>{mask,mask-1,mask-1}:std::array<std::uint64_t,3>{mask,mask,mask}):integer?std::array<std::uint64_t,3>{mask,2,3}:narrow_arithmetic?(fp8?(bf16?std::array<std::uint64_t,3>{0x40,0x42,0x44}:std::array<std::uint64_t,3>{0x40,0x44,0x48}):bf16?std::array<std::uint64_t,3>{0x4000,0x4040,0x4080}:std::array<std::uint64_t,3>{0x4000,0x4200,0x4400}):fp64?std::array<std::uint64_t,3>{std::bit_cast<std::uint64_t>(0x1p40),std::bit_cast<std::uint64_t>(1.0),std::bit_cast<std::uint64_t>(-0x1p40)}:extrema&&!narrow_extrema?std::array<std::uint64_t,3>{std::bit_cast<std::uint32_t>(32.f),std::bit_cast<std::uint32_t>(1.f),std::bit_cast<std::uint32_t>(-32.f)}:fp8?(bf16?std::array<std::uint64_t,3>{0x50,0x3c,0xd0}:std::array<std::uint64_t,3>{0x60,0x38,0xe0}):bf16?std::array<std::uint64_t,3>{0x4380,0x3f80,0xc380}:std::array<std::uint64_t,3>{0x6800,0x3c00,0xe800};
  const std::array<double,3> values=narrow_arithmetic?std::array<double,3>{2,3,4}:fp64?std::array<double,3>{0x1p40,1.0,-0x1p40}:(fp8||(extrema&&!narrow_extrema))?std::array<double,3>{32,1,-32}:bf16?std::array<double,3>{256,1,-256}:std::array<double,3>{2048,1,-2048};
  const std::uint64_t expected_raw=integer_average?mask:integer?(reduction==DistributedReduction::sum?4u:reduction==DistributedReduction::prod?mask-5:reduction==DistributedReduction::max?(sign?3:mask):(sign?mask:2)):narrow_arithmetic&&reduction==DistributedReduction::prod?(fp8?(bf16?0x4e:0x5c):bf16?0x41c0:0x4e00):raw[expected];
  const double expected_value=narrow_arithmetic?(reduction==DistributedReduction::prod?24.0:3.0):extrema?values[expected]:1.0;
  std::array<std::vector<std::uint8_t>,ranks> mail;
  for(auto& b:mail)b.resize(cap);
  std::array<std::atomic<unsigned>,ranks> available{};
  auto rank=[&](std::size_t i){
    IoStatus io;
    auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,!integer&&!fp8&&!fp64&&!extrema?(mode!=2||i!=1):true,true,true,!fp8||narrow_case||mode!=2||i!=1,true,!fp64||extrema||mode!=2||i!=1,!extrema||integer||narrow_case||mode!=2||i!=1,!narrow_extrema||mode!=2||i!=1,true,!narrow_arithmetic||mode!=2||i!=1,!integer||integer_average||mode!=2||i!=1,!integer_average||mode!=2||i!=1);
    if(!r||(fp8&&!narrow_case&&r->supports_fp8_direct()!=(mode!=2))||(fp64&&!extrema&&r->supports_fp64_reduce()!=(mode!=2))||(extrema&&!integer&&!narrow_case&&r->supports_extrema()!=(mode!=2))||(narrow_extrema&&r->supports_narrow_extrema()!=(mode!=2))||(narrow_arithmetic&&r->supports_narrow_arithmetic()!=(mode!=2))||(integer&&!integer_average&&r->supports_integer_reduce()!=(mode!=2))||(integer_average&&r->supports_integer_average()!=(mode!=2)))return false;
    std::vector<std::uint8_t> data(scatter_op?bytes*ranks:bytes),separate(bytes);
    for(std::size_t j=0;j<data.size();j+=width){for(std::size_t k=0;k<width;++k)data[j+k]=static_cast<std::uint8_t>(raw[i]>>(8*k));}
    auto output=mode==1?std::span(separate):std::span(data).subspan(scatter_op?i*bytes:0,bytes);
    std::vector<double> acc;std::uint64_t integer_acc=0,integer_hi=0;
    unsigned next=0,prepared=0,host=0,commits=0,sends=0;
    std::uint64_t recv_off=0;std::size_t recv_len=0;
    DistributedDirectScatter d;d.directory={i+1,std::uint64_t{7}&~peer_bit(i+1)};d.routes=direct_rdma;
    if(mode==3&&i==1)d.directory.allowed=peer_bit(1);
    auto accumulate=[&](std::span<const std::uint8_t> b,bool first){
      if(first!=(next==0)||next>=ranks||b.empty()||b.size()%width)return false;
      for(std::size_t j=0;j<b.size();j+=width)for(std::size_t k=0;k<width;++k)if(b[j+k]!=static_cast<std::uint8_t>(raw[next]>>(8*k)))return false;
      if(first)acc.assign(b.size()/width,values[next]);
      else{if(acc.size()*width!=b.size())return false;for(auto& x:acc){if(reduction==DistributedReduction::max)x=std::max(x,values[next]);else if(reduction==DistributedReduction::min)x=std::min(x,values[next]);else if(reduction==DistributedReduction::prod)x*=values[next];else x+=values[next];}}
      if(integer_average){auto v=raw[next];auto hi=sign?~std::uint64_t{0}:0;if(sign&&width<8)v|=~mask;if(first){integer_acc=v;integer_hi=hi;}else{auto before=integer_acc;integer_acc+=v;integer_hi+=hi+(integer_acc<before);}}else if(integer){auto v=raw[next];if(first)integer_acc=v;else if(reduction==DistributedReduction::sum)integer_acc=(integer_acc+v)&mask;else if(reduction==DistributedReduction::prod)integer_acc=(integer_acc*v)&mask;else if(reduction==DistributedReduction::max?(integer_acc^sign)<(v^sign):(integer_acc^sign)>(v^sign))integer_acc=v;}
      ++next;return true;
    };
    d.local=[&](auto off,auto len,bool first){return next==i&&off<=data.size()&&len<=data.size()-off&&accumulate(std::span(data).subspan(off,len),first);};
    auto send=[&](std::span<const std::uint8_t> b,std::uint64_t peer,const PeerTicket& t){
      if(peer<1||peer>ranks||peer==i+1||t.port!=260+peer||b.size()>cap)return false;
      std::memcpy(mail[peer-1].data(),b.data(),b.size());++sends;available[peer-1].fetch_add(1);return true;
    };
    d.send=[&](auto off,auto len,auto peer,const PeerTicket& t){return off<=data.size()&&len<=data.size()-off&&send(std::span(data).subspan(off,len),peer,t);};
    auto prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){
      if(!len||len>cap||peer==i+1||routes!=d.routes)return false;
      recv_len=len;++prepared;t.port=static_cast<std::uint16_t>(261+i);t.token.fill(1);return true;
    };
    d.prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){return peer==next+1&&prepare(len,peer,routes,t);};
    auto wait=[&]{while(available[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);return available[i].load()==prepared;};
    d.receive=[&](auto len,bool first){return len==recv_len&&wait()&&!(mode==5&&i==1&&commits==1)&&accumulate(std::span(mail[i]).first(len),first);};
    d.commit=[&](auto off,auto len){
      if(next!=ranks||acc.size()*width!=len||off>output.size()||len>output.size()-off)return false;
      if(integer_average){auto lo=integer_acc,hi=integer_hi;const bool neg=sign&&(hi>>63);if(neg){lo=~lo+1;hi=~hi+(lo==0);}const auto upper=(hi<<32)|(lo>>32),lower=((upper%ranks)<<32)|(lo&0xffffffffu);auto q=((upper/ranks)<<32)|(lower/ranks);if(((neg?0-q:q)&mask)!=expected_raw)return false;}else if(integer){if(integer_acc!=expected_raw)return false;}else for(auto x:acc)if((reduction==DistributedReduction::avg?x/ranks:x)!=expected_value)return false;
      for(std::size_t j=0;j<len;j+=width){for(std::size_t k=0;k<width;++k)output[off+j+k]=static_cast<std::uint8_t>(expected_raw>>(8*k));}
      ++commits;next=0;return true;
    };
    d.reduced_send=[&](auto off,auto len,auto peer,const PeerTicket& t){return off<=output.size()&&len<=output.size()-off&&send(output.subspan(off,len),peer,t);};
    d.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& t){recv_off=off;return off<=output.size()&&len<=output.size()-off&&prepare(len,peer,routes,t);};
    d.gather_receive=[&]{if(!wait())return false;std::memcpy(output.data()+recv_off,mail[i].data(),recv_len);return true;};
    auto result=r->submit_tiles({scatter_op?3u:2u,bytes,0,type,reduction},
      [&](auto off,std::span<std::uint8_t> b){++host;std::memcpy(b.data(),data.data()+off,b.size());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::memcpy(output.data()+off,b.data(),b.size());return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,nullptr,&d);
    auto correct=[&](std::size_t len){for(std::size_t j=0;j<len;j+=width)for(std::size_t k=0;k<width;++k)if(output[j+k]!=static_cast<std::uint8_t>(expected_raw>>(8*k)))return false;return true;};
    if(mode==5)return result.io!=IoStatus::ok&&result.completed==(scatter_op?cap:ranks*cap)&&correct(result.completed)&&!host&&!result.write_uncertain;
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!correct(bytes))return false;
    if(mode==2||mode==3){if(!host||sends||commits||prepared)return false;}
    else if(host||(!sends&&mode!=4)||(!commits&&mode!=4))return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;const auto rc=service.get();return ok&&(mode==5?rc!=IoStatus::ok:rc==IoStatus::ok);
}
bool distributed_direct_scatter_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  constexpr std::size_t bytes=distributed_gpu_reduce_tile+4;
  const std::size_t ranks=mode>=7?4:3;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::vector<DistributedTicket> tickets(ranks);for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(241+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  auto val=[](std::size_t src,std::size_t dst){return src==0?16777216.f:src==1?1.f:src==2?-16777216.f+static_cast<float>(2*dst):4.f;};
  std::array<std::atomic<float>,4> mail{};
  std::array<std::atomic<unsigned>,4> ready{};
  std::promise<void> left,right;
  auto left_ready=left.get_future().share(),right_ready=right.get_future().share();
  std::array<std::atomic<unsigned>,2> contributions{};
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,mode!=2||i!=1,mode!=6||i!=1);
    if(!r)return false;
    std::vector<std::uint8_t> data(bytes*ranks);
    for(std::size_t dst=0;dst<ranks;++dst){
      const auto v=std::bit_cast<std::array<std::uint8_t,4>>(val(i,dst));
      for(std::size_t off=0;off<bytes;off+=4)std::copy(v.begin(),v.end(),data.begin()+dst*bytes+off);
    }
    auto output=std::span(data).subspan(i*bytes,bytes); // exact own-shard alias
    float acc=0;unsigned tile=0,next=0,prepared=0,received=0,sent=0,host=0,fences=0;
    DistributedDirectScatter d;d.directory={i+1,((std::uint64_t{1}<<ranks)-1)&~peer_bit(i+1)};d.routes=direct_rdma;
    unsigned probes=0,resets=0,reused=0;bool reuse=false;
    if(mode>=7&&!(mode==9&&i==3))d.routes|=direct_reuse|direct_rdma_reuse;
    auto expected_reuse=[&](std::size_t peer){return mode>=7&&!(mode==9&&(i==3||peer==3));};
    d.probe=[&](auto peer,bool outgoing){++probes;if(!expected_reuse(peer-1)||peer==i+1)return -1;return mode==7&&outgoing?0:1;};
    d.reset=[&](auto peer,bool){++resets;return mode==7&&expected_reuse(peer-1)&&peer!=i+1;};
    d.select_reuse=[&](bool enabled){reuse=enabled;if(enabled)++reused;};
    if(mode==1&&i==1)d.directory.allowed=peer_bit(1);
    auto accumulate=[&](float v,bool first){
      if(first!=(next==0)||next>=ranks)return false;
      acc=first?v:acc+v;++next;++contributions[tile];return true;
    };
    d.local=[&](auto off,auto len,bool first){
      if(next!=i||off!=i*bytes+tile*distributed_gpu_reduce_tile||len!=std::min<std::size_t>(distributed_gpu_reduce_tile,bytes-tile*distributed_gpu_reduce_tile))return false;
      return accumulate(val(i,i),first);
    };
    d.send=[&](auto off,auto len,auto peer,const PeerTicket& t){
      const auto dst=static_cast<std::size_t>(peer-1);
      if(dst>=ranks||dst==i||off!=dst*bytes+tile*distributed_gpu_reduce_tile||t.port!=180+dst||len!=std::min<std::size_t>(distributed_gpu_reduce_tile,bytes-tile*distributed_gpu_reduce_tile))return false;
      if(reuse!=expected_reuse(dst))return false;
      if(mode>=7&&!tile){
        if(i==0&&dst==3){left.set_value();if(right_ready.wait_until(deadline)!=std::future_status::ready)return false;}
        if(i==1&&dst==2){right.set_value();if(left_ready.wait_until(deadline)!=std::future_status::ready)return false;}
      }
      float v;std::memcpy(&v,data.data()+off,4);mail[dst].store(v);ready[dst].fetch_add(1);++sent;return true;
    };
    d.prepare=[&](auto,auto peer,auto routes,PeerTicket& t){
      if(peer!=next+1||peer==i+1||reuse!=expected_reuse(peer-1)||routes!=(direct_rdma|(reuse?(direct_reuse|direct_rdma_reuse):0u)))return false;
      ++prepared;t.port=static_cast<std::uint16_t>(180+i);t.token.fill(static_cast<std::uint8_t>(prepared));return true;
    };
    d.receive=[&](auto,bool first){
      while(ready[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);
      if(ready[i].load()!=prepared)return false;
      ++received;if(mode==4&&i==1&&tile==1)return false;
      return accumulate(mail[i].load(),first);
    };
    d.commit=[&](auto off,auto len){
      if(next!=ranks||contributions[tile].load()!=ranks*ranks||off!=tile*distributed_gpu_reduce_tile)return false;
      const auto v=std::bit_cast<std::array<std::uint8_t,4>>(acc);
      for(std::size_t j=0;j<len;j+=4)std::copy(v.begin(),v.end(),output.begin()+off+j);
      ++tile;next=0;return true;
    };
    auto result=r->submit_tiles({3,bytes,0,DistributedType::f32,DistributedReduction::sum},
      [&](auto off,std::span<std::uint8_t> b){++host;std::copy_n(data.begin()+off,b.size(),b.begin());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::copy(b.begin(),b.end(),output.begin()+off);return true;},
      deadline,[&]{++fences;return mode!=5||i!=1||fences!=2;},{},{},{},false,nullptr,nullptr,mode==3&&i==1?nullptr:&d);
    auto correct=[&](std::size_t end){for(std::size_t j=0;j<end;j+=4){float v;std::memcpy(&v,output.data()+j,4);if(v!=2.f*i+4.f*(ranks-3))return false;}return true;};
    if(mode==4||mode==5)return result.io!=IoStatus::ok&&result.completed==distributed_gpu_reduce_tile&&correct(distributed_gpu_reduce_tile)&&!host&&
      (mode!=4||(!result.write_uncertain&&tile==1))&&(mode!=5||i!=1||result.write_uncertain);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!correct(bytes))return false;
    if(mode==0||mode>=6){
      const auto edges=2*(ranks-1);
      const auto reuse_edges=mode>=7?(mode==9?(i==3?0u:4u):6u):0u;
      if(host||tile!=2||sent!=edges||received!=edges||prepared!=edges||probes!=reuse_edges||resets!=(mode==7?reuse_edges:0u)||reused!=2*reuse_edges)return false;
    }else if(!host||tile||sent||received||prepared)return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::vector<std::future<bool>> jobs;for(std::size_t i=0;i<ranks;++i)jobs.push_back(std::async(std::launch::async,rank,i));
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;const auto rc=service.get();
  return ok&&((mode==4||mode==5)?rc!=IoStatus::ok:rc==IoStatus::ok);
}
bool distributed_direct_gather_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  constexpr std::size_t ranks=4,bytes=distributed_gpu_reduce_tile+8;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(201+i));
  const auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::array<std::vector<std::uint8_t>,ranks> mail;
  for(auto& b:mail)b.resize(distributed_gpu_reduce_tile);
  std::array<std::atomic<unsigned>,ranks> available{};
  std::promise<void> a,b;auto af=a.get_future().share(),bf=b.get_future().share();
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,mode!=2||i!=1);
    if(!r)return false;
    const bool inplace=mode!=1;
    std::vector<std::uint8_t> output(bytes*ranks,0),source(bytes);
    for(std::size_t j=0;j<bytes;++j)source.data()[j]=static_cast<std::uint8_t>((i+1)*17+j%13);
    auto own=std::span(output).subspan(i*bytes,bytes);
    if(inplace)std::memcpy(own.data(),source.data(),bytes);
    const auto input=inplace?std::span<const std::uint8_t>(own):std::span<const std::uint8_t>(source);
    unsigned sent=0,prepared=0,received=0,local=0,host=0,fences=0,probes=0,resets=0,reuses=0;
    std::uint64_t recv_off=0;std::size_t recv_len=0;
    bool reuse=false;
    DistributedDirectScatter d;d.directory={i+1,(std::uint64_t{15}&~peer_bit(i+1))};d.routes=direct_rdma|direct_reuse;
    if(mode==3&&i==1)d.directory.allowed=peer_bit(1);
    d.probe=[&](auto peer,bool outgoing){++probes;return peer!=i+1?(outgoing?0:1):-1;};
    d.reset=[&](auto peer,bool){++resets;return peer!=i+1;};
    d.select_reuse=[&](bool x){reuse=x;if(x)++reuses;};
    d.local=[&](auto off,auto len,bool){
      if(off!=i*bytes+std::uint64_t(fences)*distributed_gpu_reduce_tile||len!=std::min<std::uint64_t>(distributed_gpu_reduce_tile,bytes-(off-i*bytes)))return false;
      ++local;if(!inplace)std::memcpy(output.data()+off,input.data()+off-i*bytes,len);return true;
    };
    d.send=[&](auto off,auto len,auto peer,const PeerTicket& t){
      const auto dst=static_cast<std::size_t>(peer-1);
      if(!reuse||dst>=ranks||dst==i||off!=std::uint64_t(fences)*distributed_gpu_reduce_tile||t.port!=190+dst||
         len!=std::min<std::uint64_t>(distributed_gpu_reduce_tile,bytes-off))return false;
      if(!fences&&mode<=1){
        if(i==0&&dst==3){a.set_value();if(bf.wait_until(deadline)!=std::future_status::ready)return false;}
        if(i==1&&dst==2){b.set_value();if(af.wait_until(deadline)!=std::future_status::ready)return false;}
      }
      std::memcpy(mail[dst].data(),input.data()+off,len);
      ++sent;available[dst].fetch_add(1);return true;
    };
    d.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& t){
      if(!reuse||peer==i+1||peer<1||peer>ranks||off!=(peer-1)*bytes+std::uint64_t(fences)*distributed_gpu_reduce_tile||
         len!=std::min<std::uint64_t>(distributed_gpu_reduce_tile,bytes-std::uint64_t(fences)*distributed_gpu_reduce_tile)||routes!=d.routes)return false;
      recv_off=off;recv_len=len;++prepared;t.port=static_cast<std::uint16_t>(190+i);t.token.fill(static_cast<std::uint8_t>(prepared));return true;
    };
    d.receive=[&](auto len,bool){
      if(len!=recv_len)return false;
      while(available[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);
      if(available[i].load()!=prepared)return false;
      std::memcpy(output.data()+recv_off,mail[i].data(),len);++received;
      return mode!=4||i!=1||fences!=1;
    };
    auto result=r->submit_tiles({1,bytes,0,DistributedType::f64,DistributedReduction::sum},
      [&](auto off,std::span<std::uint8_t> b){++host;std::copy_n(input.begin()+off,b.size(),b.begin());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::copy(b.begin(),b.end(),output.begin()+off);return true;},
      deadline,[&]{++fences;return mode!=5||i!=1||fences!=2;},{},{},{},false,nullptr,nullptr,mode==6&&i==1?nullptr:&d);
    auto correct=[&](std::size_t prefix){
      for(std::size_t src=0;src<ranks;++src)for(std::size_t off=0;off<prefix;++off)
        if(output.data()[src*bytes+off]!=static_cast<std::uint8_t>((src+1)*17+off%13))return false;
      return true;
    };
    if(mode==4||mode==5)return result.io!=IoStatus::ok&&result.completed==distributed_gpu_reduce_tile&&correct(distributed_gpu_reduce_tile)&&!host&&(i!=1||result.write_uncertain);
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!correct(bytes))return false;
    if(mode<=1){if(host||local!=2||sent!=6||prepared!=6||received!=6||probes!=6||resets!=6||reuses!=12||fences!=2)return false;}
    else if(!host||local||sent||prepared||received||probes||resets||reuses)return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;const auto rc=service.get();
  return ok&&((mode==4||mode==5)?rc!=IoStatus::ok:rc==IoStatus::ok);
}
bool distributed_direct_allreduce_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode){
  constexpr std::size_t ranks=3,cap=distributed_gpu_reduce_tile;
  const std::size_t bytes=mode==6?4:ranks*cap+8;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(211+i));
  const auto deadline=std::chrono::steady_clock::now()+20s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,15s);});
  std::array<std::vector<float>,ranks> mail;
  for(auto& b:mail)b.resize(cap/4);
  std::array<std::atomic<unsigned>,ranks> ready{};
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,mode!=2||i!=1);
    if(!r)return false;
    std::vector<float> in(bytes/4),out(bytes/4,-999),acc;
    for(std::size_t j=0;j<in.size();++j)in[j]=i==0?16777216.f:i==1?1.f:-16777216.f+static_cast<float>(2*(j%13));
    if(mode!=1)out=in;
    const auto& input=mode==1?in:out;
    unsigned sent=0,prepared=0,host=0,commits=0,distribution=0;std::size_t receive_at=0,receive_n=0;unsigned next=0;
    DistributedDirectScatter d;d.directory={i+1,std::uint64_t{7}&~peer_bit(i+1)};d.routes=direct_rdma;
    if(mode==3&&i==1)d.directory.allowed=peer_bit(1);
    auto put=[&](std::uint64_t off,std::size_t len,std::uint64_t peer,const PeerTicket& ticket,const std::vector<float>& data){
      const auto dst=static_cast<std::size_t>(peer-1);
      if(dst>=ranks||dst==i||ticket.port!=210+dst||off+len>bytes)return false;
      std::copy_n(data.begin()+off/4,len/4,mail[dst].begin());++sent;ready[dst].fetch_add(1);return true;
    };
    auto wait=[&]{while(ready[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);return ready[i].load()==prepared;};
    auto add=[&](std::span<const float> data,bool first){
      if(first!=(next==0))return false;
      if(first)acc.assign(data.begin(),data.end());
      else{if(acc.size()!=data.size())return false;for(std::size_t j=0;j<data.size();++j)acc[j]+=data[j];}
      ++next;return true;
    };
    d.local=[&](auto off,auto len,bool first){return next==i&&off+len<=bytes&&add(std::span(input).subspan(off/4,len/4),first);};
    d.send=[&](auto off,auto len,auto peer,const PeerTicket& t){return put(off,len,peer,t,input);};
    d.prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){
      if(peer!=next+1||routes!=d.routes)return false;
      receive_n=len;++prepared;t.port=static_cast<std::uint16_t>(210+i);t.token.fill(1);return true;
    };
    d.receive=[&](auto len,bool first){return wait()&&len==receive_n&&!(mode==4&&i==1&&commits==1)&&add(std::span(mail[i]).first(len/4),first);};
    d.commit=[&](auto off,auto len){
      if(next!=ranks||acc.size()*4!=len||off+len>bytes)return false;
      std::copy(acc.begin(),acc.end(),out.begin()+off/4);++commits;next=0;return true;
    };
    d.reduced_send=[&](auto off,auto len,auto peer,const PeerTicket& t){return put(off,len,peer,t,out);};
    d.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& t){
      if(peer==i+1||routes!=d.routes||off+len>bytes)return false;
      receive_at=off;receive_n=len;++prepared;t.port=static_cast<std::uint16_t>(210+i);t.token.fill(2);return true;
    };
    d.gather_receive=[&]{
      if(!wait())return false;
      std::copy_n(mail[i].begin(),receive_n/4,out.begin()+receive_at/4);++distribution;
      return !(mode==5&&i==1&&receive_at>=ranks*cap);
    };
    auto result=r->submit_tiles({2,bytes,0,DistributedType::f32,DistributedReduction::sum},
      [&](auto off,std::span<std::uint8_t> b){++host;std::memcpy(b.data(),input.data()+off/4,b.size());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::memcpy(out.data()+off/4,b.data(),b.size());return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,nullptr,&d);
    auto correct=[&](std::size_t prefix){for(std::size_t j=0;j<prefix/4;++j)if(out[j]!=2.f*(j%13))return false;return true;};
    if(mode==4||mode==5)return result.io!=IoStatus::ok&&result.completed==ranks*cap&&correct(ranks*cap)&&!host&&(mode==4?!result.write_uncertain:(i!=1||result.write_uncertain));
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!correct(bytes))return false;
    if(mode==2||mode==3){if(!host||commits||sent||distribution)return false;}
    else if(host||!sent||!distribution&&i!=0)return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;const auto rc=service.get();
  return ok&&((mode==4||mode==5)?rc!=IoStatus::ok:rc==IoStatus::ok);
}
template<std::size_t ranks=4,bool fp64=false>
bool distributed_ring_allreduce_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode,DistributedReduction reduction=DistributedReduction::sum){
  const bool extra=reduction!=DistributedReduction::sum;
  using Scalar=std::conditional_t<fp64,double,float>;
  constexpr std::size_t width=sizeof(Scalar);
  auto combine=[&](Scalar x,Scalar y){return reduction==DistributedReduction::max?std::max(x,y):reduction==DistributedReduction::min?std::min(x,y):reduction==DistributedReduction::prod?x*y:x+y;};
  constexpr std::size_t cap=distributed_gpu_reduce_tile;
  const std::size_t bytes=mode==6||mode==8?width:mode==7||mode==9?(ranks+1)*width:ranks*cap+2*width;
  auto ring_rank=[&](std::size_t pos){return mode==9&&pos==1?std::size_t{2}:mode==9&&pos==2?std::size_t{1}:pos;};
  auto position=ring_rank; // the permutation is its own inverse
  auto next_rank=[&](std::size_t i){return ring_rank((position(i)+1)%ranks);};
  auto prev_rank=[&](std::size_t i){return ring_rank((position(i)+ranks-1)%ranks);};
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(211+i));
  const auto deadline=std::chrono::steady_clock::now()+20s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,15s);});
  std::array<std::vector<Scalar>,ranks> mail;
  for(auto& b:mail)b.resize(cap/width);
  std::array<std::atomic<unsigned>,ranks> ready{};
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,mode!=2||i!=1,true);
    if(!r)return false;
    std::vector<Scalar> in(bytes/width),out(bytes/width,-999),acc,alternate;
    for(std::size_t j=0;j<in.size();++j)in[j]=extra?static_cast<Scalar>(i+1):i==0?(fp64?Scalar(0x1p53):Scalar(16777216.f)):i==1?1.f:i==2?-(fp64?Scalar(0x1p53):Scalar(16777216.f))+static_cast<Scalar>(2*(j%13)):4.f;
    if(mode!=1)out=in;
    const auto& input=mode==1?in:out;
    unsigned sent=0,prepared=0,host=0,commits=0,distribution=0;std::size_t receive_at=0,receive_n=0;unsigned next=0;
    DistributedDirectScatter d;d.directory={i+1,peer_bit(next_rank(i)+1)|peer_bit(prev_rank(i)+1)};d.routes=direct_rdma;
    bool reuse=false;unsigned probes=0,resets=0;
    if(mode>=7)d.routes|=direct_reuse|direct_rdma_reuse;
    d.probe=[&](auto peer,bool outgoing){++probes;return peer==(outgoing?next_rank(i):prev_rank(i))+1?(outgoing?0:1):-1;};
    d.reset=[&](auto peer,bool outgoing){++resets;return peer==(outgoing?next_rank(i):prev_rank(i))+1;};
    d.select_reuse=[&](bool enabled){reuse=enabled;};
    if(mode==3&&i==1)d.directory.allowed=peer_bit(1);
    auto put=[&](std::uint64_t off,std::size_t len,std::uint64_t peer,const PeerTicket& ticket,const std::vector<Scalar>& data){
      const auto dst=static_cast<std::size_t>(peer-1);
      if(dst>=ranks||dst==i||ticket.port!=210+dst||off+len>bytes)return false;
      std::copy_n(data.begin()+off/width,len/width,mail[dst].begin());++sent;ready[dst].fetch_add(1);return true;
    };
    auto wait=[&]{while(ready[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);return ready[i].load()==prepared;};
    auto add=[&](std::span<const Scalar> data,bool first){
      if(first!=(next==0))return false;
      if(first)acc.assign(data.begin(),data.end());
      else{if(acc.size()!=data.size())return false;for(std::size_t j=0;j<data.size();++j)acc[j]=combine(acc[j],data[j]);}
      ++next;return true;
    };
    d.local=[&](auto off,auto len,bool first){if(!first||off+len>bytes)return false;acc.assign(input.begin()+off/width,input.begin()+(off+len)/width);return true;};
    d.send=[&](auto off,auto len,auto peer,const PeerTicket& t){return put(off,len,peer,t,input);};
    d.prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){
      if(peer!=prev_rank(i)+1||routes!=d.routes)return false;
      receive_n=len;++prepared;t.port=static_cast<std::uint16_t>(210+i);t.token.fill(1);return true;
    };
    d.receive=[&](auto len,bool first){return wait()&&len==receive_n&&!(mode==4&&i==1&&commits==1)&&add(std::span(mail[i]).first(len/width),first);};
    d.commit=[&](auto off,auto len){
      if(acc.size()*width!=len||off+len>bytes)return false;
      if(reduction==DistributedReduction::avg)for(auto& x:acc)x/=static_cast<Scalar>(ranks);
      std::copy(acc.begin(),acc.end(),out.begin()+off/width);++commits;next=0;return true;
    };
    d.ring_send=[&](auto len,auto peer,const PeerTicket& t){
      const auto dst=next_rank(i);
      if(reuse!=(mode>=7)||peer!=dst+1||t.port!=210+dst||acc.size()*width!=len)return false;
      std::copy(acc.begin(),acc.end(),mail[dst].begin());++sent;ready[dst].fetch_add(1);return true;
    };
    d.ring_receive=[&](auto off,auto len){
      if(!wait()||len!=receive_n||off+len>bytes||(mode==4&&i==1&&off>=ranks*cap))return false;
      alternate.assign(mail[i].begin(),mail[i].begin()+len/width);
      for(std::size_t j=0;j<alternate.size();++j)alternate[j]=combine(alternate[j],input[off/width+j]);
      return true;
    };
    d.ring_advance=[&](auto len){
      if(alternate.size()*width!=len)return false;
      acc.swap(alternate);alternate.clear();return true;
    };
    d.reduced_send=[&](auto off,auto len,auto peer,const PeerTicket& t){return reuse==(mode>=7)&&peer==next_rank(i)+1&&put(off,len,peer,t,out);};
    d.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& t){
      if(peer!=prev_rank(i)+1||routes!=d.routes||off+len>bytes)return false;
      receive_at=off;receive_n=len;++prepared;t.port=static_cast<std::uint16_t>(210+i);t.token.fill(2);return true;
    };
    d.gather_receive=[&]{
      if(!wait())return false;
      std::copy_n(mail[i].begin(),receive_n/width,out.begin()+receive_at/width);++distribution;
      return !(mode==5&&i==1&&receive_at>=ranks*cap);
    };
    auto result=r->submit_tiles({2,bytes,0,fp64?DistributedType::f64:DistributedType::f32,reduction},
      [&](auto off,std::span<std::uint8_t> b){++host;std::memcpy(b.data(),input.data()+off/width,b.size());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::memcpy(out.data()+off/width,b.data(),b.size());return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,nullptr,&d);
    auto correct=[&](std::size_t prefix){
      for(std::size_t j=0;j<prefix/width;++j){
        const auto base=(j/(ranks*cap/width))*(ranks*cap/width);
        const auto chunk=std::min<std::size_t>(cap/width,(bytes/width-base+ranks-1)/ranks);
        const auto owner=(j-base)/chunk;
        auto value=[&](auto rank){return extra?static_cast<Scalar>(rank+1):rank==0?(fp64?Scalar(0x1p53):Scalar(16777216.f)):rank==1?1.f:rank==2?-(fp64?Scalar(0x1p53):Scalar(16777216.f))+static_cast<Scalar>(2*(j%13)):4.f;};
        const auto start=mode==2||mode==3?std::size_t{0}:next_rank(owner);
        Scalar expected=value(start);for(std::size_t k=1;k<ranks;++k)expected=combine(expected,value(mode==2||mode==3?(start+k)%ranks:ring_rank((position(start)+k)%ranks)));
        if(reduction==DistributedReduction::avg)expected/=static_cast<Scalar>(ranks);
        if(out[j]!=expected)return false;
      }return true;
    };
    if(mode==4||mode==5)return result.io!=IoStatus::ok&&result.completed==ranks*cap&&correct(ranks*cap)&&!host&&(mode==4?!result.write_uncertain:(i!=1||result.write_uncertain));
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!correct(bytes))return false;
    if(mode==2||mode==3){if(!host||commits||sent||distribution)return false;}
    else if(host||(!sent&&mode!=6&&mode!=8)||(!distribution&&mode!=6&&mode!=8)||probes!=(mode>=7?2u:0u)||resets!=(mode>=7?2u:0u))return false;
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;const auto rc=service.get();
  return ok&&((mode==4||mode==5)?rc!=IoStatus::ok:rc==IoStatus::ok);
}
template<std::size_t ranks,bool fp64=false>
bool distributed_tree_allreduce_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned mode,DistributedReduction reduction=DistributedReduction::sum){
  const bool extra=reduction!=DistributedReduction::sum;
  using Scalar=std::conditional_t<fp64,double,float>;
  constexpr std::size_t width=sizeof(Scalar);
  auto combine=[&](Scalar x,Scalar y){return reduction==DistributedReduction::max?std::max(x,y):reduction==DistributedReduction::min?std::min(x,y):reduction==DistributedReduction::prod?x*y:x+y;};
  constexpr std::size_t cap=distributed_gpu_reduce_tile;
  const std::size_t bytes=mode>=4?cap+width:64;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,ranks> tickets{};for(std::size_t i=0;i<ranks;++i)tickets[i].fill(static_cast<std::uint8_t>(181+i));
  const auto deadline=std::chrono::steady_clock::now()+20s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,15s);});
  std::array<std::vector<Scalar>,ranks> mail;for(auto& b:mail)b.resize(cap/width);
  std::array<std::atomic<unsigned>,ranks> ready{};
  auto neighbors=[&](std::size_t rank){
    if(mode==7){std::uint64_t mask=0;if(rank)return peer_bit(1);for(std::size_t i=1;i<ranks;++i)mask|=peer_bit(i+1);return mask;}
    std::uint64_t mask=0;
    for(std::size_t stride=1;stride<ranks;stride*=2){
      const auto pos=rank%(2*stride);
      if(!pos&&rank+stride<ranks)mask|=peer_bit(rank+stride+1);
      else if(pos==stride)mask|=peer_bit(rank-stride+1);
    }return mask;
  };
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,ranks,tickets[i],deadline,io,{},true,true,true,true,true,true,true,true,true,true,true,true,true,true,true,mode!=2||i!=1);
    if(!r)return false;
    const bool inplace=mode!=1;
    std::vector<Scalar> in(bytes/width),out(bytes/width,-999),acc;
    for(std::size_t j=0;j<in.size();++j)in[j]=static_cast<Scalar>(i+1+j%7);
    if(inplace)out=in;
    const auto& input=inplace?out:in;
    unsigned host=0,prepared=0,sends=0,receives=0,commits=0,probes=0,resets=0,init=0;
    std::uint64_t offset=0;std::size_t amount=0;bool reuse=false;
    DistributedDirectScatter d;d.directory={i+1,neighbors(i)};d.routes=direct_rdma|direct_reuse;d.tree_enabled=true;
    if(mode==3&&i==1)d.directory.allowed=peer_bit(ranks);
    auto allowed=[&](auto peer){return (d.directory.allowed&peer_bit(peer))!=0;};
    d.probe=[&](auto peer,bool outgoing){++probes;return allowed(peer)?(outgoing?0:1):-1;};
    d.reset=[&](auto peer,bool){++resets;return allowed(peer);};
    d.select_reuse=[&](bool x){reuse=x;};
    d.local=[&](auto off,auto len,bool first){
      if(!first||off!=std::uint64_t(init)*cap||off+len>bytes)return false;
      ++init;acc.assign(input.begin()+off/width,input.begin()+(off+len)/width);return true;
    };
    d.send=[](auto,auto,auto,const PeerTicket&){return false;};
    d.ring_send=[&](auto len,auto peer,const PeerTicket& t){
      if(!reuse||!allowed(peer)||t.port!=240+peer||acc.size()*width!=len)return false;
      std::copy(acc.begin(),acc.end(),mail[peer-1].begin());++sends;ready[peer-1].fetch_add(1);return true;
    };
    auto wait=[&]{while(ready[i].load()<prepared&&std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);return ready[i].load()==prepared;};
    d.prepare=[&](auto len,auto peer,auto routes,PeerTicket& t){
      if(!reuse||!allowed(peer)||routes!=d.routes||len!=acc.size()*width)return false;
      amount=len;++prepared;t.port=static_cast<std::uint16_t>(241+i);t.token.fill(1);return true;
    };
    d.receive=[&](auto len,bool first){
      if(first||len!=amount||!wait()||(mode==4&&i==0&&init==2))return false;
      for(std::size_t j=0;j<acc.size();++j)acc[j]=combine(acc[j],mail[i][j]);++receives;return true;
    };
    d.commit=[&](auto off,auto len){
      if(i||len!=acc.size()*width||off+len>bytes)return false;
      if(reduction==DistributedReduction::avg)for(auto& x:acc)x/=static_cast<Scalar>(ranks);
      std::copy(acc.begin(),acc.end(),out.begin()+off/width);++commits;return true;
    };
    d.reduced_send=[&](auto off,auto len,auto peer,const PeerTicket& t){
      if(!reuse||!allowed(peer)||t.port!=240+peer||off+len>bytes)return false;
      std::copy_n(out.begin()+off/width,len/width,mail[peer-1].begin());++sends;ready[peer-1].fetch_add(1);return true;
    };
    d.gather_prepare=[&](auto off,auto len,auto peer,auto routes,PeerTicket& t){
      if(!reuse||!allowed(peer)||routes!=d.routes||off+len>bytes)return false;
      offset=off;amount=len;++prepared;t.port=static_cast<std::uint16_t>(241+i);t.token.fill(2);return true;
    };
    d.gather_receive=[&]{
      if(!wait())return false;
      std::copy_n(mail[i].begin(),amount/width,out.begin()+offset/width);++receives;
      return !(mode==5&&i==1&&offset>=cap);
    };
    auto result=r->submit_tiles({2,bytes,0,fp64?DistributedType::f64:DistributedType::f32,reduction},
      [&](auto off,std::span<std::uint8_t> b){++host;std::memcpy(b.data(),input.data()+off/width,b.size());return true;},
      [&](auto off,std::span<const std::uint8_t> b){++host;std::memcpy(out.data()+off/width,b.data(),b.size());return true;},
      deadline,[]{return true;},{},{},{},false,nullptr,nullptr,&d);
    auto correct=[&](std::size_t prefix){for(std::size_t j=0;j<prefix/width;++j){Scalar expected=static_cast<Scalar>(1+j%7);for(std::size_t k=1;k<ranks;++k)expected=combine(expected,static_cast<Scalar>(k+1+j%7));if(reduction==DistributedReduction::avg)expected/=static_cast<Scalar>(ranks);if(out[j]!=expected)return false;}return true;};
    if(mode==4||mode==5)return result.io!=IoStatus::ok&&result.completed==cap&&correct(cap)&&!host&&(mode==4?!result.write_uncertain:(i!=1||result.write_uncertain));
    if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||!correct(bytes))return false;
    if(mode==2||mode==3){if(!host||init||sends||receives||probes||commits)return false;}
    else{
      const unsigned tiles=bytes>cap?2:1,degree=std::popcount(neighbors(i));
      if(host||init!=tiles||sends!=tiles*degree||receives!=tiles*degree||probes!=2*degree||resets!=2*degree||commits!=(i?0u:tiles))return false;
    }
    return r->close(deadline)==IoStatus::ok;
  };
  std::array<std::future<bool>,ranks> jobs;for(std::size_t i=0;i<ranks;++i)jobs[i]=std::async(std::launch::async,rank,i);
  bool ok=true;for(auto& job:jobs)ok=job.get()&&ok;const auto rc=service.get();
  return ok&&((mode==4||mode==5)?rc!=IoStatus::ok:rc==IoStatus::ok);
}
bool distributed_cycle_roundtrip(const TlsConfig& client,const TlsConfig& server,unsigned fault,unsigned window=0){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,4> tickets{};for(std::size_t i=0;i<4;++i)tickets[i].fill(static_cast<std::uint8_t>(91+i));
  auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::promise<void> cycle_done;auto done=cycle_done.get_future().share();
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,4,tickets[i],deadline,io,{},true,window!=2||i!=3);
    if(!r){if(i==0)cycle_done.set_value();return false;}
    using T=DistributedType;using R=DistributedReduction;
    if(i<3){
      const auto dst=(i+1)%3,src=(i+2)%3;
      const std::size_t bytes=fault&&fault!=3?1:distributed_round_budget/4+13;
      const auto caller=std::this_thread::get_id();
      unsigned worker_writes=0;
      std::vector<std::uint8_t> buf(bytes,static_cast<std::uint8_t>(i+1));
      DistributedRequest req{distributed_cycle_op,bytes,dst,T::u8,R::sum,src};
      if(fault==1&&i==1)req.type=T::i8;
      auto result=r->submit_tiles(req,[&](std::uint64_t off,std::span<std::uint8_t> b){
        std::copy_n(buf.begin()+static_cast<std::size_t>(off),b.size(),b.begin());return true;
      },[&](std::uint64_t off,std::span<const std::uint8_t> b){
        if(std::this_thread::get_id()!=caller)++worker_writes;
        std::copy(b.begin(),b.end(),buf.begin()+static_cast<std::size_t>(off));return true;
      },deadline,[&]{return (fault!=2&&fault!=3)||i!=2;},{},{},[]{},window!=0&&(window!=3||i!=1));
      if(i==0)cycle_done.set_value();
      if(fault==3)return result.io!=IoStatus::ok&&!result.completed&&result.write_uncertain&&
        (i!=2||worker_writes==1)&&std::all_of(buf.end()-13,buf.end(),[&](auto b){return b==i+1;});
      if(fault)return result.io!=IoStatus::ok&&!result.completed&&
        (fault==1?!result.write_uncertain&&buf[0]==i+1:result.write_uncertain&&buf[0]==src+1);
      if(result.io!=IoStatus::ok||result.completed!=bytes||result.write_uncertain||worker_writes!=(window==1?1u:0u)||
         !std::all_of(buf.begin(),buf.end(),[&](auto b){return b==src+1;}))return false;
      // Reverse ring orientation and exercise span alias validation.
      std::array<std::uint8_t,1> one{static_cast<std::uint8_t>(i+20)};
      if(r->submit({distributed_cycle_op,1,src,T::u8,R::sum,dst},one,one,deadline)!=IoStatus::ok||
         one[0]!=dst+20)return false;
    }else{
      if(done.wait_until(deadline)!=std::future_status::ready)return false;
      if(fault)return true;
    }
    std::array<std::uint8_t,1> one{static_cast<std::uint8_t>(i)};
    std::array<std::uint8_t,4> all{};
    unsigned writes=0,reads=0;
    auto gather=r->submit_tiles({1,1,0,T::u8},
      [&](auto,std::span<std::uint8_t> b){b[0]=one[0];return true;},
      [](auto,std::span<const std::uint8_t>){return false;},deadline,{}, {},
      [&](auto off,auto stride,auto shard,std::span<const std::uint8_t> b){
        if(off||stride!=1||shard!=1||b.size()!=4)return false;
        std::copy(b.begin(),b.end(),all.begin());++writes;return true;
      });
    std::uint8_t reduced=0;
    auto scatter=r->submit_tiles({3,1,0,T::u8},
      [](auto,std::span<std::uint8_t>){return false;},
      [&](auto,std::span<const std::uint8_t> b){reduced=b[0];return true;},deadline,{},
      [&](auto off,auto stride,auto shard,std::span<std::uint8_t> b){
        if(off||stride!=1||shard!=1||b.size()!=4)return false;
        for(std::size_t j=0;j<b.size();++j)b[j]=static_cast<std::uint8_t>(i+j);
        ++reads;return true;
      });
    return gather.io==IoStatus::ok&&gather.completed==1&&writes==1&&
      all==std::array<std::uint8_t,4>{0,1,2,3}&&scatter.io==IoStatus::ok&&scatter.completed==1&&reads==1&&
      reduced==6+4*i&&r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2),c=std::async(std::launch::async,rank,3);
  auto r0=rank(0),r1=a.get(),r2=b.get(),r3=c.get();auto status=service.get();
  return r0&&r1&&r2&&r3&&(fault==1?status==IoStatus::invalid_frame:fault>=2?status!=IoStatus::ok:status==IoStatus::ok);
}
bool adaptive_batch_roundtrip(const TlsConfig& client,const TlsConfig& server,bool legacy){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,2> tickets{};tickets[0].fill(161);tickets[1].fill(162);
  const auto deadline=std::chrono::steady_clock::now()+25s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,20s);});
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,2,tickets[i],deadline,io,{},true,true,true,true,!legacy||i==0);
    if(!r)return false;
    using T=DistributedType;
    constexpr auto tile=distributed_batch_tile_budget;
    constexpr auto bytes=tile+12;
    std::array<DistributedPeerMessage,2> messages{{{i==0,1-i,T::u32,bytes},{i==0,1-i,T::u8,7}}};
    for(unsigned round=0;round<=AdaptiveTile::warmup;++round){
      const auto wanted=round==AdaptiveTile::warmup&&!legacy?tile/2:tile;
      unsigned calls=0;
      auto validate=[&](std::size_t j,std::uint64_t off,std::size_t n){
        ++calls;return j==0?n==std::min<std::uint64_t>(wanted,bytes-off):j==1&&!off&&n==7;
      };
      auto result=r->submit_peer_batch(messages,
        [&](auto j,auto off,std::span<std::uint8_t> b){
          if(!validate(j,off,b.size()))return false;std::fill(b.begin(),b.end(),static_cast<std::uint8_t>(j+17));return true;
        },[&](auto j,auto off,std::span<const std::uint8_t> b){
          return validate(j,off,b.size())&&std::all_of(b.begin(),b.end(),[&](auto x){return x==j+17;});
        },deadline,{},[]{});
      if(result.io!=IoStatus::ok||result.completed!=bytes+7||result.write_uncertain||
         calls!=(bytes+wanted-1)/wanted+1)return false;
    }
    return r->close(deadline)==IoStatus::ok;
  };
  auto other=std::async(std::launch::async,rank,1);
  const auto x=rank(0),y=other.get();return service.get()==IoStatus::ok&&x&&y;
}
bool distributed_batch_roundtrip(const TlsConfig& client,const TlsConfig& server,bool mismatch,unsigned window=0){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,4> tickets{};for(std::size_t i=0;i<4;++i)tickets[i].fill(static_cast<std::uint8_t>(101+i));
  auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::promise<void> finished;auto done=finished.get_future().share();
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,4,tickets[i],deadline,io,{},true,true,window!=2||i!=3);
    if(!r){if(i==0)finished.set_value();return false;}
    using T=DistributedType;
    const std::size_t large=distributed_round_budget+4;
    // Open chain plus repeated directed edges and one reverse message.
    // Local descriptor ordering differs, but each directed FIFO matches.
    std::vector<DistributedPeerMessage> messages;
    if(i==0)messages={{true,1,T::u8,3},{false,1,T::u32,4},{true,1,T::f32,large}};
    if(i==1)messages={{true,2,T::bf16,6},{false,0,T::u8,3},{true,0,T::u32,4},{false,0,mismatch?T::i32:T::f32,large}};
    if(i==2)messages={{false,1,T::bf16,6}};
    if(i<3){
      std::vector<std::vector<std::uint8_t>> buffers;
      std::uint64_t expected=0;
      for(auto m:messages){buffers.emplace_back(static_cast<std::size_t>(m.bytes),m.send?static_cast<std::uint8_t>(i+31):91);expected+=m.bytes;}
      const auto caller=std::this_thread::get_id();unsigned worker_writes=0;
      DistributedPrefetchStop stop;if(window&&(window!=3||i!=2))stop=[]{};
      auto result=r->submit_peer_batch(messages,[&](std::size_t j,std::uint64_t off,std::span<std::uint8_t> b){
        std::copy_n(buffers[j].begin()+static_cast<std::size_t>(off),b.size(),b.begin());return true;
      },[&](std::size_t j,std::uint64_t off,std::span<const std::uint8_t> b){
        if(std::this_thread::get_id()!=caller)++worker_writes;
        std::copy(b.begin(),b.end(),buffers[j].begin()+static_cast<std::size_t>(off));return true;
      },deadline,{},stop);
      if(i==0)finished.set_value();
      if(mismatch)return result.io!=IoStatus::ok&&!result.completed&&!result.write_uncertain;
      if(result.io!=IoStatus::ok||result.completed!=expected||result.write_uncertain||worker_writes!=(window==1&&i==1?2u:0u))return false;
      for(std::size_t j=0;j<messages.size();++j)if(!messages[j].send&&
         !std::all_of(buffers[j].begin(),buffers[j].end(),[&](auto v){return v==messages[j].peer+31;}))return false;
    }else{
      if(done.wait_until(deadline)!=std::future_status::ready)return false;
      if(mismatch)return true;
    }
    std::array<std::uint8_t,1> in{static_cast<std::uint8_t>(i)};
    std::array<std::uint8_t,4> out{};
    return r->submit({1,1,0,T::u8},in,out,deadline)==IoStatus::ok&&out==std::array<std::uint8_t,4>{0,1,2,3}&&r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2),c=std::async(std::launch::async,rank,3);
  auto r0=rank(0),r1=a.get(),r2=b.get(),r3=c.get();auto status=service.get();
  return r0&&r1&&r2&&r3&&status==(mismatch?IoStatus::invalid_frame:IoStatus::ok);
}
bool distributed_batch_overlap(const TlsConfig& client,const TlsConfig& server,bool fault,bool window=false){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,4> tickets{};for(std::size_t i=0;i<4;++i)tickets[i].fill(static_cast<std::uint8_t>(111+i));
  auto deadline=std::chrono::steady_clock::now()+15s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,10s);});
  std::promise<void> receiver1,receiver3;
  auto first=receiver1.get_future().share(),other=receiver3.get_future().share();
  std::atomic<unsigned> fences{0};
  auto rank=[&](std::size_t i){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,i,4,tickets[i],deadline,io);
    if(!r)return false;
    using T=DistributedType;
    const auto large=distributed_batch_tile_budget+7;
    // A connected graph with disjoint edges 0->1, 2->3, joined
    // by 1->2. Repeated 0->1 messages must retain directed FIFO.
    std::vector<DistributedPeerMessage> messages;
    if(i==0)messages={{true,1,T::u8,large},{true,1,T::u8,1}};
    if(i==1)messages={{false,0,T::u8,large},{false,0,T::u8,1},{true,2,T::u8,1}};
    if(i==2)messages={{false,1,T::u8,1},{true,3,T::u8,large}};
    if(i==3)messages={{false,2,T::u8,large}};
    std::vector<std::vector<std::uint8_t>> buffers;
    std::uint64_t total=0;
    for(std::size_t j=0;j<messages.size();++j){
      const auto m=messages[j];total+=m.bytes;
      buffers.emplace_back(static_cast<std::size_t>(m.bytes),m.send?static_cast<std::uint8_t>(i*16+j+1):91);
    }
    DistributedPrefetchStop stop;if(window)stop=[]{};
    auto result=r->submit_peer_batch(messages,[&](std::size_t j,std::uint64_t off,std::span<std::uint8_t> b){
      // Repeated directed send must not start before the first
      // message's final receiver fence has positively completed.
      if(i==0&&j==1&&!(fences.load()&4))return false;
      std::copy_n(buffers[j].begin()+static_cast<std::size_t>(off),b.size(),b.begin());return true;
    },[&](std::size_t j,std::uint64_t off,std::span<const std::uint8_t> b){
      std::copy(b.begin(),b.end(),buffers[j].begin()+static_cast<std::size_t>(off));return true;
    },deadline,[&]{
      if(i==1){
        auto before=fences.fetch_or(1);
        if(!(before&1)){
          receiver1.set_value();
          if(other.wait_until(deadline)!=std::future_status::ready)return false;
          if(fault)return false;
        }else fences.fetch_or(4);
      }
      if(i==3&&!(fences.fetch_or(2)&2)){
        receiver3.set_value();
        if(first.wait_until(deadline)!=std::future_status::ready)return false;
      }
      return true;
    },stop);
    if(fault)return result.io!=IoStatus::ok&&(i!=1||(result.write_uncertain&&
      (!window||std::all_of(buffers[0].end()-7,buffers[0].end(),[](auto b){return b==91;}))));
    if(result.io!=IoStatus::ok||result.completed!=total||result.write_uncertain)return false;
    auto filled=[&](std::size_t j,std::uint8_t v){return std::all_of(buffers[j].begin(),buffers[j].end(),[&](auto b){return b==v;});};
    if(i==1&&(!filled(0,1)||!filled(1,2)))return false;
    if(i==2&&!filled(0,19))return false;
    if(i==3&&!filled(0,34))return false;
    return r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2),c=std::async(std::launch::async,rank,3);
  auto r0=rank(0),r1=a.get(),r2=b.get(),r3=c.get();auto status=service.get();
  return r0&&r1&&r2&&r3&&(fault?status!=IoStatus::ok:status==IoStatus::ok);
}
bool distributed_mixed_group(const TlsConfig& client,const TlsConfig& server,bool mismatch){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);if(!listener)return false;
  std::array<DistributedTicket,3> tickets{};for(std::size_t i=0;i<3;++i)tickets[i].fill(static_cast<std::uint8_t>(121+i));
  const auto deadline=std::chrono::steady_clock::now()+10s;
  auto service=std::async(std::launch::async,[&]{return serve_distributed_group(*listener,server,tickets,deadline,5s);});
  auto rank=[&](std::size_t rank){
    IoStatus io;auto r=DistributedRank::connect("127.0.0.1",listener->port(),client,rank,3,tickets[rank],deadline,io);
    if(!r)return false;
    using T=DistributedType;
    enum Step {gather,send_a,recv_a,sum,send_b,recv_b,final_gather};
    // Rank 2 skips the first P2P phase and rank 0 skips the second.
    // Their collective ordinals still agree. Local call order for
    // the two messages of the first P2P phase differs.
    std::vector<Step> ops;
    if(rank==0)ops={gather,send_a,recv_a,sum,final_gather};
    if(rank==1)ops={gather,recv_a,send_a,sum,send_b,final_gather};
    if(rank==2)ops={gather,sum,recv_b,final_gather};
    auto plan=plan_group_phases<16>(ops.size(),[&](auto i){
      return ops[i]==send_a||ops[i]==recv_a||ops[i]==send_b||ops[i]==recv_b;
    });
    if(!plan.valid||!plan.mixed)return false;
    std::array<std::uint8_t,4> send{},recv{};recv.fill(91);
    std::array<std::uint8_t,3> gathered{};
    std::array<std::uint8_t,1> input{static_cast<std::uint8_t>(rank+1)},reduced{91},received_b{91};
    send.fill(input[0]);
    unsigned successful=0;
    bool callbacks=false;
    auto result=run_group_phases(plan,IoStatus::ok,[&](auto phase)->IoStatus{
      IoStatus rc=IoStatus::invalid_frame;
      if(!phase.peer){
        switch(ops[phase.begin]){
          case gather:
            rc=r->submit({1,1,0,T::u8},input,gathered,deadline);
            if(rc==IoStatus::ok&&gathered!=std::array<std::uint8_t,3>{1,2,3})return IoStatus::error;
            break;
          case sum:
            // Consume the earlier P2P output. Rank 2 never participated.
            input[0]=rank==2?3:recv[0];
            rc=r->submit({2,1,0,T::u8},input,reduced,deadline);
            if(rc==IoStatus::ok&&reduced[0]!=6)return IoStatus::error;
            break;
          case final_gather:
            input[0]=rank==2?received_b[0]:reduced[0];
            rc=r->submit({1,1,0,T::u8},input,gathered,deadline);
            if(rc==IoStatus::ok&&gathered!=std::array<std::uint8_t,3>{6,6,6})return IoStatus::error;
            break;
          default:return IoStatus::invalid_frame;
        }
      }else{
        std::array<DistributedPeerMessage,2> desc{};
        for(std::size_t j=0;j<phase.count;++j){
          switch(ops[phase.begin+j]){
            case send_a:desc[j]={true,1-rank,rank==0?T::u8:T::u32,rank==0?3u:4u};break;
            case recv_a:desc[j]={false,1-rank,rank==0?T::u32:mismatch?T::i8:T::u8,rank==0?4u:3u};break;
            case send_b:desc[j]={true,2,T::u8,1};break;
            case recv_b:desc[j]={false,1,T::u8,1};break;
            default:return IoStatus::invalid_frame;
          }
        }
        auto p=r->submit_peer_batch(std::span(desc).first(phase.count),
          [&](std::size_t j,std::uint64_t off,std::span<std::uint8_t> data){
            callbacks=true;
            if(ops[phase.begin+j]==send_b)std::copy_n(reduced.begin()+off,data.size(),data.begin());
            else std::copy_n(send.begin()+off,data.size(),data.begin());
            return true;
          },[&](std::size_t j,std::uint64_t off,std::span<const std::uint8_t> data){
            callbacks=true;
            if(ops[phase.begin+j]==recv_b)std::copy(data.begin(),data.end(),received_b.begin()+off);
            else std::copy(data.begin(),data.end(),recv.begin()+off);
            return true;
          },deadline);
        rc=p.io;
      }
      if(rc==IoStatus::ok)++successful;
      return rc;
    });
    if(mismatch)return result!=IoStatus::ok&&successful==1&&!callbacks&&reduced[0]==91&&received_b[0]==91&&recv[0]==91;
    return result==IoStatus::ok&&successful==plan.count&&r->close(deadline)==IoStatus::ok;
  };
  auto a=std::async(std::launch::async,rank,1),b=std::async(std::launch::async,rank,2);
  const auto r0=rank(0),r1=a.get(),r2=b.get();const auto result=service.get();
  return r0&&r1&&r2&&result==(mismatch?IoStatus::invalid_frame:IoStatus::ok);
}
int main(int argc,char** argv){
  if(argc!=7&&argc!=8)return 1;
  TlsConfig client{TlsRole::client,argv[1],argv[2],argv[3],"server.rinfabric.test"};
  TlsConfig server{TlsRole::server,argv[1],argv[4],argv[5],"client.rinfabric.test"};
  if(argc==8){
    const std::string_view mode=argv[7];
    if(mode=="--distributed-collective")return adaptive_tile_policy()&&adaptive_tile_roundtrip(client,server,false)&&adaptive_tile_roundtrip(client,server,true)&&adaptive_window_policy()&&tile_prefetch_lifecycle()&&distributed_roundtrip(client,server)&&
      distributed_roundtrip(client,server,true)&&distributed_roundtrip(client,server,false,true)&&
      distributed_roundtrip(client,server,false,false,true)&&distributed_roundtrip(client,server,false,false,true,true)&&
      distributed_roundtrip(client,server,false,false,false,false,1)&&
      distributed_roundtrip(client,server,false,false,false,false,2)&&
      distributed_roundtrip(client,server,false,false,false,false,3)&&
      distributed_half_roundtrip(client,server,false)&&distributed_half_roundtrip(client,server,true)?0:96;
    if(mode=="--distributed-reductions")return distributed_reduction_roundtrip(client,server,false)&&
      distributed_reduction_roundtrip(client,server,true)?0:97;
    if(mode=="--distributed-integers")return distributed_integer_roundtrip(client,server)?0:98;
    if(mode=="--distributed-bootstrap")return distributed_bootstrap_roundtrip(client,server,false)&&
      distributed_bootstrap_roundtrip(client,server,true)?0:100;
    if(mode=="--distributed-peer")return distributed_peer_roundtrip(client,server,false)&&
      distributed_peer_roundtrip(client,server,true)&&distributed_peer_roundtrip(client,server,false,true)&&
      distributed_peer_window_roundtrip(client,server,0)&&distributed_peer_window_roundtrip(client,server,1)&&
      distributed_peer_window_roundtrip(client,server,2)&&distributed_peer_window_roundtrip(client,server,3)&&
      distributed_direct_roundtrip(client,server,true)&&distributed_direct_roundtrip(client,server,false)&&
      distributed_direct_roundtrip(client,server,true,1)&&distributed_direct_roundtrip(client,server,true,2)&&
      distributed_direct_roundtrip(client,server,true,3)&&
      distributed_direct_batch_roundtrip(client,server,0)&&distributed_direct_batch_roundtrip(client,server,1)&&
      distributed_direct_batch_roundtrip(client,server,2)&&distributed_direct_batch_roundtrip(client,server,3)&&
      distributed_direct_batch_roundtrip(client,server,4)?0:101;
    if(mode=="--distributed-duplex")return distributed_duplex_roundtrip(client,server,false)&&
      distributed_duplex_roundtrip(client,server,true)&&distributed_duplex_roundtrip(client,server,false,true)?0:102;
    if(mode=="--distributed-cycle")return distributed_cycle_roundtrip(client,server,0)&&
      distributed_cycle_roundtrip(client,server,1)&&distributed_cycle_roundtrip(client,server,2)&&
      distributed_cycle_roundtrip(client,server,0,1)&&distributed_cycle_roundtrip(client,server,0,2)&&
      distributed_cycle_roundtrip(client,server,0,3)&&distributed_cycle_roundtrip(client,server,3,1)&&
      distributed_direct_cycle_roundtrip(client,server,0)&&distributed_direct_cycle_roundtrip(client,server,1)&&
      distributed_direct_cycle_roundtrip(client,server,2)&&distributed_direct_cycle_roundtrip(client,server,3)&&
      distributed_direct_cycle_roundtrip(client,server,4)&&
      distributed_direct_cycle_parallel(client,server,4,false)&&distributed_direct_cycle_parallel(client,server,5,false)&&
      distributed_direct_cycle_parallel(client,server,10,false)&&distributed_direct_cycle_parallel(client,server,4,true)&&
      distributed_inplace_cycle(client,server,0)&&distributed_inplace_cycle(client,server,1)&&
      distributed_inplace_cycle(client,server,2)&&distributed_inplace_cycle(client,server,3)&&
      distributed_inplace_cycle(client,server,4)&&distributed_inplace_cycle(client,server,5)?0:103;
    if(mode=="--distributed-float-topology")return distributed_ring_allreduce_roundtrip<4,false>(client,server,7,DistributedReduction::max)&&
      distributed_ring_allreduce_roundtrip<4,true>(client,server,7,DistributedReduction::avg)&&
      distributed_tree_allreduce_roundtrip<5,false>(client,server,0,DistributedReduction::prod)&&
      distributed_tree_allreduce_roundtrip<5,true>(client,server,1,DistributedReduction::min)&&
      distributed_narrow_partial_roundtrip(client,server,false,false,0,false,DistributedReduction::prod)&&
      distributed_narrow_partial_roundtrip(client,server,true,true,0,false,DistributedReduction::avg)&&
      distributed_narrow_partial_roundtrip(client,server,false,true,1,true,DistributedReduction::max)&&
      distributed_narrow_partial_roundtrip(client,server,true,false,1,true,DistributedReduction::min)&&
      distributed_narrow_partial_roundtrip(client,server,true,false,2,true,DistributedReduction::avg)?0:136;
    if(mode=="--distributed-integer-topology")return distributed_integer_topology_roundtrip(client,server,false,0,DistributedReduction::sum)&&
      distributed_integer_topology_roundtrip(client,server,true,0,DistributedReduction::prod)&&
      distributed_integer_topology_roundtrip(client,server,false,1,DistributedReduction::max,true)&&
      distributed_integer_topology_roundtrip(client,server,true,1,DistributedReduction::min,true)&&
      distributed_integer_topology_roundtrip(client,server,false,0,DistributedReduction::avg)&&
      distributed_integer_topology_roundtrip(client,server,true,0,DistributedReduction::avg,true)&&
      distributed_integer_topology_roundtrip(client,server,false,2,DistributedReduction::avg)?0:135;
    if(mode=="--distributed-integer-average")return distributed_narrow_direct_roundtrip(client,server,false,true,0,false,false,DistributedReduction::avg,false,false,DistributedType::i8)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,1,false,false,DistributedReduction::avg,false,false,DistributedType::u32)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,0,false,false,DistributedReduction::avg,false,false,DistributedType::i64)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,0,false,false,DistributedReduction::avg,false,false,DistributedType::u64)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,2,false,false,DistributedReduction::avg,false,false,DistributedType::u64)?0:134;
    if(mode=="--distributed-integer-reduce")return distributed_narrow_direct_roundtrip(client,server,false,true,0,false,false,DistributedReduction::sum,false,false,DistributedType::i8)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,1,false,false,DistributedReduction::prod,false,false,DistributedType::u8)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,0,false,false,DistributedReduction::max,false,false,DistributedType::i32)&&
      distributed_narrow_direct_roundtrip(client,server,false,true,1,false,false,DistributedReduction::min,false,false,DistributedType::u32)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,0,false,false,DistributedReduction::prod,false,false,DistributedType::i64)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,2,false,false,DistributedReduction::max,false,false,DistributedType::u64)?0:133;
    if(mode=="--distributed-narrow-arithmetic")return distributed_narrow_direct_roundtrip(client,server,false,true,0,false,false,DistributedReduction::prod,false,true)&&
      distributed_narrow_direct_roundtrip(client,server,true,false,1,false,false,DistributedReduction::avg,false,true)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,0,true,false,DistributedReduction::prod,false,true)&&
      distributed_narrow_direct_roundtrip(client,server,true,true,1,true,false,DistributedReduction::avg,false,true)&&
      distributed_narrow_direct_roundtrip(client,server,true,false,2,true,false,DistributedReduction::prod,false,true)?0:132;
    if(mode=="--distributed-native-arithmetic")return distributed_fp64_root_roundtrip(client,server,0,DistributedReduction::prod)&&distributed_fp64_root_roundtrip(client,server,0,DistributedReduction::avg)&&distributed_fp64_root_roundtrip(client,server,2,DistributedReduction::avg)?0:131;
    if(mode=="--distributed-narrow-extrema")return distributed_narrow_direct_roundtrip(client,server,false,true,0,false,false,DistributedReduction::max,true)&&
      distributed_narrow_direct_roundtrip(client,server,true,false,1,false,false,DistributedReduction::min,true)&&
      distributed_narrow_direct_roundtrip(client,server,false,false,0,true,false,DistributedReduction::max,true)&&
      distributed_narrow_direct_roundtrip(client,server,true,true,1,true,false,DistributedReduction::min,true)&&
      distributed_narrow_direct_roundtrip(client,server,true,false,2,true,false,DistributedReduction::max,true)?0:130;
    if(mode=="--distributed-native-extrema")return distributed_narrow_direct_roundtrip(client,server,false,true,0,false,false,DistributedReduction::max)&&distributed_narrow_direct_roundtrip(client,server,false,false,1,false,true,DistributedReduction::min)&&distributed_narrow_direct_roundtrip(client,server,false,false,2,false,true,DistributedReduction::max)?0:129;
    if(mode=="--distributed-fp64-root")return distributed_fp64_root_roundtrip(client,server,0)&&distributed_fp64_root_roundtrip(client,server,1)&&distributed_fp64_root_roundtrip(client,server,2)?0:125;
    if(mode=="--distributed-fp64-direct")return distributed_narrow_direct_roundtrip(client,server,false,true,0,false,true)&&distributed_narrow_direct_roundtrip(client,server,false,false,1,false,true)&&distributed_narrow_direct_roundtrip(client,server,false,false,2,false,true)?0:126;
    if(mode=="--distributed-fp64-ring")return distributed_ring_allreduce_roundtrip<4,true>(client,server,0)&&distributed_ring_allreduce_roundtrip<4,true>(client,server,6)?0:127;
    if(mode=="--distributed-fp64-tree")return distributed_tree_allreduce_roundtrip<5,true>(client,server,0)&&distributed_tree_allreduce_roundtrip<5,true>(client,server,1)?0:128;
    if(mode=="--distributed-fp8-ring")return distributed_narrow_partial_roundtrip(client,server,false,false,0,true)&&distributed_narrow_partial_roundtrip(client,server,true,false,1,true)?0:122;
    if(mode=="--distributed-fp8-tree")return distributed_narrow_partial_roundtrip(client,server,true,true,0,true)&&distributed_narrow_partial_roundtrip(client,server,false,true,1,true)?0:123;
    if(mode=="--distributed-fp8-partial-fallback")return distributed_narrow_partial_roundtrip(client,server,true,true,2,true)&&distributed_narrow_partial_roundtrip(client,server,false,false,2,true)?0:124;
    if(mode=="--distributed-narrow-ring")return distributed_narrow_partial_roundtrip(client,server,false,false,0)&&distributed_narrow_partial_roundtrip(client,server,true,false,1)?0:115;
    if(mode=="--distributed-narrow-tree")return distributed_narrow_partial_roundtrip(client,server,true,true,0)&&distributed_narrow_partial_roundtrip(client,server,false,true,1)?0:116;
    if(mode=="--distributed-narrow-partial-fallback")return distributed_narrow_partial_roundtrip(client,server,true,true,2)?0:117;
    if(mode=="--distributed-fp8-direct-scatter")return distributed_narrow_direct_roundtrip(client,server,false,true,0,true)&&distributed_narrow_direct_roundtrip(client,server,true,true,1,true)&&distributed_narrow_direct_roundtrip(client,server,false,true,5,true)?0:119;
    if(mode=="--distributed-fp8-direct-allreduce")return distributed_narrow_direct_roundtrip(client,server,false,false,0,true)&&distributed_narrow_direct_roundtrip(client,server,true,false,1,true)&&distributed_narrow_direct_roundtrip(client,server,true,false,4,true)?0:120;
    if(mode=="--distributed-fp8-direct-fallback")return distributed_narrow_direct_roundtrip(client,server,false,false,2,true)&&distributed_narrow_direct_roundtrip(client,server,true,false,3,true)&&distributed_narrow_direct_roundtrip(client,server,true,true,2,true)?0:121;
    if(mode=="--distributed-narrow-scatter")return distributed_narrow_direct_roundtrip(client,server,false,true,0)&&distributed_narrow_direct_roundtrip(client,server,true,true,1)&&distributed_narrow_direct_roundtrip(client,server,false,true,5)?0:112;
    if(mode=="--distributed-narrow-allreduce")return distributed_narrow_direct_roundtrip(client,server,false,false,0)&&distributed_narrow_direct_roundtrip(client,server,true,false,1)&&distributed_narrow_direct_roundtrip(client,server,true,false,4)?0:113;
    if(mode=="--distributed-narrow-fallback")return distributed_narrow_direct_roundtrip(client,server,false,false,2)&&distributed_narrow_direct_roundtrip(client,server,true,false,3)?0:114;
    if(mode=="--distributed-fp8-gpu-reduce")return distributed_fp8_gpu_roundtrip(client,server,false,false,true)&&distributed_fp8_gpu_roundtrip(client,server,true,false,true)&&distributed_fp8_gpu_roundtrip(client,server,false,true,true)&&distributed_fp8_gpu_roundtrip(client,server,true,false,false)?0:118;
    if(mode=="--distributed-narrow-reduce")return distributed_narrow_reduce_roundtrip(client,server,false,false)&&distributed_narrow_reduce_roundtrip(client,server,true,false)&&distributed_narrow_reduce_roundtrip(client,server,false,true)&&distributed_narrow_reduce_roundtrip(client,server,true,true)?0:111;
    if(mode=="--distributed-gpu-reduce")return distributed_gpu_reduce_roundtrip(client,server,0)&&distributed_gpu_reduce_roundtrip(client,server,1)&&
      distributed_gpu_reduce_roundtrip(client,server,2)&&distributed_gpu_reduce_roundtrip(client,server,3)&&
      distributed_gpu_reduce_roundtrip(client,server,4)?0:103;
    if(mode=="--distributed-direct-scatter-0")return distributed_direct_scatter_roundtrip(client,server,0)?0:103;
    if(mode=="--distributed-direct-scatter-1")return distributed_direct_scatter_roundtrip(client,server,1)?0:103;
    if(mode=="--distributed-direct-scatter-2")return distributed_direct_scatter_roundtrip(client,server,2)?0:103;
    if(mode=="--distributed-direct-scatter-3")return distributed_direct_scatter_roundtrip(client,server,3)?0:103;
    if(mode=="--distributed-direct-scatter-4")return distributed_direct_scatter_roundtrip(client,server,4)?0:103;
    if(mode=="--distributed-direct-scatter-5")return distributed_direct_scatter_roundtrip(client,server,5)?0:103;
    if(mode=="--distributed-direct-scatter-6")return distributed_direct_scatter_roundtrip(client,server,6)?0:103;
    if(mode=="--distributed-direct-scatter-7")return distributed_direct_scatter_roundtrip(client,server,7)?0:103;
    if(mode=="--distributed-direct-scatter-8")return distributed_direct_scatter_roundtrip(client,server,8)?0:103;
    if(mode=="--distributed-direct-scatter-9")return distributed_direct_scatter_roundtrip(client,server,9)?0:103;
    if(mode=="--distributed-direct-gather-0")return distributed_direct_gather_roundtrip(client,server,0)?0:103;
    if(mode=="--distributed-direct-gather-1")return distributed_direct_gather_roundtrip(client,server,1)?0:103;
    if(mode=="--distributed-direct-gather-2")return distributed_direct_gather_roundtrip(client,server,2)?0:103;
    if(mode=="--distributed-direct-gather-3")return distributed_direct_gather_roundtrip(client,server,3)?0:103;
    if(mode=="--distributed-direct-gather-4")return distributed_direct_gather_roundtrip(client,server,4)?0:103;
    if(mode=="--distributed-direct-gather-5")return distributed_direct_gather_roundtrip(client,server,5)?0:103;
    if(mode=="--distributed-direct-gather-6")return distributed_direct_gather_roundtrip(client,server,6)?0:103;
    if(mode=="--distributed-direct-allreduce")return distributed_direct_allreduce_roundtrip(client,server,0)&&distributed_direct_allreduce_roundtrip(client,server,1)&&
      distributed_direct_allreduce_roundtrip(client,server,2)&&distributed_direct_allreduce_roundtrip(client,server,3)&&
      distributed_direct_allreduce_roundtrip(client,server,4)&&distributed_direct_allreduce_roundtrip(client,server,5)&&
      distributed_direct_allreduce_roundtrip(client,server,6)?0:103;
    if(mode=="--distributed-ring-allreduce")return distributed_ring_allreduce_roundtrip(client,server,0)&&distributed_ring_allreduce_roundtrip(client,server,1)&&
      distributed_ring_allreduce_roundtrip(client,server,2)&&distributed_ring_allreduce_roundtrip(client,server,3)&&
      distributed_ring_allreduce_roundtrip(client,server,4)&&distributed_ring_allreduce_roundtrip(client,server,5)&&
      distributed_ring_allreduce_roundtrip(client,server,6)&&
      distributed_ring_allreduce_roundtrip<5>(client,server,7)&&distributed_ring_allreduce_roundtrip<3>(client,server,8)?0:103;
    if(mode=="--distributed-topology-ring")return distributed_ring_allreduce_roundtrip<4>(client,server,9)?0:109;
    if(mode=="--distributed-topology-tree")return distributed_tree_allreduce_roundtrip<5>(client,server,7)?0:110;
    if(mode=="--distributed-tree-allreduce")return distributed_tree_allreduce_roundtrip<5>(client,server,0)&&
      distributed_tree_allreduce_roundtrip<4>(client,server,1)&&distributed_tree_allreduce_roundtrip<5>(client,server,2)&&
      distributed_tree_allreduce_roundtrip<5>(client,server,3)&&distributed_tree_allreduce_roundtrip<2>(client,server,0)?0:107;
    if(mode=="--distributed-tree-multitile")return distributed_tree_allreduce_roundtrip<5>(client,server,4)&&
      distributed_tree_allreduce_roundtrip<5>(client,server,5)&&distributed_tree_allreduce_roundtrip<5>(client,server,6)?0:108;
    if(mode=="--distributed-batch")return adaptive_batch_roundtrip(client,server,false)&&adaptive_batch_roundtrip(client,server,true)&&distributed_batch_roundtrip(client,server,false)&&
      distributed_batch_roundtrip(client,server,true)&&distributed_batch_roundtrip(client,server,false,1)&&
      distributed_batch_roundtrip(client,server,false,2)&&distributed_batch_roundtrip(client,server,false,3)?0:104;
    if(mode=="--distributed-batch-overlap")return distributed_batch_overlap(client,server,false)&&
      distributed_batch_overlap(client,server,true)&&distributed_batch_overlap(client,server,false,true)&&
      distributed_batch_overlap(client,server,true,true)?0:105;
    if(mode=="--distributed-mixed-group")return distributed_mixed_group(client,server,false)&&
      distributed_mixed_group(client,server,true)?0:106;
    if(mode=="--distributed-fp8")return distributed_fp8_roundtrip(client,server,false)&&
      distributed_fp8_roundtrip(client,server,true)?0:99;
    if(mode=="--rpc-benchmark")return rpc_batch_benchmark(client,server)?0:11;
    if(mode=="--tls-duplex"){
      if(!handshake_progress_roundtrip(client,server))return 78;
      if(!tls_write_progress_roundtrip(client,server))return 79;
      if(!tls_duplex_roundtrip(client,server))return 38;
      if(!tls_duplex_timeout(client,server))return 39;
      return command_window_roundtrip(client,server,true,true)?0:40;
    }
    if(mode=="--bulk-window"){
      for(unsigned i=0;i<3;++i)if(!bulk_window_roundtrip(client,server,i))return 41+i;
      return 0;
    }
    if(mode=="--ring-overlap")return tree_overlap_roundtrip(client,server,false,true)&&tree_overlap_roundtrip(client,server,true,true)&&tree_overlap_roundtrip(client,server,false,true,true)&&tree_overlap_roundtrip(client,server,true,true,true)?0:76;
    if(mode=="--tree-overlap")return tree_overlap_roundtrip(client,server,false)&&tree_overlap_roundtrip(client,server,true)&&tree_overlap_roundtrip(client,server,false,false,true)&&tree_overlap_roundtrip(client,server,true,false,true)?0:75;
    if(mode=="--hybrid-tree")return hybrid_tree_roundtrip(client,server)?0:74;
    if(mode=="--local-peer")return local_peer_roundtrip(client,server,true)&&local_peer_roundtrip(client,server,false)&&local_peer_roundtrip(client,server,true,true)&&local_peer_roundtrip(client,server,true,false,true)&&local_peer_roundtrip(client,server,false,false,true)&&local_peer_roundtrip(client,server,true,false,true,true)&&local_peer_roundtrip(client,server,false,false,true,true)?0:73;
    if(mode=="--peer-transfer"){
      bool ok=peer_transfer_roundtrip(client,server)&&peer_transfer_roundtrip(client,server,true)&&peer_transfer_roundtrip(client,server,false,false,false,true)&&peer_transfer_roundtrip(client,server,false,false,false,false,true)&&peer_transfer_roundtrip(client,server,true,false,false,false,true);
#ifdef __linux__
      ok=ok&&peer_transfer_roundtrip(client,server,true,true)&&peer_transfer_roundtrip(client,server,true,true,true);
#endif
      return ok?0:72;
    }
    if(mode=="--tree-collective")return ring_collective_roundtrip(client,server,true,true)&&ring_collective_roundtrip(client,server,false,true)?0:71;
    if(mode=="--ring-collective")return ring_collective_roundtrip(client,server,true)&&ring_collective_roundtrip(client,server,false)?0:70;
    if(mode=="--async-reduce")return async_reduce_roundtrip(client,server,true)&&async_reduce_roundtrip(client,server,false)?0:77;
    if(mode=="--gpu-collective")return gpu_collective_roundtrip(client,server,true)&&gpu_collective_roundtrip(client,server,false)?0:69;
    if(mode=="--collective"){
      return collective_roundtrip(client,server,false)&&collective_roundtrip(client,server,true)?0:68;
    }
    if(mode=="--submission-graph"){
      return submission_graph_roundtrip(client,server,false)&&submission_graph_roundtrip(client,server,true)?0:67;
    }
    if(mode=="--copy-graph"){
      return copy_graph_roundtrip(client,server,false)&&copy_graph_roundtrip(client,server,true)?0:65;
    }
    if(mode=="--collection-stream"){
      if(!collection_stream_roundtrip(client,server,true)){std::cerr<<"collection stream pump roundtrip failed\n";return 60;}
      if(!collection_stream_roundtrip(client,server,false)){std::cerr<<"collection stream sequential receive failed\n";return 66;}
      for(unsigned i=0;i<4;++i)if(!direct_collection_fault(client,server,i,true)){std::cerr<<"collection stream fault mode "<<i<<" failed\n";return 61+i;}
      return 0;
    }
    if(mode=="--submission-stream"){
      return staged_scatter_roundtrip(client,server,true,true,true)&&
        staged_scatter_roundtrip(client,server,false,false,true)?0:59;
    }
    if(mode=="--default-optimization"){
      if(!optimization_setting(nullptr,true)||optimization_setting(nullptr,false)||
         optimization_setting("0",true)||!optimization_setting("1",false)||
         !optimization_setting("",true)||optimization_setting("invalid",false))return 57;
      return read_pipeline_roundtrip(client,server,true,true,true,true,true)&&
        staged_scatter_roundtrip(client,server,true,true)?0:58;
    }
    if(mode=="--stream-worker"){
      return read_pipeline_roundtrip(client,server,true,true,true,true)&&
        read_pipeline_roundtrip(client,server,true,true,true,true,true,true)&&stream_worker_overlap(client,server)?0:56;
    }
    if(mode=="--read-response-window"){
      return read_pipeline_roundtrip(client,server,true,true,true)&&
        read_pipeline_roundtrip(client,server,true,true,true,false,true,true)?0:55;
    }
    if(mode=="--direct-collection"){
      if(!receipt_chunks_roundtrip(client,server,true,true))return 50;
      for(unsigned i=0;i<4;++i)if(!direct_collection_fault(client,server,i))return 51+i;
      return 0;
    }
    if(mode=="--staged-scatter"){
      return staged_scatter_roundtrip(client,server,false)&&staged_scatter_roundtrip(client,server,true)?0:49;
    }
    if(mode=="--upload-pump"){
      for(unsigned i=0;i<4;++i)if(!write_pipeline_roundtrip(client,server,i,true))return 44+i;
      if(!write_pipeline_fault(client,server,true,true)||!write_pipeline_fault(client,server,false,true))return 48;
      for(unsigned i=0;i<3;++i)if(!write_pipeline_roundtrip(client,server,i,true,true)||!write_pipeline_roundtrip(client,server,i,false,true))return 80;
      return 0;
    }
    return 1;
  }
  auto attempt=[&](TlsConfig c,TlsConfig s,bool success){
    auto pair=make_loopback_pair(); if(!pair.client || !pair.server) return false;
    auto deadline=std::chrono::steady_clock::now()+5s;
    auto future=std::async(std::launch::async,[&]{
      IoStatus status; auto stream=TlsStream::authenticate(std::move(pair.server),s,deadline,status);
      if(!stream) return !success;
      if(!success) return false;
      auto negotiated=negotiate_server(*stream,{1,3,1024},1,deadline);
      if(negotiated.status!=IoStatus::ok || negotiated.agreed.features!=3 || negotiated.agreed.frame_limit!=1024) return false;
      Frame frame{}; return read_frame(*stream,frame)==IoStatus::ok && frame.payload==std::vector<std::uint8_t>{1,2,3} && write_frame(*stream,frame)==IoStatus::ok;
    });
    IoStatus status; auto stream=TlsStream::authenticate(std::move(pair.client),c,deadline,status);
    bool ok=false;
    if(success && stream){
      auto negotiated=negotiate_client(*stream,{1,7,4096},1,deadline);
      if(negotiated.status!=IoStatus::ok || negotiated.agreed.features!=3 || negotiated.agreed.frame_limit!=1024){stream.reset();future.get();return false;}
      Frame f{{3,42,3},{1,2,3}}, reply{};
      ok=write_frame(*stream,f)==IoStatus::ok && read_frame(*stream,reply)==IoStatus::ok && reply.header.request_id==42 && reply.payload==f.payload;
    }else if(!success){ok=true;}
    stream.reset();
    return future.get() && ok;
  };
  if(!attempt(client,server,true)) return 2;
  auto wrong=server; wrong.peer_dns_name="other.rinfabric.test";
  if(!attempt(client,wrong,false)) return 3;
  wrong=server; wrong.ca_file=argv[6];
  if(!attempt(client,wrong,false)) return 4;
  // Wait for maintenance rather than relying on a fixed client sleep.
  auto pair=make_loopback_pair();
  if(!pair.client||!pair.server)return 5;
  auto deadline=std::chrono::steady_clock::now()+5s;
  std::promise<void> maintained;
  auto ready=maintained.get_future();
  auto worker=std::async(std::launch::async,[&]{
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,status);
    if(!stream)return false;
    const auto owner=std::this_thread::get_id();
    unsigned calls=0;
    stream->set_read_maintenance([&]{
      if(std::this_thread::get_id()!=owner)return false;
      if(++calls==1)maintained.set_value();
      return true;
    });
    Frame frame{};
    return read_frame(*stream,frame)==IoStatus::ok && calls>0 &&
           frame.header.request_id==99 && frame.payload==std::vector<std::uint8_t>{7};
  });
  IoStatus status;
  auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,status);
  bool ok=stream && ready.wait_until(deadline)==std::future_status::ready;
  if(ok)ok=write_frame(*stream,Frame{{3,99,1},{7}})==IoStatus::ok;
  stream.reset();
  if(!worker.get()||!ok)return 6;
  {
    auto sockets=make_loopback_pair();if(!sockets.client||!sockets.server)return 90;
    auto token=std::make_shared<IoCancellation>();
    sockets.client->set_cancellation(token);
    auto end=std::chrono::steady_clock::now()+5s;
    auto peer=std::async(std::launch::async,[&]{
      IoStatus rc;return TlsStream::authenticate(std::move(sockets.server),server,end,rc);
    });
    IoStatus rc;auto local=TlsStream::authenticate(std::move(sockets.client),client,end,rc);
    auto remote=peer.get();if(!local||!remote)return 91;
    std::promise<void> entered;auto ready=entered.get_future();
    auto reader=std::async(std::launch::async,[&]{
      std::array<std::uint8_t,1> b{};entered.set_value();return local->read_exact(b);
    });
    ready.get();token->request();
    if(reader.wait_for(1s)!=std::future_status::ready||reader.get()!=IoStatus::error)return 92;
    std::array<std::uint8_t,1> b{};
    if(local->read_exact(b)==IoStatus::ok||local->write_exact(b)==IoStatus::ok)return 93;
  }
  if(!staging_roundtrip(client,server,true))return 7;
  if(!staging_roundtrip(client,server,false))return 8;
  if(!receipt_chunks_roundtrip(client,server,false))return 9;
  if(!receipt_chunks_roundtrip(client,server,true))return 10;
  for(unsigned mode=0;mode<4;++mode)if(!query_pipeline_fault(client,server,mode))return 12+mode;
  if(!read_pipeline_roundtrip(client,server,true)||!read_pipeline_roundtrip(client,server,false))return 16;
  for(unsigned mode=0;mode<4;++mode)if(!read_pipeline_fault(client,server,mode))return 17+mode;
  for(unsigned mode=0;mode<4;++mode)if(!write_pipeline_roundtrip(client,server,mode))return 21+mode;
  if(!write_pipeline_fault(client,server,true)||!write_pipeline_fault(client,server,false))return 25;
  for(unsigned mode=0;mode<5;++mode)if(!extension_roundtrip(client,server,mode))return 26+mode;
  if(!extension_fault(client,server,false)||!extension_fault(client,server,true))return 31;
  if(!command_window_roundtrip(client,server,true)||!command_window_roundtrip(client,server,false))return 32;
  if(!read_pipeline_roundtrip(client,server,true,true))return 33;
  for(unsigned mode=0;mode<4;++mode)if(!read_scheduler_fault(client,server,mode))return 34+mode;
  return 0;
}
