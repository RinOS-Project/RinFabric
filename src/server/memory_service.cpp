// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../protocol/memory_wire.hpp"
#include <utility>
#include <condition_variable>
#include <mutex>
#include <thread>
namespace rinfabric {
namespace {
// One admitted envelope at a time and one queued response. The executing
// record and the network's current response are also covered by the
// envelope's worst-case byte reservation. Dispatcher never leaves owner.
class SessionLane {
  std::mutex mutex_;
  std::condition_variable ready_;
  struct Piece {Frame frame;ResponsePiece kind=ResponsePiece::frame;};
  std::optional<Frame> job_;
  std::optional<Frame> side_job_,side_reply_;
  bool side_open_=false;
  std::uint64_t job_stream_=0,job_event_=0;
  std::optional<Piece> response_;
  bool maintenance_=false,busy_=false,done_=false,stop_=false;
  IoStatus status_=IoStatus::error;
  std::thread owner_;
  bool emit(Frame&& f,ResponsePiece kind=ResponsePiece::frame){
    std::unique_lock lock(mutex_);
    ready_.wait(lock,[&]{return stop_||!response_;});
    if(stop_)return false;
    response_.emplace(Piece{std::move(f),kind});ready_.notify_all();return true;
  }
  // Called only on the CUDA owner at a transport-declared safe point.
  // Network thread sees a bounded one-slot mailbox, never the dispatcher.
  bool pump_side(const MemoryDispatcher::SideExecutor& execute){
    std::optional<Frame> job;
    {
      std::unique_lock lock(mutex_);
      if(stop_)return false;
      side_open_=true;ready_.notify_all();
      ready_.wait_for(lock,std::chrono::milliseconds(2),[&]{return stop_||side_job_;});
      side_open_=false;
      if(stop_)return false;
      job=std::move(side_job_);side_job_.reset();
    }
    if(!job)return true;
    auto result=execute(*job);
    const bool ok=result.payload.size()>=4&&memory_wire::get(result.payload,0,4)!=static_cast<unsigned>(MemoryStatus::driver_error);
    {std::lock_guard lock(mutex_);side_reply_=std::move(result);ready_.notify_all();}
    return ok;
  }
  void run(Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,DeviceBackend* devices,std::unique_ptr<PeerTransfer> peer)noexcept{
    try{
      MemoryDispatcher dispatcher(caps,std::move(factory),bytes,objects,devices,std::move(peer));
      for(;;){
        std::optional<Frame> job;bool maintain=false;
        std::uint64_t ordered_stream=0,ordered_event=0;
        {
          std::unique_lock lock(mutex_);
          ready_.wait(lock,[&]{return stop_||job_||maintenance_;});
          if(stop_)return;
          job=std::move(job_);job_.reset();maintain=std::exchange(maintenance_,false);
          ordered_stream=std::exchange(job_stream_,0);ordered_event=std::exchange(job_event_,0);
        }
        IoStatus status=IoStatus::invalid_frame;
        try{
          if(maintain)status=dispatcher.maintain_idle_staging()==MemoryStatus::ok?IoStatus::ok:IoStatus::error;
          else if(job->header.opcode==static_cast<std::uint32_t>(MemoryOp::collection_stream))
            status=dispatcher.stream_collection(*job,[&](Frame&& f,ResponsePiece kind){return emit(std::move(f),kind);});
          else if(job->header.opcode==static_cast<std::uint32_t>(MemoryOp::submission_stream))
            status=dispatcher.stream_submission(*job,[&](Frame&& f,ResponsePiece kind){return emit(std::move(f),kind);});
          else if(job->header.opcode==static_cast<std::uint32_t>(MemoryOp::read_stream_window))
            status=dispatcher.stream_read_response_window(*job,[&](Frame&& f){return emit(std::move(f));});
          else if(job->header.opcode==static_cast<std::uint32_t>(MemoryOp::read_response_window)){
            auto group=dispatcher.dispatch_read_response_window(*job);
            if(group){status=IoStatus::ok;for(auto& f:*group)if(!emit(std::move(f))){status=IoStatus::error;break;}}
          }else{
            auto f=ordered_stream?dispatcher.dispatch_ordered_peer(*job,ordered_stream,ordered_event,
              peer_side_work_enabled(caps)?MemoryDispatcher::SidePump([&](const auto& execute){return pump_side(execute);}):MemoryDispatcher::SidePump{}):dispatcher.dispatch(*job);
            if(f)status=emit(std::move(*f))?IoStatus::ok:IoStatus::error;
          }
        }catch(...){status=IoStatus::error;}
        job.reset();
        {std::lock_guard lock(mutex_);status_=status;done_=true;ready_.notify_all();}
      }
    }catch(...){
      std::lock_guard lock(mutex_);status_=IoStatus::error;done_=true;stop_=true;ready_.notify_all();
    }
  }
public:
  SessionLane(Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,DeviceBackend* devices,std::unique_ptr<PeerTransfer> peer):
    owner_([this,caps,factory=std::move(factory),bytes,objects,devices,peer=std::move(peer)]()mutable{run(caps,std::move(factory),bytes,objects,devices,std::move(peer));}){}
  ~SessionLane(){
    {std::lock_guard lock(mutex_);stop_=true;ready_.notify_all();}
    if(owner_.joinable())owner_.join();
  }
  bool begin(std::optional<Frame> job,std::uint64_t stream=0,std::uint64_t event=0){
    std::lock_guard lock(mutex_);
    if(stop_||busy_)return false;
    job_=std::move(job);job_stream_=stream;job_event_=event;maintenance_=!job_;busy_=true;done_=false;status_=IoStatus::error;
    ready_.notify_all();return true;
  }
  std::optional<Frame> side_request(Frame request,TcpDeadline deadline){
    std::unique_lock lock(mutex_);
    const auto id=request.header.request_id;
    // Wait briefly for an admission safe point; refusal is definite.
    ready_.wait_until(lock,std::min(deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(5)),[&]{return stop_||done_||side_open_;});
    if(stop_)return {};
    if(!side_open_||done_||side_job_||side_reply_)return memory_wire::reply(id,MemoryStatus::limit);
    side_job_=std::move(request);ready_.notify_all();
    // After admission no timeout can prove unsubmitted. Close the
    // connection on lost completion; the lane destructor joins.
    if(!ready_.wait_until(lock,deadline,[&]{return stop_||done_||side_reply_;})||!side_reply_)return {};
    auto result=std::move(side_reply_);side_reply_.reset();return result;
  }
  // Empty response with ok means the entire job has finished.
  IoStatus next(std::optional<Frame>& out,TcpDeadline deadline,ResponsePiece* kind=nullptr){
    std::unique_lock lock(mutex_);out.reset();
    if(!busy_)return IoStatus::error;
    if(!ready_.wait_until(lock,deadline,[&]{return response_||done_||stop_;}))return IoStatus::timeout;
    if(response_){
      if(!kind&&response_->kind!=ResponsePiece::frame)return IoStatus::error;
      if(kind)*kind=response_->kind;
      out=std::move(response_->frame);response_.reset();ready_.notify_all();return IoStatus::ok;
    }
    if(!done_)return IoStatus::error;
    busy_=false;return status_;
  }
};
IoStatus serve_stream_worker(TlsStream& stream,Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,std::chrono::milliseconds idle,DeviceBackend* devices,std::unique_ptr<PeerTransfer> peer){
  SessionLane lane(caps,std::move(factory),bytes,objects,devices,std::move(peer));
  TcpDeadline deadline{};
  // Network-owned receipt state. The CUDA owner runs the original
  // validated dispatcher operation; no CUDA call on this TLS thread.
  std::uint32_t peer_receipt=0,last_request=0;
  unsigned side_count=0;
  bool ordered_side_work=false;
  std::optional<MemoryStatus> peer_outcome;
  stream.set_read_maintenance([&]{
    if(peer_receipt)return true;
    if(!lane.begin({}))return false;
    std::optional<Frame> response;
    return lane.next(response,deadline)==IoStatus::ok&&!response;
  });
  struct ClearMaintenance {TlsStream& stream;~ClearMaintenance(){stream.set_read_maintenance({});}} clear{stream};
  for(;;){
    deadline=std::chrono::steady_clock::now()+idle;stream.set_deadline(deadline);
    Frame request{};auto status=read_frame(stream,request,caps.frame_limit);
    if(status!=IoStatus::ok)return status;
    const auto id=request.header.request_id;
    if(id<=last_request)return IoStatus::invalid_frame;
    last_request=id;
    const auto op=static_cast<MemoryOp>(request.header.opcode);
    if(op==MemoryOp::peer_completion){
      if(!peer_completion_enabled(caps)||request.payload.size()!=8)return IoStatus::invalid_frame;
      const auto receipt=memory_wire::get(request.payload,0);
      auto outcome=MemoryStatus::invalid;
      bool consume=false;
      if(peer_receipt&&receipt==peer_receipt){
        // Poll without waiting on a peer socket or CUDA fence.
        // The owner may emit the response just before setting done.
        for(;;){
          std::optional<Frame> response;
          auto rc=lane.next(response,std::chrono::steady_clock::now());
          if(rc==IoStatus::timeout){outcome=MemoryStatus::not_ready;break;}
          if(rc!=IoStatus::ok){outcome=MemoryStatus::driver_error;consume=true;break;}
          if(!response){outcome=peer_outcome.value_or(MemoryStatus::driver_error);consume=true;break;}
          if(peer_outcome||response->header.request_id!=peer_receipt||
             response->header.opcode!=memory_reply_opcode||response->payload.size()!=4||
             memory_wire::get(response->payload,0,4)>static_cast<unsigned>(MemoryStatus::limit))return IoStatus::invalid_frame;
          peer_outcome=static_cast<MemoryStatus>(memory_wire::get(response->payload,0,4));
        }
      }
      status=write_frame(stream,memory_wire::reply(id,outcome),caps.frame_limit);
      if(status!=IoStatus::ok)return status;
      if(consume){
        peer_receipt=0;peer_outcome.reset();ordered_side_work=false;
        if(outcome==MemoryStatus::driver_error)return IoStatus::error;
      }
      continue;
    }
    if(op==MemoryOp::peer_side_work){
      if(!peer_side_work_enabled(caps)||request.payload.size()!=60)return IoStatus::invalid_frame;
      auto result=memory_wire::reply(id,MemoryStatus::invalid);
      if(peer_receipt&&memory_wire::get(request.payload,0)==peer_receipt&&ordered_side_work){
        if(side_count>=16)result=memory_wire::reply(id,MemoryStatus::limit);
        else{
          auto response=lane.side_request(std::move(request),deadline);
          if(!response)return IoStatus::error;
          result=std::move(*response);
          if(memory_wire::get(result.payload,0,4)==static_cast<unsigned>(MemoryStatus::ok))++side_count;
        }
      }
      status=write_frame(stream,result,caps.frame_limit);
      if(status!=IoStatus::ok)return status;
      if(memory_wire::get(result.payload,0,4)==static_cast<unsigned>(MemoryStatus::driver_error))return IoStatus::error;
      continue;
    }
    // No interleaving lifecycle or GPU commands while owner work is
    // outstanding, even if completion is waiting to be consumed.
    if(peer_receipt)return IoStatus::invalid_frame;
    if(op==MemoryOp::peer_start||op==MemoryOp::peer_start_ordered){
      const bool ordered=op==MemoryOp::peer_start_ordered;
      const std::size_t prefix=ordered?20:4;
      if(!(ordered?peer_ordered_enabled(caps):peer_completion_enabled(caps))||request.payload.size()<prefix)return IoStatus::invalid_frame;
      const auto inner=static_cast<MemoryOp>(memory_wire::get(request.payload,0,4));
      const auto n=request.payload.size()-prefix;
      const auto ordered_stream=ordered?memory_wire::get(request.payload,4):0;
      const auto ordered_event=ordered?memory_wire::get(request.payload,12):0;
      if(ordered&&(!ordered_stream||!ordered_event))return IoStatus::invalid_frame;
      if(!((inner==MemoryOp::peer_receive&&n==0)||
           (inner==MemoryOp::peer_send&&n==58)||
           (inner==MemoryOp::peer_send_to&&n==66&&peer_directory_enabled(caps))||
           (inner==MemoryOp::peer_send_reuse&&n==66&&peer_reuse_enabled(caps))))return IoStatus::invalid_frame;
      auto admission=memory_wire::reply(id,MemoryStatus::ok,memory_wire::words({id}));
      request.header.opcode=static_cast<std::uint32_t>(inner);
      request.payload.erase(request.payload.begin(),request.payload.begin()+prefix);
      request.header.payload_size=static_cast<std::uint32_t>(n);
      if(!lane.begin(std::move(request),ordered_stream,ordered_event))return IoStatus::error;
      peer_receipt=id;side_count=0;ordered_side_work=ordered&&(inner==MemoryOp::peer_receive||peer_send_side_work_enabled(caps));
      status=write_frame(stream,admission,caps.frame_limit);
      if(status!=IoStatus::ok)return status;
      continue;
    }
    const bool closing=op==MemoryOp::close;
    const bool collecting=request.header.opcode==static_cast<std::uint32_t>(MemoryOp::collection_stream);
    // Validate piece boundaries independently at the network owner.
    // The dispatcher repeats admission before touching any ticket.
    std::array<DownloadRequest,download_collect_batch_limit> collection{};
    std::size_t count=0,expected=0,index=0;
    if(collecting){
      if(!collection_stream_enabled(caps)||request.payload.empty()||request.payload.size()%16||
         request.payload.size()/16>collection.size())return IoStatus::invalid_frame;
      count=request.payload.size()/16;
      for(std::size_t i=0;i<count;++i)
        collection[i]={memory_wire::get(request.payload,i*16),memory_wire::get(request.payload,i*16+8)};
      expected=download_collect_reply_size(std::span(collection).first(count),caps.frame_limit);
      if(!expected)return IoStatus::invalid_frame;
    }
    const auto request_id=request.header.request_id;
    if(!lane.begin(std::move(request)))return IoStatus::error;
    std::size_t remaining=0;
    bool started=false;
    for(;;){
      std::optional<Frame> response;ResponsePiece kind=ResponsePiece::frame;
      status=lane.next(response,deadline,&kind);
      if(status!=IoStatus::ok)return status;
      if(!response){if(remaining||(collecting&&started&&index!=count))return IoStatus::invalid_frame;break;}
      // Only the network owner writes TLS. Streamed pieces form exactly
      // one ordinary wire frame; never interleave any other response.
      if(kind==ResponsePiece::begin||kind==ResponsePiece::collection_begin){
        auto& f=*response;
        if(started||remaining||f.header.opcode!=memory_reply_opcode||f.header.request_id!=request_id||f.payload.size()!=4||
           f.header.payload_size<=4||f.header.payload_size>caps.frame_limit||
           (collecting?(kind!=ResponsePiece::collection_begin||f.header.payload_size!=expected):
             (kind!=ResponsePiece::begin||(f.header.payload_size-4)%submission_result_bytes)))return IoStatus::invalid_frame;
        started=true;
        auto header=encode(f.header);if(!header)return IoStatus::invalid_frame;
        status=stream.write_exact(*header);
        if(status==IoStatus::ok)status=stream.write_exact(f.payload);
        remaining=f.header.payload_size-4;
      }else if(kind==ResponsePiece::body||kind==ResponsePiece::collection_body){
        if(!started)return IoStatus::invalid_frame;
        std::size_t n=submission_result_bytes;
        if(collecting){
          if(kind!=ResponsePiece::collection_body||index>=count)return IoStatus::invalid_frame;
          n=4+static_cast<std::size_t>(collection[index++].bytes);
        }else if(kind!=ResponsePiece::body)return IoStatus::invalid_frame;
        if(response->payload.size()!=n||remaining<n)return IoStatus::invalid_frame;
        status=stream.write_exact(response->payload);remaining-=n;
      }else{
        if(started||remaining)return IoStatus::invalid_frame;
        status=write_frame(stream,*response,caps.frame_limit);
      }
      if(status!=IoStatus::ok)return status;
    }
    if(closing)return IoStatus::ok;
  }
}
}
}

namespace rinfabric {
IoStatus serve_memory_session(std::unique_ptr<TlsStream> stream,Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,std::chrono::milliseconds idle,DeviceBackend* devices,std::unique_ptr<PeerTransfer> peer){
  if(!stream||!memory_wire::enabled(caps)||idle<=std::chrono::milliseconds::zero()||idle>std::chrono::hours(1))return IoStatus::invalid_frame;
  try {
    if(read_stream_window_enabled(caps))return serve_stream_worker(*stream,caps,std::move(factory),bytes,objects,idle,devices,std::move(peer));
    MemoryDispatcher dispatcher(caps,std::move(factory),bytes,objects,devices,std::move(peer));
    stream->set_read_maintenance([&dispatcher]{return dispatcher.maintain_idle_staging()==MemoryStatus::ok;});
    for(;;){
      stream->set_deadline(std::chrono::steady_clock::now()+idle);
      Frame request{};auto status=read_frame(*stream,request,caps.frame_limit);
      if(status!=IoStatus::ok)return status;
      if(request.header.opcode==static_cast<std::uint32_t>(MemoryOp::read_response_window)){
        auto group=dispatcher.dispatch_read_response_window(request);
        if(!group)return IoStatus::invalid_frame;
        for(const auto& response:*group){
          status=write_frame(*stream,response,caps.frame_limit);
          if(status!=IoStatus::ok)return status;
        }
        continue;
      }
      auto response=dispatcher.dispatch(request);
      if(!response)return IoStatus::invalid_frame;
      status=write_frame(*stream,*response,caps.frame_limit);
      if(status!=IoStatus::ok)return status;
      if(request.header.opcode==static_cast<std::uint32_t>(MemoryOp::close))return IoStatus::ok;
    }
  }catch(...){return IoStatus::error;}
}
}
