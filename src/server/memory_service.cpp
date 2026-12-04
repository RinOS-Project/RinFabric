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
  void run(Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,DeviceBackend* devices)noexcept{
    try{
      MemoryDispatcher dispatcher(caps,std::move(factory),bytes,objects,devices);
      for(;;){
        std::optional<Frame> job;bool maintain=false;
        {
          std::unique_lock lock(mutex_);
          ready_.wait(lock,[&]{return stop_||job_||maintenance_;});
          if(stop_)return;
          job=std::move(job_);job_.reset();maintain=std::exchange(maintenance_,false);
        }
        IoStatus status=IoStatus::invalid_frame;
        try{
          if(maintain)status=dispatcher.maintain_idle_staging()==MemoryStatus::ok?IoStatus::ok:IoStatus::error;
          else if(job->header.opcode==static_cast<std::uint32_t>(MemoryOp::submission_stream))
            status=dispatcher.stream_submission(*job,[&](Frame&& f,ResponsePiece kind){return emit(std::move(f),kind);});
          else if(job->header.opcode==static_cast<std::uint32_t>(MemoryOp::read_stream_window))
            status=dispatcher.stream_read_response_window(*job,[&](Frame&& f){return emit(std::move(f));});
          else if(job->header.opcode==static_cast<std::uint32_t>(MemoryOp::read_response_window)){
            auto group=dispatcher.dispatch_read_response_window(*job);
            if(group){status=IoStatus::ok;for(auto& f:*group)if(!emit(std::move(f))){status=IoStatus::error;break;}}
          }else{
            auto f=dispatcher.dispatch(*job);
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
  SessionLane(Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,DeviceBackend* devices):
    owner_([this,caps,factory=std::move(factory),bytes,objects,devices]()mutable{run(caps,std::move(factory),bytes,objects,devices);}){}
  ~SessionLane(){
    {std::lock_guard lock(mutex_);stop_=true;ready_.notify_all();}
    if(owner_.joinable())owner_.join();
  }
  bool begin(std::optional<Frame> job){
    std::lock_guard lock(mutex_);
    if(stop_||busy_)return false;
    job_=std::move(job);maintenance_=!job_;busy_=true;done_=false;status_=IoStatus::error;
    ready_.notify_all();return true;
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
IoStatus serve_stream_worker(TlsStream& stream,Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,std::chrono::milliseconds idle,DeviceBackend* devices){
  SessionLane lane(caps,std::move(factory),bytes,objects,devices);
  TcpDeadline deadline{};
  stream.set_read_maintenance([&]{
    if(!lane.begin({}))return false;
    std::optional<Frame> response;
    return lane.next(response,deadline)==IoStatus::ok&&!response;
  });
  struct ClearMaintenance {TlsStream& stream;~ClearMaintenance(){stream.set_read_maintenance({});}} clear{stream};
  for(;;){
    deadline=std::chrono::steady_clock::now()+idle;stream.set_deadline(deadline);
    Frame request{};auto status=read_frame(stream,request,caps.frame_limit);
    if(status!=IoStatus::ok)return status;
    const bool closing=request.header.opcode==static_cast<std::uint32_t>(MemoryOp::close);
    if(!lane.begin(std::move(request)))return IoStatus::error;
    std::size_t remaining=0;
    for(;;){
      std::optional<Frame> response;ResponsePiece kind=ResponsePiece::frame;
      status=lane.next(response,deadline,&kind);
      if(status!=IoStatus::ok)return status;
      if(!response){if(remaining)return IoStatus::invalid_frame;break;}
      // Only the network owner writes TLS. Streamed pieces form exactly
      // one ordinary wire frame; never interleave any other response.
      if(kind==ResponsePiece::begin){
        auto& f=*response;
        if(remaining||f.header.opcode!=memory_reply_opcode||f.payload.size()!=4||
           f.header.payload_size<=4||f.header.payload_size>caps.frame_limit||
           (f.header.payload_size-4)%submission_result_bytes)return IoStatus::invalid_frame;
        auto header=encode(f.header);if(!header)return IoStatus::invalid_frame;
        status=stream.write_exact(*header);
        if(status==IoStatus::ok)status=stream.write_exact(f.payload);
        remaining=f.header.payload_size-4;
      }else if(kind==ResponsePiece::body){
        if(response->payload.size()!=submission_result_bytes||remaining<submission_result_bytes)return IoStatus::invalid_frame;
        status=stream.write_exact(response->payload);remaining-=submission_result_bytes;
      }else{
        if(remaining)return IoStatus::invalid_frame;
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
IoStatus serve_memory_session(std::unique_ptr<TlsStream> stream,Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,std::chrono::milliseconds idle,DeviceBackend* devices){
  if(!stream||!memory_wire::enabled(caps)||idle<=std::chrono::milliseconds::zero()||idle>std::chrono::hours(1))return IoStatus::invalid_frame;
  try {
    if(read_stream_window_enabled(caps))return serve_stream_worker(*stream,caps,std::move(factory),bytes,objects,idle,devices);
    MemoryDispatcher dispatcher(caps,std::move(factory),bytes,objects,devices);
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
