// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "../protocol/memory_wire.hpp"
#include <utility>
namespace rinfabric {
IoStatus serve_memory_session(std::unique_ptr<TlsStream> stream,Capabilities caps,MemoryFactory factory,std::uint64_t bytes,std::size_t objects,std::chrono::milliseconds idle,DeviceBackend* devices){
  if(!stream||!memory_wire::enabled(caps)||idle<=std::chrono::milliseconds::zero()||idle>std::chrono::hours(1))return IoStatus::invalid_frame;
  MemoryDispatcher dispatcher(caps,std::move(factory),bytes,objects,devices);
  try {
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
