// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/host_submission_queue.hpp>
#include <rinfabric/memory_rpc.hpp>
#include <rinfabric/async_upload_chunks.hpp>
#include <rinfabric/staged_batch_wave.hpp>
namespace rinfabric {
// Worker-private metadata only. No destination pointer or ledger access.
struct QueuedDownload {
 struct Segment {std::size_t offset=0,bytes=0;std::uint64_t remote=0;};
 std::array<Segment,async_upload_max_chunks> segments{};
 std::size_t count=0,acknowledged=0;
 MemoryReply reply;
 bool started=false;
 std::size_t batch_bytes=0;
 // A positive batch acknowledgement is one segment. The singleton fallback
 // already populated segments using dispatch; never overwrite that evidence.
 bool accept_batch(std::uint64_t id)noexcept{
   if(count||started)return false;
   if(!batch_bytes||!id)return false;
   segments[0]={0,batch_bytes,id};count=1;acknowledged=batch_bytes;started=true;return true;
 }
 template<class Reserve,class Send>
 HostSubmissionQueue::Dispatch dispatch(std::size_t bytes,std::size_t chunk,
    HostSubmissionQueue::Clock::time_point deadline,Reserve&& reserve,Send&& send){
   using Dispatch=HostSubmissionQueue::Dispatch;
   if(started||!async_upload_fits(bytes,chunk)){
     reply={IoStatus::ok,MemoryStatus::invalid};return Dispatch::rejected;
   }
   started=true;
   // Reservation cannot enqueue DMA, even if its reply is lost.
   try{reply=reserve(async_chunk_count(bytes,chunk));}
   catch(...){reply={IoStatus::error,MemoryStatus::driver_error};return Dispatch::rejected;}
   if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return Dispatch::rejected;
   while(acknowledged<bytes){
     if(HostSubmissionQueue::Clock::now()>=deadline){
       reply={IoStatus::ok,MemoryStatus::not_ready};
       return acknowledged?Dispatch::uncertain:Dispatch::rejected;
     }
     auto n=std::min(chunk,bytes-acknowledged);
     try{reply=send(acknowledged,n);}
     catch(...){reply={IoStatus::error,MemoryStatus::driver_error};}
     if(reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok&&reply.handle){
       bool duplicate=false;
       for(std::size_t i=0;i<count;++i)if(segments[i].remote==reply.handle)duplicate=true;
       if(!duplicate){
         segments[count++]={acknowledged,n,reply.handle};acknowledged+=n;continue;
       }
       reply={IoStatus::invalid_frame,MemoryStatus::driver_error};
     }
     const bool rejected=reply.io==IoStatus::ok&&(reply.status==MemoryStatus::invalid||
       reply.status==MemoryStatus::limit||reply.status==MemoryStatus::unavailable);
     if(rejected)return acknowledged?Dispatch::uncertain:Dispatch::rejected;
     // An ambiguous DMA may have executed. The zero-ID segment cannot be collected.
     segments[count++]={acknowledged,n,0};
     if(reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok)reply.io=IoStatus::invalid_frame;
     return Dispatch::uncertain;
   }
   return Dispatch::submitted;
 }
 template<class Send>
 HostSubmissionQueue::Dispatch dispatch_waves(std::uint64_t allocation,std::uint64_t offset,std::uint64_t stream,
    std::size_t bytes,std::size_t chunk,std::size_t frame,TcpDeadline deadline,Send&& send){
   using Dispatch=HostSubmissionQueue::Dispatch;
   if(started||!async_upload_fits(bytes,chunk)){reply={IoStatus::ok,MemoryStatus::invalid};return Dispatch::rejected;}
   started=true;
   std::array<std::uint64_t,async_upload_max_chunks> ids{};
   auto result=submit_staged_waves(allocation,offset,stream,bytes,chunk,frame,{},
     std::span(ids).first(async_chunk_count(bytes,chunk)),deadline,std::forward<Send>(send));
   reply={result.io,result.status};
   while(acknowledged<result.completed){
     const auto n=std::min(chunk,bytes-acknowledged);
     segments[count]={acknowledged,n,ids[count]};++count;acknowledged+=n;
   }
   if(result.io==IoStatus::ok&&result.status==MemoryStatus::ok&&acknowledged==bytes)return Dispatch::submitted;
   const bool rejected=result.io==IoStatus::ok&&(result.status==MemoryStatus::invalid||result.status==MemoryStatus::limit||result.status==MemoryStatus::unavailable);
   if(rejected)return acknowledged?Dispatch::uncertain:Dispatch::rejected;
   if(acknowledged<bytes)segments[count++]={acknowledged,std::min(chunk,bytes-acknowledged),0};
   if(reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok)reply.io=IoStatus::invalid_frame;
   return Dispatch::uncertain;
 }
 template<class Ledger,class Ticket>
 bool import(Ledger& ledger,Ticket ticket)const noexcept{
   if(!count)return false;
   for(std::size_t i=0;i<count;++i){
     const auto& s=segments[i];
     if(!ledger.append_writeback(ticket,s.offset,s.bytes,s.remote))return false;
   }
   return true;
 }
};
}
