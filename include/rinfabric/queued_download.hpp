// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/host_submission_queue.hpp>
#include <rinfabric/memory_rpc.hpp>
#include <rinfabric/async_upload_chunks.hpp>
#include <rinfabric/staged_batch_wave.hpp>
#include <rinfabric/transfer_completion.hpp>
#include <type_traits>
namespace rinfabric {
// Worker-private metadata only. No destination pointer or ledger access.
struct QueuedDownload {
 struct Segment {std::size_t offset=0,bytes=0;std::uint64_t remote=0;};
 std::array<Segment,async_upload_max_chunks> segments{};
 std::size_t count=0,acknowledged=0;
 MemoryReply reply;
 bool started=false;
 std::size_t batch_bytes=0;
 DeferredDownload scratch;
 std::size_t collected_prefix=0;
 bool streaming=false;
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
 // Scratch is charged and allocated by the caller before queue admission.
 bool prepare_streaming(std::size_t bytes)noexcept{
   if(started||streaming||!scratch.allocate(bytes))return false;
   streaming=true;return true;
 }
 // Collect intermediate waves privately to release bounded remote slots.
 // Leave the final wave for public synchronization, as in the direct path.
 template<class Credit,class Reserve,class Send,class Collect,class Batch=std::nullptr_t,class CollectBatch=std::nullptr_t>
 HostSubmissionQueue::Dispatch dispatch_streaming(std::size_t bytes,std::size_t chunk,TcpDeadline deadline,
    Credit&& credit,Reserve&& reserve,Send&& send,Collect&& collect,Batch&& batch=nullptr,CollectBatch&& collect_batch=nullptr){
   using Dispatch=HostSubmissionQueue::Dispatch;
   if(started||!streaming||scratch.size()!=bytes||!async_stream_download_fits(bytes,chunk)){
     reply={IoStatus::ok,MemoryStatus::invalid};return Dispatch::rejected;
   }
   started=true;std::uint64_t last_id=0;
   auto failure=[&](bool definitely_unsubmitted){
     return definitely_unsubmitted&&!acknowledged?Dispatch::rejected:Dispatch::uncertain;
   };
   auto expired=[&]{reply={IoStatus::ok,MemoryStatus::not_ready};return failure(true);};
   while(acknowledged<bytes){
     if(HostSubmissionQueue::Clock::now()>=deadline)return expired();
     TransferCredits credits{};
     try{reply=credit(credits);}catch(...){reply={IoStatus::error};}
     if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return failure(true);
     if(!credits.download||credits.download>async_upload_max_chunks){
       reply={IoStatus::ok,credits.download?MemoryStatus::driver_error:MemoryStatus::limit};return failure(true);
     }
     const auto wave=std::min<std::size_t>(credits.download,async_chunk_count(bytes-acknowledged,chunk));
     // Batch callback returns nullopt only when it has sent nothing and
     // the ordinary reservation/submission path should be used.
     bool used_batch=false;
     if constexpr(!std::is_same_v<std::remove_cvref_t<Batch>,std::nullptr_t>){
       std::array<std::uint64_t,async_upload_max_chunks> ids{};
       const auto wave_bytes=std::min(bytes-acknowledged,wave*chunk);
       const auto base=acknowledged;
       std::optional<TransferResult> result;
       try{result=batch(base,wave_bytes,std::span(ids).first(wave));}
       catch(...){result=TransferResult{IoStatus::error,MemoryStatus::driver_error,0};}
       if(result){
         used_batch=true;
         reply={result->io,result->status};
         auto prefix=result->completed;
         const auto prefix_count=async_chunk_count(static_cast<std::size_t>(prefix),chunk);
         bool valid=prefix<=wave_bytes&&(prefix==wave_bytes||prefix%chunk==0)&&prefix_count<=wave;
         auto previous=last_id;
         if(valid)for(std::size_t i=0;i<prefix_count;++i){
           if(ids[i]<=previous){valid=false;break;}
           previous=ids[i];
         }
         if(valid&&reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok&&prefix!=wave_bytes)valid=false;
         if(!valid){
           reply={IoStatus::invalid_frame,MemoryStatus::driver_error};
           segments[count++]={base,std::min(chunk,bytes-base),0};
           return Dispatch::uncertain;
         }
         for(std::size_t i=0;i<prefix_count;++i){
           auto n=std::min(chunk,bytes-acknowledged);
           last_id=ids[i];segments[count++]={acknowledged,n,last_id};acknowledged+=n;
         }
         if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok){
           const bool rejected=reply.io==IoStatus::ok&&(reply.status==MemoryStatus::invalid||
             reply.status==MemoryStatus::limit||reply.status==MemoryStatus::unavailable);
           if(rejected)return failure(true);
           if(count<segments.size()&&acknowledged<bytes&&prefix<wave_bytes)
             segments[count++]={acknowledged,std::min(chunk,bytes-acknowledged),0};
           // Defensive: error with a full acknowledged wave is not a
           // valid result contract. Do not publish a successful fence.
           if(prefix==wave_bytes){count=1;segments[0]={base,std::min(chunk,bytes-base),0};}
           return Dispatch::uncertain;
         }
       }
     }
     if(!used_batch){
     try{reply=reserve(wave);}catch(...){reply={IoStatus::error};}
     if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok)return failure(true);
     for(std::size_t i=0;i<wave;++i){
       if(HostSubmissionQueue::Clock::now()>=deadline)return expired();
       const auto n=std::min(chunk,bytes-acknowledged);
       try{reply=send(acknowledged,n);}catch(...){reply={IoStatus::error};}
       if(reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok&&reply.handle>last_id){
         last_id=reply.handle;segments[count++]={acknowledged,n,last_id};acknowledged+=n;continue;
       }
       const bool rejected=reply.io==IoStatus::ok&&(reply.status==MemoryStatus::invalid||
          reply.status==MemoryStatus::limit||reply.status==MemoryStatus::unavailable);
       if(rejected)return failure(true);
       segments[count++]={acknowledged,n,0};
       if(reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok)reply.io=IoStatus::invalid_frame;
       return Dispatch::uncertain;
     }
     }
     if(acknowledged==bytes)return Dispatch::submitted;
     // Remove consumed IDs immediately; on failure the remaining prefix
     // is still available to the context owner, except a lost collection.
     while(count){
       auto part=segments[0];
       if(HostSubmissionQueue::Clock::now()>=deadline)return expired();
       if constexpr(!std::is_same_v<std::remove_cvref_t<CollectBatch>,std::nullptr_t>){
         // The callback writes only a fully validated consumed prefix into
         // private scratch. nullopt is a no-send fallback, never a retry.
         std::optional<TransferResult> batch_result;
         try{batch_result=collect_batch(std::span<const Segment>(segments).first(count),scratch.data()+collected_prefix,deadline);}
         catch(...){batch_result=TransferResult{IoStatus::error,MemoryStatus::driver_error,0};}
         if(batch_result){
           auto result=*batch_result;
           std::size_t consumed=0,prefix=0;
           while(consumed<count&&prefix<result.completed)prefix+=segments[consumed++].bytes;
           if(result.io!=IoStatus::ok||prefix!=result.completed||
              (!consumed&&result.status==MemoryStatus::ok)){
             reply={result.io==IoStatus::ok?IoStatus::invalid_frame:result.io,result.status};
             segments[0].remote=0;count=1;return Dispatch::uncertain;
           }
           collected_prefix+=prefix;
           for(std::size_t i=consumed;i<count;++i)segments[i-consumed]=segments[i];
           count-=consumed;
           if(result.status!=MemoryStatus::ok&&result.status!=MemoryStatus::not_ready){
             reply={IoStatus::ok,result.status};
             if(count){segments[0].remote=0;count=1;}
             return Dispatch::uncertain;
           }
           if(consumed)continue;
           // First ID was explicitly not-ready, not consumed. Use existing
           // bounded singleton polling; no busy-loop of batch calls.
         }
       }
       try{reply=collect(part.remote,part.bytes,deadline);}catch(...){reply={IoStatus::error};}
       if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok||reply.data.size()!=part.bytes){
         if(reply.io!=IoStatus::ok||(reply.status==MemoryStatus::ok&&reply.data.size()!=part.bytes)){
           // The server may already have consumed this ticket. Never retry
           // an unknown collection. Keep only an uncollectable suffix marker.
           segments[0].remote=0;count=1;
           if(reply.io==IoStatus::ok)reply.io=IoStatus::invalid_frame;
         }
         return Dispatch::uncertain;
       }
       std::memcpy(scratch.data()+part.offset,reply.data.data(),part.bytes);
       collected_prefix+=part.bytes;
       for(std::size_t j=1;j<count;++j)segments[j-1]=segments[j];
       --count;
     }
   }
   return Dispatch::submitted;
 }
 template<class Ledger,class Ticket>
 bool import(Ledger& ledger,Ticket ticket)noexcept{
   if(!count&&!collected_prefix)return false;
   if(streaming&&!ledger.adopt_streaming_writeback(ticket,std::move(scratch),collected_prefix))return false;
   for(std::size_t i=0;i<count;++i){
     const auto& s=segments[i];
     if(!ledger.append_writeback(ticket,s.offset,s.bytes,s.remote))return false;
   }
   return true;
 }
};
}
