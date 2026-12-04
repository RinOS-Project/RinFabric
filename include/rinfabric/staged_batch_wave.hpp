// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory_rpc.hpp>
#include <rinfabric/async_upload_chunks.hpp>
namespace rinfabric {
// Preserve logical chunk boundaries and preallocated receipt slots.
inline bool staged_wave_fits(std::size_t bytes,std::size_t chunk,std::size_t frame,bool download)noexcept{
 if(!chunk||bytes<=chunk||frame<4+2*submission_result_bytes)return false;
 const auto second=std::min(chunk,bytes-chunk);
 return download?frame>=80:frame>=64&&chunk<=frame-64&&second<=frame-64-chunk;
}
// Bounded RPCs, server-side reservation per record. Never replay failures.
template<class Send>
TransferResult submit_staged_waves(std::uint64_t allocation,std::uint64_t offset,std::uint64_t stream,
 std::size_t bytes,std::size_t chunk,std::size_t frame,
 std::shared_ptr<const std::vector<std::uint8_t>> upload,
 std::span<std::uint64_t> ids,TcpDeadline deadline,Send&& send){
 const bool download=!upload;
 std::fill(ids.begin(),ids.end(),0);
 if(!allocation||!chunk||chunk>async_upload_chunk_bytes||!bytes||
    bytes>std::numeric_limits<std::uint64_t>::max()-offset||
    ids.size()!=async_chunk_count(bytes,chunk)||ids.size()>async_stream_upload_max_chunks||
    (!download&&upload->size()!=bytes)||(download&&ids.size()>async_upload_max_chunks))
   return {IoStatus::ok,MemoryStatus::invalid,0};
 TransferResult result{IoStatus::ok,MemoryStatus::ok,0};
 std::size_t index=0;std::uint64_t last=0;
 while(result.completed<bytes){
   if(std::chrono::steady_clock::now()>=deadline){result.status=MemoryStatus::limit;return result;}
   std::array<SubmissionCommand,async_upload_max_chunks> commands{};
   std::array<SubmissionResult,async_upload_max_chunks> replies{};
   std::array<std::size_t,async_upload_max_chunks> sizes{};
   std::size_t count=0,used=0,at=static_cast<std::size_t>(result.completed);
   while(at<bytes&&count<commands.size()&&4+(count+1)*submission_result_bytes<=frame){
     auto n=std::min(chunk,bytes-at);
     auto command=download?SubmissionCommand::download(allocation,offset+at,n,stream):
       SubmissionCommand::upload_slice(allocation,offset+at,stream,upload,at,n);
     auto wire=command.wire_bytes(true);
     if(wire>frame-used)break;
     commands[count]=std::move(command);sizes[count++]=n;used+=wire;at+=n;
   }
   if(!count){result.status=MemoryStatus::invalid;return result;}
   MemoryReply reply;
   try{reply=send(std::span(commands).first(count),std::span(replies).first(count),deadline);}
   catch(...){result.io=IoStatus::error;result.status=MemoryStatus::driver_error;return result;}
   // Outer failure proves nothing about individual execution.
   if(reply.io!=IoStatus::ok||reply.status!=MemoryStatus::ok){
     result.io=reply.io==IoStatus::ok?IoStatus::invalid_frame:reply.io;
     result.status=reply.status;return result;
   }
   // Validate the whole vector and cross-wave receipt monotonicity.
   bool stopped=false;auto previous=last;
   for(std::size_t i=0;i<count;++i){
     const auto& r=replies[i];
     if(stopped){
       if(r.attempted||r.receipt){result.io=IoStatus::invalid_frame;return result;}
     }else if(!r.attempted||r.status>MemoryStatus::limit||
       (r.status==MemoryStatus::ok?(!r.receipt||r.receipt<=previous):bool(r.receipt))){
       result.io=IoStatus::invalid_frame;return result;
     }else if(r.status==MemoryStatus::ok)previous=r.receipt;
     else stopped=true;
   }
   for(std::size_t i=0;i<count;++i){
     const auto& r=replies[i];
     if(r.status!=MemoryStatus::ok){result.status=r.status;return result;}
     ids[index++]=last=r.receipt;result.completed+=sizes[i];
   }
 }
 return result;
}
}
