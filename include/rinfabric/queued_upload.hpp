// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/host_submission_queue.hpp>
#include <rinfabric/memory_rpc.hpp>
#include <vector>
namespace rinfabric {
// The caller reserves a bounded byte budget before construction. The worker
// reads owned bytes and writes private receipts, never the transfer ledger.
struct QueuedUpload {
 const std::vector<std::uint8_t> data;
 std::vector<std::uint64_t> receipts;
 TransferResult result;
 QueuedUpload(std::span<const std::uint8_t> source,std::size_t count)
   :data(source.begin(),source.end()),receipts(count){}
 template<class Send> HostSubmissionQueue::Dispatch dispatch(Send&& send){
   using Dispatch=HostSubmissionQueue::Dispatch;
   result=send(std::span<const std::uint8_t>(data),std::span<std::uint64_t>(receipts));
   if(result.io!=IoStatus::ok)return Dispatch::uncertain;
   if(result.status==MemoryStatus::ok&&result.completed==data.size()){
     // Malformed positive receipts must stop the suffix at the worker, not
     // only later when the caller finalizes the future.
     if(receipts.empty()){result.io=IoStatus::invalid_frame;return Dispatch::uncertain;}
     for(std::size_t i=0;i<receipts.size();++i)
       if(!receipts[i]||(i&&receipts[i]<=receipts[i-1])){
         result.io=IoStatus::invalid_frame;return Dispatch::uncertain;
       }
     return Dispatch::submitted;
   }
   if(!result.completed&&(result.status==MemoryStatus::invalid||result.status==MemoryStatus::limit||result.status==MemoryStatus::unavailable))
     return Dispatch::rejected;
   return Dispatch::uncertain;
 }
};
}
