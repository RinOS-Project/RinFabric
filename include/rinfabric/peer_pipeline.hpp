// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
#include <algorithm>
namespace rinfabric {
inline constexpr std::size_t peer_pipeline_chunk=256*1024;
inline constexpr std::size_t peer_pipeline_workspace=2*peer_pipeline_chunk;
// Owner-only bounded ping-pong. submit queues one DtoH, fence positively
// confirms it, and consume synchronously uses the OTHER half. On sink
// failure or exception, drain the queued DMA before returning. DMA
// callbacks own quarantine on failed submission/fence and must not throw.
// No unavailability after the first submission, and no network retry.
template<class Submit,class Fence,class Consume>
MemoryStatus peer_download_pingpong(std::span<std::uint8_t> storage,std::size_t n,
                                   Submit&& submit,Fence&& fence,Consume&& consume){
  if(n<=peer_pipeline_chunk||storage.size()<peer_pipeline_workspace)return MemoryStatus::unavailable;
  std::size_t offset=0,slot=0;
  auto span_at=[&](std::size_t i,std::size_t off){
    return storage.subspan(i*peer_pipeline_chunk,std::min(peer_pipeline_chunk,n-off));
  };
  if(submit(offset,span_at(slot,offset))!=MemoryStatus::ok)return MemoryStatus::driver_error;
  for(;;){
    if(fence()!=MemoryStatus::ok)return MemoryStatus::driver_error;
    auto ready=span_at(slot,offset);
    const auto next=offset+ready.size();
    const bool more=next<n;
    if(more&&submit(next,span_at(slot^1,next))!=MemoryStatus::ok)return MemoryStatus::driver_error;
    bool sent=false;
    try{sent=consume(std::span<const std::uint8_t>(ready));}catch(...){}
    if(!sent){
      if(more)(void)fence(); // failure callback quarantines its storage
      return MemoryStatus::driver_error;
    }
    if(!more)return MemoryStatus::ok;
    offset=next;slot^=1;
  }
}
}
