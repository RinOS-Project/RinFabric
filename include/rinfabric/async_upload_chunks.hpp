// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
namespace rinfabric {
// The callback must only acknowledge successfully queued bytes. Never resend
// a failed or ambiguous chunk. The caller supplies one absolute RPC deadline.
inline constexpr std::size_t async_upload_chunk_bytes=1024*1024;
inline constexpr std::size_t async_upload_max_chunks=8;
constexpr std::size_t async_upload_chunk_limit(std::uint32_t frame)noexcept{
 return frame>24?std::min<std::size_t>(frame-24,async_upload_chunk_bytes):0;
}
constexpr std::size_t async_download_chunk_limit(std::uint32_t frame)noexcept{
 return frame>4?std::min<std::size_t>(frame-4,async_upload_chunk_bytes):0;
}
constexpr std::size_t async_chunk_count(std::size_t bytes,std::size_t chunk)noexcept{
 return chunk&&bytes?1+(bytes-1)/chunk:0;
}
constexpr bool async_upload_fits(std::size_t bytes,std::size_t chunk)noexcept{
 auto count=async_chunk_count(bytes,chunk);return count&&count<=async_upload_max_chunks;
}
template<class Submit> std::uint64_t submit_upload_chunks(std::uint64_t offset,std::span<const std::uint8_t> data,std::size_t chunk,Submit&& submit){
 if(!async_upload_fits(data.size(),chunk)||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)return 0;
 std::uint64_t acknowledged=0;
 while(!data.empty()){
   auto n=std::min(data.size(),chunk);
   if(!submit(offset+acknowledged,data.first(n)))break;
   acknowledged+=n;data=data.subspan(n);
 }
 return acknowledged;
}
}
