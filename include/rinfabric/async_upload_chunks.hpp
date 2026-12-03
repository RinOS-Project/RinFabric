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
inline constexpr std::size_t async_stream_upload_max_chunks=1024;
inline constexpr std::size_t async_stream_upload_max_bytes=256ull*1024*1024;
inline constexpr std::size_t async_stream_download_max_bytes=128ull*1024*1024;
inline constexpr std::size_t async_stream_download_max_chunks=512;
// Null means unset; malformed or out-of-range values disable transfers.
constexpr std::size_t parse_async_byte_limit(const char* p,std::size_t maximum)noexcept{
 if(!p||!*p)return maximum;
 std::size_t value=0;
 for(;*p;++p){
   if(*p<'0'||*p>'9')return 0;
   const auto digit=static_cast<std::size_t>(*p-'0');
   if(value>maximum/10||(value==maximum/10&&digit>maximum%10))return 0;
   value=value*10+digit;
 }
 return value;
}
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
constexpr bool async_stream_upload_fits(std::size_t bytes,std::size_t chunk)noexcept{
 auto count=async_chunk_count(bytes,chunk);return bytes<=async_stream_upload_max_bytes&&count&&count<=async_stream_upload_max_chunks;
}
constexpr bool async_stream_download_fits(std::size_t bytes,std::size_t chunk)noexcept{
 auto count=async_chunk_count(bytes,chunk);return bytes<=async_stream_download_max_bytes&&count&&count<=async_stream_download_max_chunks;
}
// Each wave is bounded by an observed credit count. Reserve before sending
// bytes; a zero-credit observation cannot cause a submission.
template<class Credit,class Reserve,class Submit> std::uint64_t submit_upload_waves(std::uint64_t offset,std::span<const std::uint8_t> data,std::size_t chunk,Credit&& credit,Reserve&& reserve,Submit&& submit){
 if(!async_stream_upload_fits(data.size(),chunk)||data.size()>std::numeric_limits<std::uint64_t>::max()-offset)return 0;
 std::uint64_t acknowledged=0;
 while(!data.empty()){
   auto available=credit();if(!available||available>async_upload_max_chunks)break;
   auto count=std::min<std::size_t>(available,async_chunk_count(data.size(),chunk));
   if(!reserve(count))break;
   for(std::size_t i=0;i<count;++i){
     auto n=std::min(data.size(),chunk);
     if(!submit(offset+acknowledged,data.first(n)))return acknowledged;
     acknowledged+=n;data=data.subspan(n);
   }
 }
 return acknowledged;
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
