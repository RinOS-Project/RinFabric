// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <cstdint>
#include <cstddef>
#include <span>
#include <vector>
#include <limits>
namespace rinfabric {
inline constexpr std::size_t staging_limit=1024*1024;
enum class StagedStatus {ok,invalid,read_failed,write_failed};
struct StagedResult {StagedStatus status;std::uint64_t completed;};
// Both complete ranges must have been validated by the caller.
// On failure, completed counts acknowledged destination bytes, not a guarantee
// that no other bytes changed. Never retry an uncertain write.
template<class Read,class Write>
StagedResult staged_copy(std::uint64_t dst,std::uint64_t src,std::uint64_t bytes,Read&& read,Write&& write){
 if(bytes>std::numeric_limits<std::uint64_t>::max()-src||bytes>std::numeric_limits<std::uint64_t>::max()-dst)return {StagedStatus::invalid,0};
 if(!bytes)return {StagedStatus::ok,0};
 std::vector<std::uint8_t> staging(static_cast<std::size_t>(std::min<std::uint64_t>(bytes,staging_limit)));
 std::uint64_t done=0;
 while(done<bytes){
   auto n=static_cast<std::size_t>(std::min<std::uint64_t>(bytes-done,staging.size()));
   auto chunk=std::span<std::uint8_t>(staging).first(n);
   if(!read(src+done,chunk))return {StagedStatus::read_failed,done};
   if(!write(dst+done,std::span<const std::uint8_t>(chunk)))return {StagedStatus::write_failed,done};
   done+=n;
 }
 return {StagedStatus::ok,done};
}
}
