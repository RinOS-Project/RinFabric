// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <atomic>
#include <cstdint>
namespace rinfabric {
enum class NcclStage : std::uint8_t {none,initialize,group_initialize,collective,group_collective,close,split,abort};
struct NcclFailure {
 std::uint32_t result=0;
 NcclStage stage=NcclStage::none;
 std::int32_t cuda=-1;
};
// Single atomic snapshot, first failure wins; readers do not own the
// communicator execution lock. No allocations or credential strings.
class NcclDiagnostic {
 std::atomic<std::uint64_t> packed_{0};
public:
 void record(std::uint32_t result,NcclStage stage,std::int32_t cuda=-1)noexcept{
   if(!result||result==7)return;
   const auto value=std::uint64_t(result&0xffffu)|
     (std::uint64_t(stage)<<16)|(std::uint64_t(std::uint32_t(cuda))<<32);
   std::uint64_t empty=0;packed_.compare_exchange_strong(empty,value);
 }
 NcclFailure get()const noexcept{
   const auto value=packed_.load();
   if(!value)return {};
   const auto raw=static_cast<std::uint32_t>(value>>32);
   return {static_cast<std::uint32_t>(value&0xffffu),
     static_cast<NcclStage>((value>>16)&0xffu),raw==0xffffffffu?-1:static_cast<std::int32_t>(raw)};
 }
};
}
