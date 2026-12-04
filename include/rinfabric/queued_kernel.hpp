// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/host_submission_queue.hpp>
#include <rinfabric/memory_rpc.hpp>
namespace rinfabric {
// Fully owned, bounded wire arguments; no caller pointers or CUDA TLS.
// Kernel lifetime after enqueue remains a server-side fence responsibility.
struct QueuedKernel {
 std::uint64_t function=0,stream=0;
 LaunchShape shape{};
 std::array<KernelArg,max_kernel_args> args{};
 std::size_t count=0;
 MemoryReply reply;
 bool prepare(std::uint64_t fn,std::uint64_t st,LaunchShape launch,
              std::span<const KernelArg> input,std::uint32_t features,std::uint32_t frame)noexcept{
   if(!fn||(!st&&!(features&feature_legacy_stream))||
      (features&(feature_sync|feature_kernel))!=(feature_sync|feature_kernel)||
      input.size()>args.size()||frame<48||input.size()>(frame-48)/20||launch.shared_bytes>98304)return false;
   std::uint64_t threads=1;
   for(unsigned i=0;i<3;++i){
     if(!launch.grid[i]||!launch.block[i]||launch.block[i]>1024||threads>1024/launch.block[i])return false;
     threads*=launch.block[i];
   }
   for(auto a:input){
     switch(a.kind){
       case ArgKind::buffer:if(!a.value)return false;break;
       case ArgKind::u8:if(!(features&feature_small_scalar)||a.offset||a.value>0xffu)return false;break;
       case ArgKind::u16:if(!(features&feature_small_scalar)||a.offset||a.value>0xffffu)return false;break;
       case ArgKind::u32:if(a.offset||a.value>0xffffffffu)return false;break;
       case ArgKind::u64:if(a.offset)return false;break;
       default:return false;
     }
   }
   function=fn;stream=st;shape=launch;count=input.size();
   std::copy(input.begin(),input.end(),args.begin());return true;
 }
 template<class Send> HostSubmissionQueue::Dispatch dispatch(Send&& send){
   reply=send(function,stream,shape,std::span<const KernelArg>(args).first(count));
   // Preserve existing launch uncertainty policy: a backend error may be
   // asynchronous, so never allow the remaining queue to execute on error.
   return reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok?
     HostSubmissionQueue::Dispatch::submitted:HostSubmissionQueue::Dispatch::uncertain;
 }
};
}
