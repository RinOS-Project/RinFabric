// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <atomic>
#include <chrono>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <cstring>
#include <cstdlib>
#include <rinfabric/async_upload_chunks.hpp>
namespace rinfabric {
// Fresh preallocations get a short, non-renewing pressure grace period.
inline bool pinned_idle_reclaimable(std::chrono::steady_clock::duration age,bool reserved,
    std::chrono::seconds timeout,bool pressure) noexcept {
 return age>=timeout||(pressure&&(!reserved||age>=std::chrono::seconds(2)));
}
class PinnedBudget {
 std::atomic<std::size_t> used_{0},sessions_{0};
public:
 static constexpr std::size_t chunk=1024*1024,limit=64*chunk;
 void attach()noexcept{sessions_.fetch_add(1);}
 void detach()noexcept{sessions_.fetch_sub(1);}
 std::size_t sessions()const noexcept{return sessions_.load();}
 bool reserve(std::size_t chunks=1)noexcept{
   if(chunks>limit/chunk)return false;
   const auto bytes=chunks*chunk;
   auto n=used_.load();
   while(n<=limit-bytes){if(used_.compare_exchange_weak(n,n+bytes))return true;}
   return false;
 }
 void release()noexcept{used_.fetch_sub(chunk);}
 std::size_t used()const noexcept{return used_.load();}
};
// Owner-thread quota layered over the process-wide atomic budget.
class PinnedSessionBudget {
 PinnedBudget& global_;
 std::size_t used_=0;
public:
 static constexpr std::size_t limit=16*PinnedBudget::chunk;
 static std::size_t configured_limit()noexcept{
   static const auto value=[](){
     const char* raw=std::getenv("RINFABRIC_PINNED_SESSION_MAX_BYTES");
     if(!raw||!*raw)return limit;
     return parse_async_byte_limit(raw,PinnedBudget::limit)/PinnedBudget::chunk*PinnedBudget::chunk;
   }();
   return value;
 }
 static bool adaptive()noexcept{
   static const bool enabled=[](){const auto* p=std::getenv("RINFABRIC_PINNED_ADAPTIVE");return p&&std::strcmp(p,"1")==0;}();
   return enabled;
 }
 std::size_t effective_limit()const noexcept{
   if(!adaptive())return configured_limit();
   const auto count=std::max<std::size_t>(1,global_.sessions());
   const auto share=std::max<std::size_t>(1,(PinnedBudget::limit/PinnedBudget::chunk)/count)*PinnedBudget::chunk;
   return std::min(configured_limit(),share);
 }
 std::size_t available()const noexcept{const auto cap=effective_limit();return used_<cap?cap-used_:0;}
 explicit PinnedSessionBudget(PinnedBudget& global):global_(global){global_.attach();}
 ~PinnedSessionBudget(){global_.detach();}
 PinnedSessionBudget(const PinnedSessionBudget&)=delete;
 PinnedSessionBudget& operator=(const PinnedSessionBudget&)=delete;
 bool reserve(std::size_t chunks=1)noexcept{
   if(chunks>available()/PinnedBudget::chunk||!global_.reserve(chunks))return false;
   used_+=chunks*PinnedBudget::chunk;return true;
 }
 void release()noexcept{used_-=PinnedBudget::chunk;global_.release();}
 std::size_t used()const noexcept{return used_;}
};
// Single worker-owned staging buffer. Allocation and release callbacks report
// positively confirmed success; failures with a nonnull pointer are retained.
// No destructor guesses whether a failed DMA or driver teardown completed.
template<class Budget=PinnedBudget> class PinnedStaging {
 Budget& budget_;
 void* pointer_=nullptr;
 bool charged_=false,uncertain_=false,free_failed_=false;
public:
 explicit PinnedStaging(Budget& budget):budget_(budget){}
 PinnedStaging(const PinnedStaging&)=delete;
 PinnedStaging& operator=(const PinnedStaging&)=delete;
 template<class Allocate> bool ensure(Allocate&& allocate){
   if(uncertain_||free_failed_)return false;
   if(pointer_)return true;
   if(!budget_.reserve())return false;
   charged_=true;
   if(!allocate(&pointer_)||!pointer_){
     if(pointer_)uncertain_=true;
     else{budget_.release();charged_=false;}
     return false;
   }
   return true;
 }
 std::span<std::uint8_t> bytes()noexcept{
   if(!pointer_||uncertain_||free_failed_)return {};
   return {static_cast<std::uint8_t*>(pointer_),PinnedBudget::chunk};
 }
 void mark_uncertain()noexcept{if(pointer_)uncertain_=true;}
 void confirm_idle()noexcept{uncertain_=false;}
 template<class Free> bool close(Free&& free){
   if(!charged_)return true;
   if(uncertain_||free_failed_||!pointer_)return false;
   if(!free(pointer_)){uncertain_=true;free_failed_=true;return false;}
   pointer_=nullptr;charged_=false;budget_.release();return true;
 }
};
}
