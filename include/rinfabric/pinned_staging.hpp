// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <cstring>
namespace rinfabric {
class PinnedBudget {
 std::atomic<std::size_t> used_{0};
public:
 static constexpr std::size_t chunk=1024*1024,limit=64*chunk;
 bool reserve()noexcept{
   auto n=used_.load();
   while(n<=limit-chunk){if(used_.compare_exchange_weak(n,n+chunk))return true;}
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
 explicit PinnedSessionBudget(PinnedBudget& global):global_(global){}
 PinnedSessionBudget(const PinnedSessionBudget&)=delete;
 PinnedSessionBudget& operator=(const PinnedSessionBudget&)=delete;
 bool reserve()noexcept{
   if(used_>=limit||!global_.reserve())return false;
   used_+=PinnedBudget::chunk;return true;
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
