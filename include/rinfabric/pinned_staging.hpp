// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <atomic>
#include <array>
#include <mutex>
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
 std::atomic<std::size_t> used_{0},sessions_{0},peak_{0};
 using Clock=std::chrono::steady_clock;
 struct Waiter {const void* owner=nullptr;std::size_t key=0;Clock::time_point expires{};};
 std::mutex admission_;
 std::array<Waiter,64> waiters_{};
 std::size_t waiting_=0;
 void erase(std::size_t i)noexcept{
   for(;i+1<waiting_;++i)waiters_[i]=waiters_[i+1];
   waiters_[--waiting_]={};
 }
 void prune(Clock::time_point now)noexcept{
   for(std::size_t i=0;i<waiting_;)if(now>=waiters_[i].expires)erase(i);else ++i;
 }
 void cancel_locked(const void* owner)noexcept{
   for(std::size_t i=0;i<waiting_;++i)if(waiters_[i].owner==owner){erase(i);break;}
 }
public:
 static constexpr std::size_t chunk=1024*1024,limit=64*chunk;
 void attach()noexcept{sessions_.fetch_add(1);}
 void detach()noexcept{sessions_.fetch_sub(1);}
 std::size_t sessions()const noexcept{return sessions_.load();}
private:
 bool charge(std::size_t chunks)noexcept{
   if(chunks>limit/chunk)return false;
   const auto bytes=chunks*chunk;
   auto n=used_.load();
   while(n<=limit-bytes){if(used_.compare_exchange_weak(n,n+bytes)){
     auto high=peak_.load();while(high<n+bytes&&!peak_.compare_exchange_weak(high,n+bytes)){}
     return true;
   }}
   return false;
 }
public:
 static constexpr auto wait_lifetime=std::chrono::seconds(3);
 bool reserve(std::size_t chunks=1,const void* owner=nullptr)noexcept{
   std::lock_guard lock(admission_);prune(Clock::now());
   if(owner)cancel_locked(owner);
   return (!chunks||!waiting_)&&charge(chunks);
 }
 // No driver calls or capacity waits under the admission lock.
 bool reserve_ordered(const void* owner,std::size_t key,std::size_t chunks,
                      Clock::time_point now=Clock::now())noexcept{
   if(!owner||chunks>limit/chunk)return false;
   std::lock_guard lock(admission_);prune(now);
   std::size_t i=0;
   for(;i<waiting_;++i)if(waiters_[i].owner==owner)break;
   if(i<waiting_&&waiters_[i].key!=key){erase(i);i=waiting_;}
   if(!chunks){cancel_locked(owner);return true;}
   if(i==0&&charge(chunks)){if(waiting_)erase(0);return true;}
   if(i==waiting_&&waiting_<waiters_.size())waiters_[waiting_++]={owner,key,now+wait_lifetime};
   return false;
 }
 void cancel(const void* owner)noexcept{
   std::lock_guard lock(admission_);cancel_locked(owner);
 }
 bool has_waiters(Clock::time_point now=Clock::now())noexcept{
   std::lock_guard lock(admission_);prune(now);return waiting_!=0;
 }
 void release()noexcept{used_.fetch_sub(chunk);}
 std::size_t used()const noexcept{return used_.load();}
 std::size_t peak()const noexcept{return peak_.load();}
};
enum class PinnedAdmission { admitted, quota_limit, contended };
// Owner-thread quota layered over the process-wide atomic budget.
class PinnedSessionBudget {
 PinnedBudget& global_;
 std::size_t used_=0,peak_=0;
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
 ~PinnedSessionBudget(){cancel_wait();global_.detach();}
 PinnedSessionBudget(const PinnedSessionBudget&)=delete;
 PinnedSessionBudget& operator=(const PinnedSessionBudget&)=delete;
 bool reserve(std::size_t chunks=1)noexcept{
   if(chunks>available()/PinnedBudget::chunk){cancel_wait();return false;}
   if(!global_.reserve(chunks,this))return false;
   used_+=chunks*PinnedBudget::chunk;peak_=std::max(peak_,used_);return true;
 }
 PinnedAdmission reserve_ordered_result(std::size_t chunks,std::size_t key)noexcept{
   if(chunks>available()/PinnedBudget::chunk){cancel_wait();return PinnedAdmission::quota_limit;}
   if(!global_.reserve_ordered(this,key,chunks))return PinnedAdmission::contended;
   used_+=chunks*PinnedBudget::chunk;peak_=std::max(peak_,used_);return PinnedAdmission::admitted;
 }
 bool reserve_ordered(std::size_t chunks,std::size_t key)noexcept{
   return reserve_ordered_result(chunks,key)==PinnedAdmission::admitted;
 }
 void cancel_wait()noexcept{global_.cancel(this);}
 void release()noexcept{used_-=PinnedBudget::chunk;global_.release();}
 std::size_t used()const noexcept{return used_;}
 std::size_t peak()const noexcept{return peak_;}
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
