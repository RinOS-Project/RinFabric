// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <future>
#include <utility>
#include <mutex>
#include <unordered_map>
#include <limits>
#include <cstdint>
#include <cstddef>
#include <chrono>
#include <functional>
namespace rinfabric {
// Bounded, consume-once async ownership. A not-ready poll never
// removes a job. Destruction joins all still-owned async workers.
// The caller must ensure worker dependencies outlive this registry.
template<class Result,std::size_t Limit> class ConnectJobs {
  std::mutex mutex_;
  std::uint64_t next_=1;
  struct Job {std::future<Result> future;std::function<void()> cancel;};
  std::unordered_map<std::uint64_t,Job> jobs_;
public:
  enum class Poll {missing,pending,ready};
  template<class Execute> std::uint64_t start(Execute&& execute,std::function<void()> cancel={}){
    std::lock_guard lock(mutex_);
    if(jobs_.size()>=Limit||next_==(std::numeric_limits<std::uint64_t>::max)())return 0;
    const auto id=next_++;
    auto slot=jobs_.try_emplace(id).first;
    try{slot->second.cancel=std::move(cancel);slot->second.future=std::async(std::launch::async,std::forward<Execute>(execute));}
    catch(...){jobs_.erase(slot);throw;}
    return id;
  }
  // Callback must be nonblocking and must not reenter this registry.
  bool cancel(std::uint64_t id){
    std::lock_guard lock(mutex_);
    auto it=jobs_.find(id);if(it==jobs_.end())return false;
    if(it->second.cancel)it->second.cancel();
    return true;
  }
  Poll poll(std::uint64_t id,Result& out){
    std::lock_guard lock(mutex_);
    auto it=jobs_.find(id);
    if(it==jobs_.end())return Poll::missing;
    if(it->second.future.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready)return Poll::pending;
    try{out=it->second.future.get();}
    catch(...){jobs_.erase(it);throw;}
    jobs_.erase(it);return Poll::ready;
  }
};
}
