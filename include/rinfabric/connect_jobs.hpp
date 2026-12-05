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
namespace rinfabric {
// Bounded, consume-once async ownership. A not-ready poll never
// removes a job. Destruction joins all still-owned async workers.
// The caller must ensure worker dependencies outlive this registry.
template<class Result,std::size_t Limit> class ConnectJobs {
  std::mutex mutex_;
  std::uint64_t next_=1;
  std::unordered_map<std::uint64_t,std::future<Result>> jobs_;
public:
  enum class Poll {missing,pending,ready};
  template<class Execute> std::uint64_t start(Execute&& execute){
    std::lock_guard lock(mutex_);
    if(jobs_.size()>=Limit||next_==(std::numeric_limits<std::uint64_t>::max)())return 0;
    const auto id=next_++;
    auto slot=jobs_.try_emplace(id).first;
    try{slot->second=std::async(std::launch::async,std::forward<Execute>(execute));}
    catch(...){jobs_.erase(slot);throw;}
    return id;
  }
  Poll poll(std::uint64_t id,Result& out){
    std::lock_guard lock(mutex_);
    auto it=jobs_.find(id);
    if(it==jobs_.end())return Poll::missing;
    if(it->second.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready)return Poll::pending;
    try{out=it->second.get();}
    catch(...){jobs_.erase(it);throw;}
    jobs_.erase(it);return Poll::ready;
  }
};
}
