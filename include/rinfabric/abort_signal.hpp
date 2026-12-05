// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <atomic>
#include <cstdint>
#include <array>
#include <mutex>
#include <memory>
namespace rinfabric {
// Immutable group targets, active only while GroupEnd owns all Comm locks.
// Cancel and retirement serialize on a short mutex, never an execution lock.
template<std::size_t Limit> class AbortBatch {
  std::mutex mutex_;
  std::array<std::uint64_t,Limit> targets_;
  bool active_=true;
  std::atomic<bool> requested_{false};
public:
  explicit AbortBatch(std::array<std::uint64_t,Limit> targets):targets_(targets){}
  bool requested()const noexcept{return requested_.load();}
  template<class Cancel> void request(Cancel&& cancel){
    std::lock_guard lock(mutex_);
    if(!active_)return;
    requested_.store(true);
    for(auto id:targets_)if(id)cancel(id);
  }
  void retire(){std::lock_guard lock(mutex_);active_=false;}
};
// A separate cancellation publication channel. Callbacks must be short,
// nonblocking and must not acquire communicator execution locks.
template<std::size_t Limit> class AbortSignal {
  std::atomic<bool> requested_{false};
  std::mutex mutex_;
  std::uint64_t bridge_=0;
  std::shared_ptr<AbortBatch<Limit>> batch_;
public:
  bool requested()const noexcept{return requested_.load();}
  template<class Cancel> void publish(std::uint64_t bridge,Cancel&& cancel){
    std::lock_guard lock(mutex_);bridge_=bridge;
    if(bridge_&&requested())cancel(bridge_);
  }
  template<class Cancel> void attach(std::shared_ptr<AbortBatch<Limit>> batch,Cancel&& cancel){
    std::lock_guard lock(mutex_);batch_=std::move(batch);
    if(batch_&&requested())batch_->request(cancel);
  }
  void detach(){std::lock_guard lock(mutex_);batch_.reset();}
  template<class Cancel> void request(Cancel&& cancel){
    std::lock_guard lock(mutex_);
    requested_.store(true);
    if(bridge_)cancel(bridge_);
    if(batch_)batch_->request(cancel);
  }
};
}
