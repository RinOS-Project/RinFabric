// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/collective.hpp>
#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <memory>
#include <stdexcept>
namespace rinfabric {
struct RendezvousRequest {
  std::uint32_t op=0;
  std::uint64_t bytes=0;
  std::size_t root=0;
  bool operator==(const RendezvousRequest&)const=default;
};
struct RendezvousBuffers {std::uint64_t send=0,recv=0;};
enum class RendezvousCode {executed,invalid,mismatch,timeout,closed,busy,failed};
struct RendezvousResult {RendezvousCode code=RendezvousCode::failed;int backend_status=0;};
// Only the final arriving rank executes; no callbacks under the mutex.
// Each caller retains its round even after the next round starts.
class CollectiveRendezvous {
  struct Round {
    RendezvousRequest request{};
    std::array<RendezvousBuffers,collective_rank_limit> buffers{};
    std::uint64_t arrived=0;
    TcpDeadline deadline{};
    bool executing=false,done=false;
    RendezvousResult result{};
  };
  const std::size_t ranks_;
  const std::uint64_t all_;
  std::mutex mutex_;
  std::condition_variable cv_;
  std::shared_ptr<Round> current_;
  bool closed_=false,poisoned_=false;
  void finish(const std::shared_ptr<Round>& r,RendezvousResult result){
    r->result=result;r->done=true;r->executing=false;
    if(result.code!=RendezvousCode::executed||result.backend_status)poisoned_=true;
    current_.reset();cv_.notify_all();
  }
  template<class Execute>
  RendezvousResult run(std::unique_lock<std::mutex>& lock,const std::shared_ptr<Round>& r,Execute& execute){
    r->executing=true;cv_.notify_all();lock.unlock();
    RendezvousResult result{RendezvousCode::failed,0};
    try{result={RendezvousCode::executed,execute(r->request,std::span(r->buffers).first(ranks_),r->deadline)};}catch(...){}
    lock.lock();finish(r,result);return r->result;
  }
  static std::uint64_t mask(std::size_t n){
    if(!n||n>collective_rank_limit)throw std::invalid_argument("rank count");
    return n==64?~std::uint64_t{0}:(std::uint64_t{1}<<n)-1;
  }
public:
  explicit CollectiveRendezvous(std::size_t ranks):ranks_(ranks),all_(mask(ranks)){}
  CollectiveRendezvous(const CollectiveRendezvous&)=delete;
  bool close(){
    std::lock_guard lock(mutex_);
    if(current_&&current_->executing)return false;
    closed_=true;
    if(current_){auto r=current_;finish(r,{RendezvousCode::closed,0});}
    return true;
  }
  // Atomic complete-rank admission for a single host thread. Never
  // merge with an outstanding individual-rank round: it may belong
  // to another collective invocation, even with identical metadata.
  template<class Execute>
  RendezvousResult submit_group(RendezvousRequest request,std::span<const RendezvousBuffers> buffers,TcpDeadline deadline,Execute&& execute){
    if(buffers.size()!=ranks_)return {RendezvousCode::invalid,0};
    std::unique_lock lock(mutex_);
    if(closed_||poisoned_)return {RendezvousCode::closed,0};
    if(current_)return {RendezvousCode::busy,0};
    if(std::chrono::steady_clock::now()>=deadline)return {RendezvousCode::timeout,0};
    auto r=std::make_shared<Round>();
    r->request=request;r->deadline=deadline;r->arrived=all_;
    std::copy(buffers.begin(),buffers.end(),r->buffers.begin());
    current_=r;
    return run(lock,r,execute);
  }
  template<class Execute>
  RendezvousResult submit(std::size_t rank,RendezvousRequest request,RendezvousBuffers buffers,TcpDeadline deadline,Execute&& execute){
    std::unique_lock lock(mutex_);
    if(rank>=ranks_)return {RendezvousCode::invalid,0};
    if(closed_||poisoned_)return {RendezvousCode::closed,0};
    if(current_&&current_->executing)return {RendezvousCode::busy,0};
    if(!current_){
      current_=std::make_shared<Round>();
      current_->request=request;current_->deadline=deadline;
    }
    auto r=current_;
    r->deadline=std::min(r->deadline,deadline);
    if(std::chrono::steady_clock::now()>=r->deadline){
      finish(r,{RendezvousCode::timeout,0});return r->result;
    }
    const auto bit=std::uint64_t{1}<<rank;
    if((r->arrived&bit)||r->request!=request){
      finish(r,{RendezvousCode::mismatch,0});return r->result;
    }
    r->arrived|=bit;r->buffers[rank]=buffers;
    if(r->arrived==all_)return run(lock,r,execute);
    // Once executing, never return early: buffers may still be in use.
    while(!r->done&&!r->executing){
      if(cv_.wait_until(lock,r->deadline)==std::cv_status::timeout&&!r->done&&!r->executing&&
         std::chrono::steady_clock::now()>=r->deadline)finish(r,{RendezvousCode::timeout,0});
    }
    cv_.wait(lock,[&]{return r->done;});
    return r->result;
  }
};
}
