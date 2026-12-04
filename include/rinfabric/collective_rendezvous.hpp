// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/collective.hpp>
#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <memory>
#include <optional>
#include <functional>
#include <stdexcept>
namespace rinfabric {
struct RendezvousRequest {
  std::uint32_t op=0;
  std::uint64_t bytes=0;
  std::size_t root=0;
  bool operator==(const RendezvousRequest&)const=default;
};
// Stream is an opaque caller-local token; zero selects the legacy
// context-fenced operation. Never transmit this token to the server.
struct RendezvousBuffers {std::uint64_t send=0,recv=0;std::uintptr_t stream=0;};
enum class RendezvousCode {executed,invalid,mismatch,timeout,closed,busy,failed};
struct RendezvousResult {RendezvousCode code=RendezvousCode::failed;int backend_status=0;};
// Bounded rank-wise staging for one communicator. Calls may arrive
// rank-major or operation-major; ordinal order per rank is authoritative.
// Any malformed addition invalidates the entire batch before execution.
inline constexpr std::size_t collective_batch_limit=16;
class CollectiveBatch {
public:
  struct Operation {
    RendezvousRequest request{};
    std::array<RendezvousBuffers,collective_rank_limit> buffers{};
    std::uint64_t arrived=0;
    bool explicit_stream=false;
  };
private:
  std::size_t ranks_=0,count_=0;
  std::array<std::size_t,collective_rank_limit> next_{};
  std::array<Operation,collective_batch_limit> operations_{};
  bool invalid_=false;
public:
  explicit CollectiveBatch(std::size_t ranks):ranks_(ranks){
    if(!ranks||ranks>collective_rank_limit)invalid_=true;
  }
  void reject()noexcept{invalid_=true;}
  bool add(std::size_t rank,RendezvousRequest req,RendezvousBuffers buffers,std::size_t* ordinal=nullptr)noexcept{
    if(invalid_||rank>=ranks_||next_[rank]>=collective_batch_limit||req.op>3||
       !req.bytes||req.bytes>~std::uint64_t{0}/ranks_||req.root>=ranks_||
       (req.op!=0&&req.root)||(req.op>=2&&req.bytes%4)||!buffers.recv||
       (req.op!=0&&!buffers.send)||(req.op==0&&rank==req.root&&buffers.send!=buffers.recv)){
      reject();return false;
    }
    auto& op=operations_[next_[rank]];
    const bool explicit_stream=buffers.stream!=0;
    if(op.arrived&&(op.request!=req||op.explicit_stream!=explicit_stream)){reject();return false;}
    op.request=req;op.explicit_stream=explicit_stream;
    op.buffers[rank]=buffers;op.arrived|=std::uint64_t{1}<<rank;
    if(ordinal)*ordinal=next_[rank];
    count_=std::max(count_,++next_[rank]);return true;
  }
  bool complete()const noexcept{
    if(invalid_)return false;
    for(std::size_t i=0;i<ranks_;++i)if(next_[i]!=count_)return false;
    return true;
  }
  std::size_t ranks()const noexcept{return ranks_;}
  std::size_t size()const noexcept{return count_;}
  const Operation& operation(std::size_t i)const noexcept{return operations_[i];}
};
// Nested group scopes share one staging batch. A nested scope may
// narrow the enclosing communicator restriction, never widen it.
// Only the outermost End is allowed to submit work.
inline constexpr std::size_t collective_group_depth_limit=8;
class CollectiveGroupScopes {
  std::array<std::uint64_t,collective_group_depth_limit> scopes_{};
  std::size_t depth_=1;
public:
  explicit CollectiveGroupScopes(std::uint64_t comm=0)noexcept{scopes_[0]=comm;}
  std::size_t depth()const noexcept{return depth_;}
  bool permits(std::uint64_t comm)const noexcept{
    return comm&&(!scopes_[depth_-1]||scopes_[depth_-1]==comm);
  }
  bool push(std::uint64_t comm)noexcept{
    if(depth_==scopes_.size()||(comm&&!permits(comm)))return false;
    const auto effective=comm?comm:scopes_[depth_-1];
    scopes_[depth_++]=effective;return true;
  }
  bool pop_inner()noexcept{
    if(depth_==1)return false;
    --depth_;return true;
  }
};
// One thread's bounded staging across several communicators. Order is
// the first appearance of each (communicator, per-rank ordinal).
inline constexpr std::size_t collective_multi_limit=4;
class CollectiveMultiBatch {
public:
  struct Step {std::size_t slot=0,ordinal=0;};
private:
  struct Slot {std::uint64_t id=0;std::optional<CollectiveBatch> batch;};
  std::array<Slot,collective_multi_limit> slots_{};
  std::array<Step,collective_multi_limit*collective_batch_limit> order_{};
  std::size_t groups_=0,count_=0;
  bool invalid_=false;
public:
  void reject()noexcept{invalid_=true;}
  bool add(std::uint64_t id,std::size_t ranks,std::size_t rank,RendezvousRequest req,
           RendezvousBuffers buffers,std::size_t* sequence=nullptr)noexcept{
    if(invalid_||!id){reject();return false;}
    std::size_t slot=0;while(slot<groups_&&slots_[slot].id!=id)++slot;
    if(slot==groups_){
      if(groups_==slots_.size()){reject();return false;}
      slots_[slot].id=id;slots_[slot].batch.emplace(ranks);++groups_;
    }
    auto& batch=*slots_[slot].batch;
    std::size_t ordinal=0;
    if(batch.ranks()!=ranks||!batch.add(rank,req,buffers,&ordinal)){reject();return false;}
    std::size_t i=0;while(i<count_&&(order_[i].slot!=slot||order_[i].ordinal!=ordinal))++i;
    if(i==count_){if(count_==order_.size()){reject();return false;}order_[count_++]={slot,ordinal};}
    if(sequence)*sequence=i;
    return true;
  }
  bool complete()const noexcept{
    if(invalid_)return false;
    for(std::size_t i=0;i<groups_;++i)if(!slots_[i].batch->complete())return false;
    return true;
  }
  bool valid()const noexcept{return !invalid_;}
  std::size_t groups()const noexcept{return groups_;}
  std::size_t size()const noexcept{return count_;}
  std::uint64_t id(std::size_t i)const noexcept{return slots_[i].id;}
  const CollectiveBatch& batch(std::size_t i)const noexcept{return *slots_[i].batch;}
  Step step(std::size_t i)const noexcept{return order_[i];}
};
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
  bool closed_=false,poisoned_=false,reserved_=false;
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
    if(reserved_||(current_&&current_->executing))return false;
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
    if(reserved_||current_)return {RendezvousCode::busy,0};
    if(std::chrono::steady_clock::now()>=deadline)return {RendezvousCode::timeout,0};
    auto r=std::make_shared<Round>();
    r->request=request;r->deadline=deadline;r->arrived=all_;
    std::copy(buffers.begin(),buffers.end(),r->buffers.begin());
    current_=r;
    return run(lock,r,execute);
  }
  // Reserve the communicator for the complete batch. Never merge
  // with individual calls or expose an admission gap between operations.
  // Positive completion prefix is returned even if a later operation
  // fails. Execution failure poisons the communicator; no replay.
  template<class Execute>
  RendezvousResult submit_batch(const CollectiveBatch& batch,TcpDeadline deadline,std::size_t& completed,Execute&& execute){
    completed=0;
    if(batch.ranks()!=ranks_||!batch.complete())return {RendezvousCode::invalid,0};
    std::unique_lock lock(mutex_);
    if(closed_||poisoned_)return {RendezvousCode::closed,0};
    if(reserved_||current_)return {RendezvousCode::busy,0};
    if(std::chrono::steady_clock::now()>=deadline)return {RendezvousCode::timeout,0};
    if(!batch.size())return {RendezvousCode::executed,0};
    auto r=std::make_shared<Round>();r->executing=true;r->deadline=deadline;current_=r;
    lock.unlock();
    RendezvousResult result{RendezvousCode::executed,0};
    try{
      for(std::size_t i=0;i<batch.size();++i){
        if(std::chrono::steady_clock::now()>=deadline){result={RendezvousCode::timeout,0};break;}
        const auto& op=batch.operation(i);
        result.backend_status=execute(op.request,std::span(op.buffers).first(ranks_),deadline);
        if(result.backend_status)break;
        ++completed;
      }
    }catch(...){result={RendezvousCode::failed,0};}
    lock.lock();finish(r,result);return result;
  }
  // All-or-none admission across communicators. Acquire mutexes in a
  // stable total order, then publish every reservation before any
  // callback runs. No communicator mutex is held during GPU execution.
  template<class Execute>
  static RendezvousResult submit_multi(const CollectiveMultiBatch& batch,
      std::span<CollectiveRendezvous* const> groups,TcpDeadline deadline,std::size_t& completed,Execute&& execute){
    completed=0;
    if(!batch.complete()||groups.size()!=batch.groups())return {RendezvousCode::invalid,0};
    std::array<CollectiveRendezvous*,collective_multi_limit> ordered{};
    for(std::size_t i=0;i<groups.size();++i){
      if(!groups[i]||groups[i]->ranks_!=batch.batch(i).ranks())return {RendezvousCode::invalid,0};
      for(std::size_t j=0;j<i;++j)if(groups[i]==groups[j])return {RendezvousCode::invalid,0};
      ordered[i]=groups[i];
    }
    std::sort(ordered.begin(),ordered.begin()+groups.size(),std::less<CollectiveRendezvous*>{});
    std::array<std::unique_lock<std::mutex>,collective_multi_limit> locks{};
    for(std::size_t i=0;i<groups.size();++i)locks[i]=std::unique_lock(ordered[i]->mutex_);
    for(auto* g:groups){
      if(g->closed_||g->poisoned_)return {RendezvousCode::closed,0};
      if(g->reserved_||g->current_)return {RendezvousCode::busy,0};
    }
    if(std::chrono::steady_clock::now()>=deadline)return {RendezvousCode::timeout,0};
    for(auto* g:groups)g->reserved_=true;
    for(std::size_t i=0;i<groups.size();++i)locks[i].unlock();
    RendezvousResult result{RendezvousCode::executed,0};
    try{
      for(std::size_t i=0;i<batch.size();++i){
        if(std::chrono::steady_clock::now()>=deadline){result={RendezvousCode::timeout,0};break;}
        auto step=batch.step(i);const auto& b=batch.batch(step.slot);const auto& op=b.operation(step.ordinal);
        result.backend_status=execute(step.slot,op.request,std::span(op.buffers).first(b.ranks()),deadline);
        if(result.backend_status)break;
        ++completed;
      }
    }catch(...){result={RendezvousCode::failed,0};}
    // Reacquire every lock before releasing any reservation, so a
    // competing group cannot observe a partially released batch.
    for(std::size_t i=0;i<groups.size();++i)locks[i].lock();
    for(auto* g:groups){
      if(result.code!=RendezvousCode::executed||result.backend_status)g->poisoned_=true;
      g->reserved_=false;g->cv_.notify_all();
    }
    return result;
  }
  template<class Execute>
  RendezvousResult submit(std::size_t rank,RendezvousRequest request,RendezvousBuffers buffers,TcpDeadline deadline,Execute&& execute){
    std::unique_lock lock(mutex_);
    if(rank>=ranks_)return {RendezvousCode::invalid,0};
    if(closed_||poisoned_)return {RendezvousCode::closed,0};
    if(reserved_||(current_&&current_->executing))return {RendezvousCode::busy,0};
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
