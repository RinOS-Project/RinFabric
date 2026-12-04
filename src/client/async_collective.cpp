// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/async_collective.hpp>
#include <atomic>
#include <limits>
namespace rinfabric {
namespace {
std::atomic<unsigned> active_jobs{0};
bool admit()noexcept{
  auto n=active_jobs.load();
  while(n<async_collective_limit)if(active_jobs.compare_exchange_weak(n,n+1))return true;
  return false;
}
bool valid_range(const AsyncTensorRange& r)noexcept{
  return r.handle&&r.bytes&&r.bytes<=std::numeric_limits<std::uint64_t>::max()-r.offset;
}
}
AsyncCollectiveJob::~AsyncCollectiveJob(){if(worker_.joinable())worker_.join();}
std::unique_ptr<AsyncCollectiveJob> AsyncCollectiveJob::start(
    Collective coordinator,AsyncCollectiveOp op,std::span<std::unique_ptr<RemoteMemory>> sessions,
    std::span<const AsyncTensorRange> input,std::span<const AsyncTensorRange> output,
    std::size_t root,TcpDeadline deadline,MemoryStatus& status){
  status=MemoryStatus::invalid;
  const auto ranks=sessions.size();
  if(!ranks||ranks>collective_rank_limit)return {};
  switch(op){
    case AsyncCollectiveOp::copy:if(ranks!=2||input.size()!=1||output.size()!=1)return {};break;
    case AsyncCollectiveOp::broadcast:if(input.size()!=ranks||!output.empty()||root>=ranks)return {};break;
    case AsyncCollectiveOp::allgather:case AsyncCollectiveOp::allreduce:case AsyncCollectiveOp::ring:
    case AsyncCollectiveOp::tree:case AsyncCollectiveOp::reduce_scatter:
      if(input.size()!=ranks||output.size()!=ranks)return {};
      break;
    default:return {};
  }
  for(const auto& s:sessions)if(!s)return {};
  for(const auto& r:input)if(!valid_range(r))return {};
  for(const auto& r:output)if(!valid_range(r))return {};
  if(std::chrono::steady_clock::now()>=deadline){status=MemoryStatus::not_ready;return {};}
  std::unique_ptr<AsyncCollectiveJob> job;
  try{job.reset(new AsyncCollectiveJob);}
  catch(...){status=MemoryStatus::limit;return {};}
  if(!admit()){status=MemoryStatus::limit;return {};}
  job->coordinator_=coordinator;job->op_=op;job->ranks_=ranks;job->inputs_=input.size();job->outputs_=output.size();job->root_=root;job->deadline_=deadline;
  for(std::size_t i=0;i<ranks;++i)job->sessions_[i]=std::move(sessions[i]);
  for(std::size_t i=0;i<input.size();++i)job->input_[i]={job->sessions_[i].get(),input[i].handle,input[i].offset,input[i].bytes};
  for(std::size_t i=0;i<output.size();++i)job->output_[i]={job->sessions_[op==AsyncCollectiveOp::copy?1:i].get(),output[i].handle,output[i].offset,output[i].bytes};
  try{job->worker_=std::thread([ptr=job.get()]{ptr->execute();});}
  catch(...){
    for(std::size_t i=0;i<ranks;++i)sessions[i]=std::move(job->sessions_[i]);
    active_jobs.fetch_sub(1);status=MemoryStatus::limit;return {};
  }
  status=MemoryStatus::ok;return job;
}
void AsyncCollectiveJob::execute()noexcept{
  CollectiveResult result{};
  try{
    const auto in=std::span(input_).first(inputs_),out=std::span(output_).first(outputs_);
    if(std::chrono::steady_clock::now()>=deadline_){result.io=IoStatus::timeout;result.status=MemoryStatus::driver_error;}
    else switch(op_){
      case AsyncCollectiveOp::copy:result=coordinator_.copy_between(in[0],out[0],deadline_);break;
      case AsyncCollectiveOp::broadcast:result=coordinator_.broadcast(in,root_,deadline_);break;
      case AsyncCollectiveOp::allgather:result=coordinator_.allgather(in,out,deadline_);break;
      case AsyncCollectiveOp::allreduce:result=coordinator_.allreduce_sum_f32(in,out,deadline_);break;
      case AsyncCollectiveOp::ring:result=coordinator_.allreduce_ring_sum_f32(in,out,deadline_);break;
      case AsyncCollectiveOp::tree:result=coordinator_.allreduce_tree_sum_f32(in,out,deadline_);break;
      case AsyncCollectiveOp::reduce_scatter:result=coordinator_.reduce_scatter_sum_f32(in,out,deadline_);break;
    }
  }catch(...){
    // Unexpected execution exception cannot establish a write prefix.
    result.io=IoStatus::error;result.status=MemoryStatus::driver_error;
    result.write_uncertain=true;
    result.uncertain_ranks=ranks_==64?~std::uint64_t{0}:(std::uint64_t{1}<<ranks_)-1;
    if(op_==AsyncCollectiveOp::copy)result.uncertain_ranks=1;
  }
  {std::lock_guard lock(mutex_);result_=result;active_jobs.fetch_sub(1);}
  cv_.notify_all();
}
std::optional<CollectiveResult> AsyncCollectiveJob::query()const{
  std::lock_guard lock(mutex_);return result_;
}
std::optional<CollectiveResult> AsyncCollectiveJob::wait_until(TcpDeadline d)const{
  std::unique_lock lock(mutex_);cv_.wait_until(lock,d,[&]{return result_.has_value();});return result_;
}
MemoryStatus AsyncCollectiveJob::take_sessions(std::span<std::unique_ptr<RemoteMemory>> out){
  if(taken_||out.size()!=ranks_)return MemoryStatus::invalid;
  for(const auto& s:out)if(s)return MemoryStatus::invalid;
  if(!query())return MemoryStatus::not_ready;
  if(worker_.joinable())worker_.join();
  for(std::size_t i=0;i<ranks_;++i)out[i]=std::move(sessions_[i]);
  taken_=true;return MemoryStatus::ok;
}
}
