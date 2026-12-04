// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <cstddef>
namespace rinfabric {
// Single execution lane; the owner must join it before releasing any context
// captured by jobs. Callbacks own their payload/leases, never borrowed spans.
// A submitted result is an enqueue acknowledgement, NOT a GPU completion.
class HostSubmissionQueue {
public:
 using Clock=std::chrono::steady_clock;
 enum class Dispatch {submitted,rejected,uncertain};
 enum class Outcome {submitted,rejected,uncertain,cancelled,expired};
 enum class Admission {accepted,invalid,full,closed,expired};
 using Task=std::function<Dispatch()>;
 struct Receipt {
   Admission admission=Admission::invalid;
   std::uint64_t id=0;
   std::future<Outcome> result;
 };
 static constexpr std::size_t capacity=64;
private:
 struct Job {
   std::uint64_t id=0;
   std::size_t bytes=0;
   Clock::time_point deadline{};
   Task task;
   std::promise<Outcome> promise;
 };
 std::mutex mutex_;
 std::condition_variable ready_;
 std::array<std::optional<Job>,capacity> queued_{};
 std::size_t bytes_=0, outstanding_=0;
 const std::size_t byte_limit_;
 const bool stop_on_failure_;
 std::uint64_t next_=1;
 bool closing_=false;
 std::thread worker_;
 // Called under mutex. Monotonic IDs preserve FIFO even across holes.
 std::optional<Job> take_oldest(){
   auto* first=static_cast<std::optional<Job>*>(nullptr);
   for(auto& slot:queued_)if(slot&&(!first||slot->id<(*first)->id))first=&slot;
   if(!first)return {};
   auto job=std::move(*first);first->reset();return job;
 }
 bool has_queued()const noexcept{
   for(const auto& slot:queued_)if(slot)return true;
   return false;
 }
 void finish(Job& job,Outcome outcome){
   // Destroy owned payload/leases outside the queue lock, before making
   // their quota available to another submitter.
   job.task={};
   {
     std::lock_guard lock(mutex_);
     bytes_-=job.bytes;--outstanding_;
   }
   job.promise.set_value(outcome);
 }
 void run(){
   for(;;){
     std::optional<Job> job;
     bool cancelled=false;
     {
       std::unique_lock lock(mutex_);
       ready_.wait(lock,[&]{return closing_||has_queued();});
       job=take_oldest();
       if(!job){if(closing_)return;continue;}
       cancelled=closing_;
     }
     auto outcome=Outcome::cancelled;
     if(!cancelled){
       if(Clock::now()>=job->deadline)outcome=Outcome::expired;
       else{
         // Once claimed for execution, cancel/stop cannot revoke this job.
         // Exceptions are ambiguous delivery, never permission to retry.
         outcome=Outcome::uncertain;
         try{
           switch(job->task()){
             case Dispatch::submitted:outcome=Outcome::submitted;break;
             case Dispatch::rejected:outcome=Outcome::rejected;break;
             case Dispatch::uncertain:break;
           }
         }catch(...){}
       }
     }
     // Close admission before publishing the first failure; the single
     // executor will cancel every unclaimed successor without dispatching it.
     if(stop_on_failure_&&outcome!=Outcome::submitted)request_stop();
     finish(*job,outcome);
   }
 }
public:
 explicit HostSubmissionQueue(std::size_t byte_limit,bool stop_on_failure=false):byte_limit_(byte_limit),stop_on_failure_(stop_on_failure),worker_([this]{run();}){}
 HostSubmissionQueue(const HostSubmissionQueue&)=delete;
 HostSubmissionQueue& operator=(const HostSubmissionQueue&)=delete;
 ~HostSubmissionQueue(){stop();}
 Receipt enqueue(std::size_t bytes,Clock::time_point deadline,Task task){
   if(!task||bytes>byte_limit_)return {Admission::invalid};
   std::lock_guard lock(mutex_);
   if(closing_||!next_)return {Admission::closed};
   if(Clock::now()>=deadline)return {Admission::expired};
   if(outstanding_==capacity||bytes>byte_limit_-bytes_)return {Admission::full};
   for(auto& slot:queued_)if(!slot){
     Job job;job.id=next_;job.bytes=bytes;job.deadline=deadline;job.task=std::move(task);
     auto future=job.promise.get_future();
     auto id=next_++;slot.emplace(std::move(job));
     bytes_+=bytes;++outstanding_;
     ready_.notify_one();return {Admission::accepted,id,std::move(future)};
   }
   return {Admission::full};
 }
 // Only queued work is cancellable. The executing task owns its result.
 bool cancel(std::uint64_t id){
   std::optional<Job> job;
   {
     std::lock_guard lock(mutex_);
     for(auto& slot:queued_)if(slot&&slot->id==id){
       job=std::move(slot);slot.reset();break;
     }
   }
   if(!job)return false;
   finish(*job,Outcome::cancelled);return true;
 }
 // Nonblocking admission closure. The worker cancels unclaimed jobs.
 void request_stop(){
   {std::lock_guard lock(mutex_);closing_=true;}
   ready_.notify_all();
 }
 // Single external lifecycle owner only; never call stop from a task,
 // while holding a lock needed by the task, or under the Windows loader lock.
 // Running callbacks cannot be interrupted; they must enforce transport limits.
 void stop(){
   request_stop();
   if(worker_.joinable())worker_.join();
 }
};
}
