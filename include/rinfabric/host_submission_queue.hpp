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
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <locale>
#include <rinfabric/memory_rpc.hpp>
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
 struct BatchItem {
   SubmissionCommand command;
   std::shared_ptr<MemoryReply> reply;
 };
 using BatchSend=std::function<MemoryReply(std::span<const SubmissionCommand>,
     std::span<SubmissionResult>,Clock::time_point)>;
 struct Receipt {
   Admission admission=Admission::invalid;
   std::uint64_t id=0;
   std::future<Outcome> result;
 };
 static constexpr std::size_t capacity=64;
 struct Metrics {
   std::uint64_t accepted=0,claimed=0,eligible_dispatched=0,batch_groups=0,batch_jobs=0,single_jobs=0;
   std::array<std::uint64_t,5> admissions{},outcomes{};
   std::uint64_t wait_total_ns=0,wait_max_ns=0,busy_ns=0,lifetime_ns=0;
   std::size_t outstanding=0,peak_outstanding=0,charged_bytes=0,peak_charged_bytes=0,byte_limit=0;
   std::string json()const{
     std::ostringstream out;out.imbue(std::locale::classic());out<<"{\"schema\":1";
     auto field=[&](const char* name,std::uint64_t value){out<<",\""<<name<<"\":"<<value;};
     field("accepted",accepted);field("claimed",claimed);field("eligible_dispatched",eligible_dispatched);
     field("batch_groups",batch_groups);field("batch_jobs",batch_jobs);field("single_jobs",single_jobs);
     field("wait_total_ns",wait_total_ns);field("wait_max_ns",wait_max_ns);field("busy_ns",busy_ns);field("lifetime_ns",lifetime_ns);
     field("outstanding",outstanding);field("peak_outstanding",peak_outstanding);field("capacity",capacity);
     field("charged_bytes",charged_bytes);field("peak_charged_bytes",peak_charged_bytes);field("byte_limit",byte_limit);
     auto vector=[&](const char* name,const auto& values){out<<",\""<<name<<"\":[";for(std::size_t i=0;i<values.size();++i){if(i)out<<',';out<<values[i];}out<<']';};
     vector("admissions",admissions);vector("outcomes",outcomes);out<<'}';return out.str();
   }
 };
private:
 struct Job {
   std::uint64_t id=0;
   std::size_t bytes=0;
   Clock::time_point deadline{},enqueued{};
   Task task;
   std::optional<BatchItem> batch;
   std::promise<Outcome> promise;
 };
 mutable std::mutex mutex_;
 std::condition_variable ready_;
 std::array<std::optional<Job>,capacity> queued_{};
 std::size_t bytes_=0, outstanding_=0;
 const std::size_t byte_limit_;
 const bool stop_on_failure_;
 const std::size_t batch_limit_;
 const BatchSend batch_send_;
 const std::size_t batch_frame_;
 const bool batch_v2_;
 std::uint64_t next_=1;
 bool closing_=false;
 Metrics metrics_{};
 const Clock::time_point created_=Clock::now();
 const bool report_metrics_=[] {const auto* v=std::getenv("RINFABRIC_RPC_METRICS");return v&&std::strcmp(v,"1")==0;}();
 std::thread worker_;
 static std::uint64_t elapsed(Clock::time_point start)noexcept{
   return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count());
 }
 // Called under mutex, once per claimed job (including expired/cancelled).
 void record_claim(const Job& job){
   auto ns=elapsed(job.enqueued);++metrics_.claimed;metrics_.wait_total_ns+=ns;
   metrics_.wait_max_ns=std::max(metrics_.wait_max_ns,ns);
 }
 void record_dispatch(std::size_t count,bool eligible){
   std::lock_guard lock(mutex_);
   if(eligible)metrics_.eligible_dispatched+=count;
   if(count>1){++metrics_.batch_groups;metrics_.batch_jobs+=count;}
   else ++metrics_.single_jobs;
 }
 void record_busy(Clock::time_point start){
   auto ns=elapsed(start);std::lock_guard lock(mutex_);metrics_.busy_ns+=ns;
 }
 // Called under mutex. Monotonic IDs preserve FIFO even across holes.
 std::optional<Job>* oldest(){
   auto* first=static_cast<std::optional<Job>*>(nullptr);
   for(auto& slot:queued_)if(slot&&(!first||slot->id<(*first)->id))first=&slot;
   return first;
 }
 std::optional<Job> take_oldest(){
   auto* first=oldest();
   if(!first)return {};
   auto job=std::move(*first);first->reset();record_claim(*job);return job;
 }
 // Only invoked with a claimed contiguous prefix of at least two jobs.
 // The transport validates the complete result vector before returning ok.
 void run_batch(std::span<std::optional<Job>> jobs){
   std::array<SubmissionCommand,submission_batch_limit> commands{};
   std::array<SubmissionResult,submission_batch_limit> results{};
   std::array<Outcome,submission_batch_limit> outcomes{};
   outcomes.fill(Outcome::uncertain);
   auto deadline=jobs[0]->deadline;
   for(std::size_t i=0;i<jobs.size();++i){
     commands[i]=jobs[i]->batch->command;
     deadline=std::min(deadline,jobs[i]->deadline);
   }
   if(Clock::now()>=deadline){
     // No bytes were sent. Conservatively expire the group at its earliest
     // deadline; no later job may run past the failed prefix.
     outcomes.fill(Outcome::cancelled);outcomes[0]=Outcome::expired;
   }else{
     record_dispatch(jobs.size(),true);const auto start=Clock::now();
     try{
     auto reply=batch_send_(std::span(commands).first(jobs.size()),std::span(results).first(jobs.size()),deadline);
     if(reply.io==IoStatus::ok&&reply.status==MemoryStatus::ok){
       bool stopped=false,valid=true;std::uint64_t last_receipt=0,last_download=0;
       for(std::size_t i=0;i<jobs.size();++i){
         const auto& r=results[i];
         if(stopped){if(r.attempted||r.receipt)valid=false;continue;}
         if(!r.attempted||r.status>MemoryStatus::limit){valid=false;break;}
         if(r.status==MemoryStatus::ok){
           auto& last=commands[i].download_id()?last_download:last_receipt;
           if(bool(r.receipt)!=commands[i].needs_receipt()||(r.receipt&&r.receipt<=last)){valid=false;break;}
           if(r.receipt)last=r.receipt;
         }else{if(r.receipt){valid=false;break;}stopped=true;}
       }
       if(valid)for(std::size_t i=0;i<jobs.size();++i){
         const auto& r=results[i];
         if(!r.attempted){outcomes[i]=Outcome::cancelled;continue;}
         *jobs[i]->batch->reply=MemoryReply{IoStatus::ok,r.status,r.receipt};
         if(r.status==MemoryStatus::ok)outcomes[i]=Outcome::submitted;
         else if((commands[i].op==MemoryOp::copy_async||commands[i].staged())&&
                 (r.status==MemoryStatus::invalid||r.status==MemoryStatus::limit||r.status==MemoryStatus::unavailable))
           outcomes[i]=Outcome::rejected;
         else outcomes[i]=Outcome::uncertain;
       }
     }else for(auto& job:jobs){job->batch->reply->io=reply.io;job->batch->reply->status=reply.status;}
     }catch(...){outcomes.fill(Outcome::uncertain);}
     record_busy(start);
   }
   // Close admission before exposing any result, even the successful prefix.
   for(std::size_t i=0;i<jobs.size();++i)if(outcomes[i]!=Outcome::submitted){request_stop();break;}
   for(std::size_t i=0;i<jobs.size();++i)finish(*jobs[i],outcomes[i]);
 }
 bool has_queued()const noexcept{
   for(const auto& slot:queued_)if(slot)return true;
   return false;
 }
 void finish(Job& job,Outcome outcome){
   // Destroy owned payload/leases outside the queue lock, before making
   // their quota available to another submitter.
   job.task={};job.batch.reset();
   {
     std::lock_guard lock(mutex_);
     bytes_-=job.bytes;--outstanding_;++metrics_.outcomes[static_cast<std::size_t>(outcome)];
   }
   job.promise.set_value(outcome);
 }
 void run(){
   for(;;){
     std::optional<Job> job;
     std::array<std::optional<Job>,submission_batch_limit> group{};
     std::size_t count=0;
     bool cancelled=false;
     {
       std::unique_lock lock(mutex_);
       ready_.wait(lock,[&]{return closing_||has_queued();});
       job=take_oldest();
       if(!job){if(closing_)return;continue;}
       cancelled=closing_;
       // Opportunistically group only already queued eligible commands.
       // Ordinary tasks and expired jobs are FIFO barriers, never bypassed.
       if(!cancelled&&batch_limit_>1&&job->batch&&Clock::now()<job->deadline){
         auto* next=oldest();auto bytes=job->batch->command.wire_bytes(batch_v2_);
         auto fits=[&](std::optional<Job>* candidate){
           return candidate&&(*candidate)->batch&&Clock::now()<(*candidate)->deadline&&
             bytes<=batch_frame_&&(*candidate)->batch->command.wire_bytes(batch_v2_)<=batch_frame_-bytes;
         };
         if(fits(next)){
           group[count++]=std::move(job);
           while(count<batch_limit_){
             next=oldest();if(!fits(next))break;
             bytes+=(*next)->batch->command.wire_bytes(batch_v2_);
             group[count++]=take_oldest();
           }
         }
       }
     }
     if(count){run_batch(std::span(group).first(count));continue;}
     auto outcome=Outcome::cancelled;
     if(!cancelled){
       if(Clock::now()>=job->deadline)outcome=Outcome::expired;
       else{
         // Once claimed for execution, cancel/stop cannot revoke this job.
         // Exceptions are ambiguous delivery, never permission to retry.
         outcome=Outcome::uncertain;
         record_dispatch(1,bool(job->batch));const auto start=Clock::now();
         try{
           switch(job->task()){
             case Dispatch::submitted:outcome=Outcome::submitted;break;
             case Dispatch::rejected:outcome=Outcome::rejected;break;
             case Dispatch::uncertain:break;
           }
         }catch(...){}
         record_busy(start);
       }
     }
     // Close admission before publishing the first failure; the single
     // executor will cancel every unclaimed successor without dispatching it.
     if(stop_on_failure_&&outcome!=Outcome::submitted)request_stop();
     finish(*job,outcome);
   }
 }
public:
 explicit HostSubmissionQueue(std::size_t byte_limit,bool stop_on_failure=false,std::size_t batch_limit=0,BatchSend send={},std::size_t batch_frame=static_cast<std::size_t>(-1),bool batch_v2=false):
   byte_limit_(byte_limit),stop_on_failure_(stop_on_failure),
   batch_limit_(stop_on_failure&&send?std::min(batch_limit,submission_batch_limit):0),
   batch_send_(std::move(send)),batch_frame_(batch_frame),batch_v2_(batch_v2),worker_([this]{run();}){}
 bool batching()const noexcept{return batch_limit_>1;}
 bool batching_kernels()const noexcept{return batching()&&batch_v2_;}
 HostSubmissionQueue(const HostSubmissionQueue&)=delete;
 HostSubmissionQueue& operator=(const HostSubmissionQueue&)=delete;
 ~HostSubmissionQueue(){stop();if(report_metrics_)try{auto json=metrics().json();std::fprintf(stderr,"RINFABRIC_QUEUE_METRICS %s\n",json.c_str());}catch(...){} }
 Metrics metrics()const{
   std::lock_guard lock(mutex_);auto copy=metrics_;copy.outstanding=outstanding_;copy.charged_bytes=bytes_;copy.byte_limit=byte_limit_;copy.lifetime_ns=elapsed(created_);return copy;
 }
 Receipt enqueue(std::size_t bytes,Clock::time_point deadline,Task task,std::optional<BatchItem> batch={}){
   std::lock_guard lock(mutex_);
   auto reject=[&](Admission reason)->Receipt{++metrics_.admissions[static_cast<std::size_t>(reason)];return {reason};};
   if(!task||bytes>byte_limit_||(batch&&!batch->reply))return reject(Admission::invalid);
   if(closing_||!next_)return reject(Admission::closed);
   if(Clock::now()>=deadline)return reject(Admission::expired);
   if(outstanding_==capacity||bytes>byte_limit_-bytes_)return reject(Admission::full);
   for(auto& slot:queued_)if(!slot){
     Job job;job.id=next_;job.bytes=bytes;job.deadline=deadline;job.enqueued=Clock::now();job.task=std::move(task);job.batch=std::move(batch);
     auto future=job.promise.get_future();
     auto id=next_++;slot.emplace(std::move(job));
     bytes_+=bytes;++outstanding_;++metrics_.accepted;++metrics_.admissions[0];
     metrics_.peak_outstanding=std::max(metrics_.peak_outstanding,outstanding_);
     metrics_.peak_charged_bytes=std::max(metrics_.peak_charged_bytes,bytes_);
     ready_.notify_one();return {Admission::accepted,id,std::move(future)};
   }
   return reject(Admission::full);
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
