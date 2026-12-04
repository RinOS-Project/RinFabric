// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/host_submission_queue.hpp>
#include <rinfabric/queued_upload.hpp>
#include <rinfabric/queued_download.hpp>
#include <rinfabric/queued_kernel.hpp>
#include <atomic>
#include <memory>
#include <stdexcept>
#include <vector>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(){
 using Q=HostSubmissionQueue;
 auto deadline=Q::Clock::now()+10s;
 std::promise<void> entered,release;
 auto ready=entered.get_future();auto unblock=release.get_future();
 std::vector<int> order;
 auto q_storage=std::make_unique<Q>(16);auto& q=*q_storage;
 auto first=q.enqueue(8,deadline,[&]{entered.set_value();unblock.wait();order.push_back(1);return Q::Dispatch::submitted;});
 if(first.admission!=Q::Admission::accepted||ready.wait_for(2s)!=std::future_status::ready){release.set_value();return 1;}
 auto task=[&]{order.push_back(2);return Q::Dispatch::submitted;};
 auto cancelled=q.enqueue(4,deadline,task);
 auto second=q.enqueue(4,deadline,[&]{order.push_back(3);return Q::Dispatch::rejected;});
 bool ok=cancelled.admission==Q::Admission::accepted&&second.admission==Q::Admission::accepted&&
         q.enqueue(1,deadline,task).admission==Q::Admission::full&&!q.cancel(first.id)&&
         q.cancel(cancelled.id)&&!q.cancel(cancelled.id)&&cancelled.result.get()==Q::Outcome::cancelled;
 auto third=q.enqueue(4,deadline,[&]()->Q::Dispatch{order.push_back(4);throw std::runtime_error("ambiguous");});
 ok=ok&&third.admission==Q::Admission::accepted&&first.id<cancelled.id&&cancelled.id<second.id&&second.id<third.id;
 release.set_value();
 if(!ok)return 2;
 if(first.result.get()!=Q::Outcome::submitted||second.result.get()!=Q::Outcome::rejected||third.result.get()!=Q::Outcome::uncertain||
    order!=std::vector<int>{1,3,4})return 3;
 if(q.enqueue(17,deadline,task).admission!=Q::Admission::invalid||
    q.enqueue(1,Q::Clock::now(),task).admission!=Q::Admission::expired)return 4;
 // Fill by count even with zero byte control operations. Running work counts.
 std::promise<void> entered2,release2;
 auto ready2=entered2.get_future();auto unblock2=release2.get_future();
 auto running=q.enqueue(0,deadline,[&]{entered2.set_value();unblock2.wait();return Q::Dispatch::submitted;});
 if(running.admission!=Q::Admission::accepted||ready2.wait_for(2s)!=std::future_status::ready){release2.set_value();return 5;}
 std::array<Q::Receipt,Q::capacity-1> pending;
 bool filled=true;
 for(auto& r:pending){r=q.enqueue(0,deadline,task);filled=filled&&r.admission==Q::Admission::accepted;}
 filled=filled&&q.enqueue(0,deadline,task).admission==Q::Admission::full;
 q.request_stop();
 filled=filled&&q.enqueue(0,deadline,task).admission==Q::Admission::closed;
 release2.set_value();q.stop();
 if(!filled||running.result.get()!=Q::Outcome::submitted)return 6;
 for(auto& r:pending)if(r.result.get()!=Q::Outcome::cancelled)return 7;
 if(order!=std::vector<int>{1,3,4})return 8;
 // A queued deadline expires without invoking its callback.
 auto expiry_storage=std::make_unique<Q>(8);auto& expiry=*expiry_storage;
 std::promise<void> entered3,release3;
 auto ready3=entered3.get_future();auto unblock3=release3.get_future();
 auto block=expiry.enqueue(1,deadline,[&]{entered3.set_value();unblock3.wait();return Q::Dispatch::submitted;});
 if(block.admission!=Q::Admission::accepted||ready3.wait_for(2s)!=std::future_status::ready){release3.set_value();return 9;}
 std::atomic<bool> ran=false;
 const auto cutoff=Q::Clock::now()+100ms;
 auto late=expiry.enqueue(1,cutoff,[&]{ran=true;return Q::Dispatch::submitted;});
 std::this_thread::sleep_until(cutoff+5ms);release3.set_value();
 if(late.admission!=Q::Admission::accepted||block.result.get()!=Q::Outcome::submitted||
    late.result.get()!=Q::Outcome::expired||ran)return 10;
 // Fail-stop lanes must not dispatch a suffix after a definite rejection,
 // an uncertain delivery or a queue deadline. First hold the executor so
 // both successor jobs are certainly admitted before the failure.
 for(auto failure:{Q::Outcome::rejected,Q::Outcome::uncertain,Q::Outcome::expired}){
   auto lane_storage=std::make_unique<Q>(0,true);auto& lane=*lane_storage;
   std::promise<void> started,go;
   auto started_future=started.get_future();auto go_future=go.get_future();
   auto end=Q::Clock::now()+5s;
   auto head=lane.enqueue(0,end,[&]{started.set_value();go_future.wait();return Q::Dispatch::submitted;});
   if(head.admission!=Q::Admission::accepted||started_future.wait_for(2s)!=std::future_status::ready){go.set_value();return 11;}
   std::atomic<unsigned> suffix_calls=0,fail_calls=0;
   auto cutoff=Q::Clock::now()+100ms;
   auto failed=lane.enqueue(0,failure==Q::Outcome::expired?cutoff:end,[&]{
     ++fail_calls;return failure==Q::Outcome::rejected?Q::Dispatch::rejected:Q::Dispatch::uncertain;
   });
   auto suffix=lane.enqueue(0,end,[&]{++suffix_calls;return Q::Dispatch::submitted;});
   if(failure==Q::Outcome::expired)std::this_thread::sleep_until(cutoff+5ms);
   go.set_value();
   if(head.result.get()!=Q::Outcome::submitted||failed.admission!=Q::Admission::accepted||
      suffix.admission!=Q::Admission::accepted||failed.result.get()!=failure||
      suffix.result.get()!=Q::Outcome::cancelled||suffix_calls||
      fail_calls!=(failure==Q::Outcome::expired?0u:1u))return 12;
   if(lane.enqueue(0,end,task).admission!=Q::Admission::closed)return 13;
 }
 // A queued upload owns its immutable input, and only a full positive
 // acknowledgement with valid receipts permits the dependent suffix.
 {
   std::array<std::uint8_t,8> source{1,2,3,4,5,6,7,8};
   auto upload=std::make_shared<QueuedUpload>(source,2);
   source.fill(0);
   auto lane_storage=std::make_unique<Q>(8,true);auto& lane=*lane_storage;
   auto sent=lane.enqueue(8,Q::Clock::now()+5s,[upload]{
     return upload->dispatch([](auto data,auto ids){
       if(data[0]!=1||data[7]!=8||ids.size()!=2)return TransferResult{IoStatus::error};
       ids[0]=12;ids[1]=13;return TransferResult{IoStatus::ok,MemoryStatus::ok,data.size()};
     });
   });
   if(sent.admission!=Q::Admission::accepted||sent.result.get()!=Q::Outcome::submitted||
      upload->receipts[0]!=12||upload->receipts[1]!=13)return 14;
 }
 for(auto result:{TransferResult{IoStatus::ok,MemoryStatus::limit,0},
                  TransferResult{IoStatus::ok,MemoryStatus::limit,4},
                  TransferResult{IoStatus::error,MemoryStatus::invalid,0},
                  TransferResult{IoStatus::ok,MemoryStatus::ok,8}}){
   std::array<std::uint8_t,8> data{};
   QueuedUpload upload(data,2);
   auto outcome=upload.dispatch([&](auto,auto ids){
     // Even a full success with duplicate receipts is ambiguous.
     ids[0]=9;ids[1]=9;return result;
   });
   const auto expected=result.io==IoStatus::ok&&result.status==MemoryStatus::limit&&!result.completed?
     Q::Dispatch::rejected:Q::Dispatch::uncertain;
   if(outcome!=expected)return 15;
 }
 // Reservation failure never issues DMA; partial/ambiguous replies
 // retain only known metadata and stop the suffix.
 for(unsigned mode=0;mode<7;++mode){
   QueuedDownload download;
   unsigned sends=0,reserves=0;
   auto outcome=download.dispatch(10,4,Q::Clock::now()+5s,[&](auto n){
     ++reserves;
     return MemoryReply{IoStatus::ok,(n!=3||mode==1)?MemoryStatus::limit:MemoryStatus::ok};
   },[&](auto offset,auto n)->MemoryReply{
     ++sends;
     if(offset!=4*(sends-1)||n!=(sends==3?2u:4u))return {IoStatus::error};
     if(mode==6)return {IoStatus::ok,MemoryStatus::invalid};
     if(sends==2){
       if(mode==2)return {IoStatus::ok,MemoryStatus::limit};
       if(mode==3)return {IoStatus::error};
       if(mode==4)return {IoStatus::ok,MemoryStatus::ok,1};
       if(mode==5)throw std::runtime_error("lost response");
     }
     return {IoStatus::ok,MemoryStatus::ok,sends};
   });
   if(reserves!=1)return 16;
   if(mode==0){
     if(outcome!=Q::Dispatch::submitted||sends!=3||download.count!=3||download.acknowledged!=10||
        download.segments[2].offset!=8||download.segments[2].bytes!=2)return 17;
   }else if(mode==1||mode==6){
     if(outcome!=Q::Dispatch::rejected||sends!=(mode==6?1u:0u)||download.count)return 18;
   }else{
     if(outcome!=Q::Dispatch::uncertain||sends!=2||download.acknowledged!=4||
        download.count!=(mode==2?1u:2u)||download.segments[0].remote!=1||
        (mode!=2&&download.segments[1].remote))return 19;
   }
 }
 // Launch arguments are owned by value and validated before dispatch.
 {
   QueuedKernel job;
   constexpr auto features=feature_sync|feature_kernel|feature_legacy_stream;
   LaunchShape shape{{1,1,1},{32,1,1},0};
   std::array<KernelArg,2> args{{{ArgKind::buffer,7,4},{ArgKind::u32,42,0}}};
   if(job.prepare(8,0,shape,args,features,87)||!job.prepare(8,0,shape,args,features,88))return 20;
   args[0].value=0;args[1].value=99;
   auto outcome=job.dispatch([](auto fn,auto stream,auto launch,auto owned)->MemoryReply{
     if(fn!=8||stream||launch.block[0]!=32||owned.size()!=2||owned[0].value!=7||
        owned[0].offset!=4||owned[1].value!=42)return {IoStatus::error};
     return {IoStatus::ok,MemoryStatus::ok};
   });
   if(outcome!=Q::Dispatch::submitted)return 21;
   if(job.dispatch([](auto,auto,auto,auto){return MemoryReply{IoStatus::ok,MemoryStatus::driver_error};})!=Q::Dispatch::uncertain)return 22;
   shape.block={1024,2,1};
   if(job.prepare(8,0,shape,args,features,1024))return 23;
   shape.block={1,1,1};args[0]={ArgKind::u8,1,0};
   if(job.prepare(8,0,shape,args,features,1024))return 24;
 }
 // Deterministically queue a contiguous prefix behind a blocked worker.
 // Mixed ordinary jobs split groups; a failed batch never dispatches suffix.
 for(unsigned mode=0;mode<3;++mode){
   std::promise<void> entered,release;
   auto started=entered.get_future();auto go=release.get_future();
   std::vector<unsigned> groups;unsigned direct=0;
   auto end=Q::Clock::now()+5s,early=end-1s;
   auto lane_storage=std::make_unique<Q>(0,true,3,[&](auto commands,auto results,auto deadline)->MemoryReply{
     groups.push_back(static_cast<unsigned>(commands.size()));
     if(groups.size()==1){
       if(commands.size()!=3||deadline!=early||commands[0].op!=MemoryOp::copy_async||
          commands[1].op!=MemoryOp::event_record||commands[2].op!=MemoryOp::stream_wait_event)return {IoStatus::error};
       if(mode==2)return {IoStatus::error};
       results[0]={true,MemoryStatus::ok,1};
       results[1]={true,mode==1?MemoryStatus::driver_error:MemoryStatus::ok,0};
       if(mode==0)results[2]={true,MemoryStatus::ok,0};
     }else{
       for(auto& r:results)r={true,MemoryStatus::ok,0};
     }
     return {IoStatus::ok,MemoryStatus::ok};
   });auto& lane=*lane_storage;
   auto head=lane.enqueue(0,end,[&]{entered.set_value();go.wait();return Q::Dispatch::submitted;});
   if(head.admission!=Q::Admission::accepted||started.wait_for(2s)!=std::future_status::ready){release.set_value();return 25;}
   auto single=[&]{++direct;return Q::Dispatch::submitted;};
   std::array commands{SubmissionCommand::copy(1,0,2,0,8,0),SubmissionCommand::record(3,0),
     SubmissionCommand::wait(0,3),SubmissionCommand::record(4,0),SubmissionCommand::wait(0,4)};
   std::array<std::shared_ptr<MemoryReply>,5> replies;
   std::array<Q::Receipt,5> jobs;
   for(unsigned i=0;i<3;++i){
     replies[i]=std::make_shared<MemoryReply>();
     jobs[i]=lane.enqueue(0,i==1?early:end,single,Q::BatchItem{commands[i],replies[i]});
   }
   auto barrier=lane.enqueue(0,end,single);
   for(unsigned i=3;i<5;++i){
     replies[i]=std::make_shared<MemoryReply>();
     jobs[i]=lane.enqueue(0,end,single,Q::BatchItem{commands[i],replies[i]});
   }
   release.set_value();
   if(head.result.get()!=Q::Outcome::submitted||barrier.admission!=Q::Admission::accepted)return 26;
   for(auto& j:jobs)if(j.admission!=Q::Admission::accepted)return 27;
   if(!mode){
     for(auto& j:jobs)if(j.result.get()!=Q::Outcome::submitted)return 28;
     if(barrier.result.get()!=Q::Outcome::submitted||groups!=std::vector<unsigned>{3,2}||direct!=1||replies[0]->handle!=1)return 29;
   }else{
     if(jobs[0].result.get()!=(mode==1?Q::Outcome::submitted:Q::Outcome::uncertain)||
        jobs[1].result.get()!=Q::Outcome::uncertain||
        jobs[2].result.get()!=(mode==1?Q::Outcome::cancelled:Q::Outcome::uncertain)||
        barrier.result.get()!=Q::Outcome::cancelled||jobs[3].result.get()!=Q::Outcome::cancelled||
        jobs[4].result.get()!=Q::Outcome::cancelled||groups!=std::vector<unsigned>{3}||direct)return 30;
   }
 }
 // Byte-aware grouping must not exceed the negotiated frame. Kernel
 // arguments are owned by value, and a kernel is not a copy receipt.
 {
   std::promise<void> entered,release;auto started=entered.get_future();auto go=release.get_future();
   unsigned calls=0,singles=0;auto end=Q::Clock::now()+5s;
   auto lane_storage=std::make_unique<Q>(0,true,16,[&](auto cmds,auto out,auto)->MemoryReply{
     ++calls;
     if(cmds.size()!=2||cmds[0].op!=MemoryOp::kernel_launch||cmds[0].args[0].value!=42||
        cmds[1].op!=MemoryOp::event_record)return {IoStatus::error};
     for(auto& r:out)r={true,MemoryStatus::ok,0};
     return {IoStatus::ok,MemoryStatus::ok};
   },132,true);auto& lane=*lane_storage;
   auto head=lane.enqueue(0,end,[&]{entered.set_value();go.wait();return Q::Dispatch::submitted;});
   if(head.admission!=Q::Admission::accepted||started.wait_for(2s)!=std::future_status::ready){release.set_value();return 31;}
   std::array<KernelArg,1> args{{{ArgKind::u32,42,0}}};
   auto kernel=SubmissionCommand::kernel(1,0,{{1,1,1},{1,1,1},0},args);
   auto direct=[&]{++singles;return Q::Dispatch::submitted;};
   auto make=[&](SubmissionCommand cmd){return lane.enqueue(0,end,direct,Q::BatchItem{std::move(cmd),std::make_shared<MemoryReply>()});};
   if(!kernel){release.set_value();return 32;}
   auto k=make(*kernel);args[0].value=99;
   auto e=make(SubmissionCommand::record(2,0)),w=make(SubmissionCommand::wait(0,2));
   release.set_value();
   if(head.result.get()!=Q::Outcome::submitted||k.result.get()!=Q::Outcome::submitted||
      e.result.get()!=Q::Outcome::submitted||w.result.get()!=Q::Outcome::submitted||calls!=1||singles!=1)return 33;
 }
 // Staged commands share a batch, but download collection IDs occupy
 // a separate namespace from exact copy/upload completion receipts.
 {
   std::promise<void> entered,release;auto started=entered.get_future();auto go=release.get_future();
   auto end=Q::Clock::now()+5s;unsigned sends=0;
   auto lane_storage=std::make_unique<Q>(16,true,16,[&](auto cmds,auto out,auto)->MemoryReply{
     ++sends;
     if(cmds.size()!=3||!cmds[0].upload_data||cmds[0].upload_data->at(0)!=7||
        !cmds[1].download_id()||cmds[2].op!=MemoryOp::copy_async)return {IoStatus::error};
     out[0]={true,MemoryStatus::ok,9};out[1]={true,MemoryStatus::ok,1};out[2]={true,MemoryStatus::ok,10};
     return {IoStatus::ok,MemoryStatus::ok};
   },256,true);auto& lane=*lane_storage;
   auto head=lane.enqueue(0,end,[&]{entered.set_value();go.wait();return Q::Dispatch::submitted;});
   if(head.admission!=Q::Admission::accepted||started.wait_for(2s)!=std::future_status::ready){release.set_value();return 34;}
   auto bytes=std::make_shared<const std::vector<std::uint8_t>>(8,7);
   auto u=std::make_shared<MemoryReply>(),d=std::make_shared<MemoryReply>(),c=std::make_shared<MemoryReply>();
   auto never=[](){return Q::Dispatch::uncertain;};
   auto a=lane.enqueue(8,end,never,Q::BatchItem{SubmissionCommand::upload(1,0,0,bytes),u});
   auto b=lane.enqueue(0,end,never,Q::BatchItem{SubmissionCommand::download(1,0,8,0),d});
   auto t=lane.enqueue(0,end,never,Q::BatchItem{SubmissionCommand::copy(2,0,1,0,8,0),c});
   bytes.reset();release.set_value();
   if(head.result.get()!=Q::Outcome::submitted||a.result.get()!=Q::Outcome::submitted||
      b.result.get()!=Q::Outcome::submitted||t.result.get()!=Q::Outcome::submitted||
      sends!=1||u->handle!=9||d->handle!=1||c->handle!=10)return 35;
   QueuedDownload download;download.batch_bytes=8;
   if(!download.accept_batch(d->handle)||download.count!=1||download.segments[0].remote!=1||
      download.segments[0].bytes!=8||download.accept_batch(2))return 36;
 }
 // Wave results preserve only a positively validated prefix; a lost
 // second RPC must never resend or release the unconfirmed destination.
 for(unsigned mode=0;mode<4;++mode){
   auto data=std::make_shared<const std::vector<std::uint8_t>>(20,7);
   std::array<std::uint64_t,5> ids{};unsigned calls=0;
   auto result=submit_staged_waves(1,10,0,20,4,72,data,ids,Q::Clock::now()+5s,
     [&](auto cmds,auto out,auto)->MemoryReply{
       ++calls;
       if(cmds.size()!=(calls==3?1u:2u)||cmds[0].words[1]!=10+(calls-1)*8||
          cmds[0].upload_payload().size()!=4||cmds[0].upload_payload().data()!=data->data()+(calls-1)*8)
         return {IoStatus::error};
       if(calls==2&&mode==1)return {IoStatus::error};
       for(std::size_t i=0;i<out.size();++i)out[i]={true,MemoryStatus::ok,(calls-1)*2+i+1};
       if(calls==2&&mode==2)out[1]={true,MemoryStatus::limit,0};
       if(calls==2&&mode==3)out[0].receipt=2;
       return {IoStatus::ok,MemoryStatus::ok};
     });
   if(!mode){
     if(result.io!=IoStatus::ok||result.status!=MemoryStatus::ok||result.completed!=20||calls!=3||ids[4]!=5)return 37;
   }else if(mode==2){
     if(result.io!=IoStatus::ok||result.status!=MemoryStatus::limit||result.completed!=12||calls!=2||ids[2]!=3||ids[3])return 38;
   }else if(result.io==IoStatus::ok||result.completed!=8||calls!=2||ids[2])return 39;
 }
 {
   QueuedDownload download;
   auto outcome=download.dispatch_waves(1,0,0,12,4,80,Q::Clock::now()+5s,
     [calls=0u](auto,auto out,auto)mutable->MemoryReply{
       if(++calls==2)return {IoStatus::error};
       out[0]={true,MemoryStatus::ok,5};out[1]={true,MemoryStatus::ok,6};return {IoStatus::ok,MemoryStatus::ok};
     });
   if(outcome!=Q::Dispatch::uncertain||download.acknowledged!=8||download.count!=3||
      download.segments[0].remote!=5||download.segments[2].offset!=8||download.segments[2].remote)return 40;
 }
 if(!staged_wave_fits(20,4,72,false)||staged_wave_fits(20,4,71,false)||
    !staged_wave_fits(12,4,80,true)||staged_wave_fits(12,4,79,true))return 41;
 // Deterministic queue metrics: hold the worker, fill quota, cancel a job,
 // form one batch, then dispatch a singleton past a nonbatch barrier.
 {
   std::promise<void> entered,release;auto started=entered.get_future();auto go=release.get_future();
   auto end=Q::Clock::now()+5s;
   auto lane_storage=std::make_unique<Q>(16,true,16,[](auto cmds,auto out,auto)->MemoryReply{
     if(cmds.size()!=2)return {IoStatus::error};
     for(auto& result:out)result={true,MemoryStatus::ok,0};
     return {IoStatus::ok,MemoryStatus::ok};
   });auto& lane=*lane_storage;
   auto head=lane.enqueue(4,end,[&]{entered.set_value();go.wait();return Q::Dispatch::submitted;});
   if(head.admission!=Q::Admission::accepted||started.wait_for(2s)!=std::future_status::ready){release.set_value();return 42;}
   auto task=[](){return Q::Dispatch::submitted;};
   auto put=[&](std::uint64_t event){return lane.enqueue(4,end,task,Q::BatchItem{SubmissionCommand::record(event,0),std::make_shared<MemoryReply>()});};
   auto a=put(1),b=put(2),cancelled=put(3);
   auto full=lane.enqueue(1,end,task);
   auto before=lane.metrics();
   auto cancelled_ok=lane.cancel(cancelled.id);
   auto barrier=lane.enqueue(0,end,task),single=put(4);
   release.set_value();
   if(a.admission!=Q::Admission::accepted||b.admission!=Q::Admission::accepted||
      cancelled.admission!=Q::Admission::accepted||!cancelled_ok||full.admission!=Q::Admission::full||
      barrier.admission!=Q::Admission::accepted||single.admission!=Q::Admission::accepted||
      before.accepted!=4||before.outstanding!=4||before.charged_bytes!=16||before.peak_charged_bytes!=16)return 43;
   if(head.result.get()!=Q::Outcome::submitted||a.result.get()!=Q::Outcome::submitted||b.result.get()!=Q::Outcome::submitted||
      cancelled.result.get()!=Q::Outcome::cancelled||barrier.result.get()!=Q::Outcome::submitted||single.result.get()!=Q::Outcome::submitted)return 44;
   lane.stop();
   auto m=lane.metrics();
   if(m.accepted!=6||m.claimed!=5||m.batch_groups!=1||m.batch_jobs!=2||m.eligible_dispatched!=3||
      m.single_jobs!=3||m.outstanding||m.charged_bytes||m.peak_outstanding!=5||m.peak_charged_bytes!=16||
      m.admissions[0]!=6||m.admissions[2]!=1||m.outcomes[0]!=5||m.outcomes[3]!=1||
      m.wait_max_ns>m.wait_total_ns||m.busy_ns>m.lifetime_ns)return 45;
 }
 return 0;
}
