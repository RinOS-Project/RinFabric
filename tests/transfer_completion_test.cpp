// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/transfer_completion.hpp>
#include <rinfabric/queued_download.hpp>
#include <rinfabric/queued_event.hpp>
#include <rinfabric/native_completion_events.hpp>
#include <thread>
#include <barrier>
#include <memory>
using namespace rinfabric;
int main(){
 HostAllocations hosts;
 DeviceLeases devices;
 // Context ledgers contain large fixed dependency tables. Allocate them
 // as production contexts do, instead of accumulating a Windows 1 MiB stack frame.
 auto tracker_storage=std::make_unique<TransferCompletion>();auto& tracker=*tracker_storage;
 unsigned char buffer[32]{};
 auto entry=hosts.reserve(1,sizeof(buffer));if(!entry)return 1;entry->pointer=buffer;
 auto resolve=[](std::uint64_t p,std::uint64_t)->std::optional<std::uint64_t>{return p;};
 auto make=[&](std::uint64_t p){
   return TransferCompletion::Resources{hosts.acquire(1,buffer,32),devices.acquire(p,32,resolve),{}};
 };
 auto a=tracker.reserve(CompletionStream::object(1),make(4096)),b=tracker.reserve(CompletionStream::object(2),make(8192)),c=tracker.reserve(CompletionStream::object(1),make(12288));
 if(!a||!b||!c||entry->leases!=3||hosts.release(*entry)||tracker.empty())return 2;
 if(tracker.confirm(*a)||!tracker.submitted(*a)||tracker.cancel_unsubmitted(*a)||!tracker.uncertain(*b))return 3;
 if(tracker.confirm_stream(CompletionStream::object(1))!=1||devices.busy(4096)||!devices.busy(8192)||!devices.busy(12288)||entry->leases!=2)return 4;
 if(!tracker.pending_stream(CompletionStream::object(1))||!tracker.pending_stream(CompletionStream::object(2))||!tracker.cancel_unsubmitted(*c))return 5;
 if(tracker.confirm(*a)||tracker.cancel_unsubmitted(*b)||!tracker.confirm(*b)||!tracker.empty()||!devices.empty()||entry->leases)return 6;
 auto d=tracker.reserve(CompletionStream::object(3),make(4096));if(!d)return 7;
 tracker.mark_uncertain();if(tracker.cancel_unsubmitted(*d)||!devices.busy(4096)||hosts.release(*entry))return 8;
 if(tracker.confirm_context()!=1||!tracker.empty()||!devices.empty())return 9;
 std::array<TransferCompletion::Ticket,TransferCompletion::capacity> tickets;
 for(auto& t:tickets){auto v=tracker.reserve(CompletionStream::object(4),make(4096));if(!v)return 10;t=*v;}
 auto overflow=make(8192);if(tracker.reserve(CompletionStream::object(4),std::move(overflow))||!overflow.source||!overflow.host)return 11;
 if(tracker.confirm_context()!=0)return 12;
 for(auto t:tickets)if(!tracker.submitted(t))return 13;
 if(tracker.confirm_context()!=tickets.size()||!tracker.empty()||devices.busy(4096)||!devices.busy(8192))return 14;
 overflow.source.reset();overflow.host.reset();
 auto legacy=tracker.reserve(CompletionStream::legacy(),make(4096));
 auto thread=tracker.reserve(CompletionStream::thread(1),make(8192));
 auto object=tracker.reserve(CompletionStream::object(1),make(12288));
 if(!legacy||!thread||!object||!tracker.submitted(*legacy)||!tracker.submitted(*thread)||!tracker.submitted(*object))return 16;
 if(tracker.confirm_stream(CompletionStream::thread(1))!=1||!devices.busy(4096)||devices.busy(8192)||!devices.busy(12288))return 17;
 if(tracker.confirm_stream(CompletionStream::legacy())!=1||tracker.confirm_context()!=1)return 18;
 auto invalid=make(4096);if(tracker.reserve(CompletionStream{},std::move(invalid)))return 19;
 invalid.source.reset();invalid.host.reset();
 auto stream=CompletionStream::object(11),other=CompletionStream::object(12);
 auto before=tracker.reserve(stream,make(4096));if(!before||!tracker.submitted(*before))return 20;
 auto fence=tracker.snapshot(stream);
 auto after=tracker.reserve(stream,make(8192)),independent=tracker.reserve(other,make(12288));
 if(!after||!independent||!tracker.submitted(*after)||!tracker.uncertain(*independent))return 21;
 if(tracker.confirm_event(fence)!=1||devices.busy(4096)||!devices.busy(8192)||!devices.busy(12288))return 22;
 if(tracker.confirm_event(fence)!=0)return 23;
 // Re-record on another stream must not retire the old stream's later work.
 fence=tracker.snapshot(other);
 if(tracker.confirm_event(fence)!=1||!devices.busy(8192)||devices.busy(12288))return 24;
 auto reserved=tracker.reserve(stream,make(4096));if(!reserved)return 25;
 if(tracker.confirm_event(tracker.snapshot(stream))!=1||!devices.busy(4096))return 26;
 if(!tracker.cancel_unsubmitted(*reserved)||!tracker.empty())return 27;
 auto wb=tracker.reserve(stream,make(4096));if(!wb||!tracker.prepare_writeback(*wb,buffer,16)||!tracker.set_remote_ticket(*wb,99)||!tracker.submitted(*wb))return 28;
 if(!tracker.overlaps_writeback(buffer+15,1)||tracker.overlaps_writeback(buffer+16,1)||!tracker.writebacks_on_other_stream(other))return 29;
 if(tracker.confirm_context()||tracker.confirm(*wb)||!devices.busy(4096))return 30;
 if(!tracker.collect_writebacks(tracker.snapshot(other),[](auto,auto,auto){return false;}))return 31;
 if(tracker.collect_writebacks(tracker.snapshot(stream),[](auto,auto,auto){return false;})||!tracker.has_writebacks())return 32;
 if(!tracker.collect_writebacks(tracker.snapshot(stream),[&](auto id,void* p,auto n){return id==99&&p==buffer&&n==16;})||tracker.has_writebacks())return 33;
 if(tracker.confirm_context()!=1)return 34;
 auto x=tracker.reserve(stream,make(4096));if(!x||!tracker.prepare_writeback(*x,buffer,8)||!tracker.set_remote_ticket(*x,100)||!tracker.submitted(*x))return 35;
 auto recorded=tracker.snapshot_dependencies(stream);
 auto wait=tracker.prepare_wait(other);if(!wait)return 36;
 tracker.publish_wait(*wait,other,recorded);
 auto later=tracker.reserve(stream,make(8192));if(!later||!tracker.prepare_writeback(*later,buffer+8,8)||!tracker.set_remote_ticket(*later,101)||!tracker.submitted(*later))return 37;
 auto third=CompletionStream::object(13);
 auto transitive=tracker.snapshot_dependencies(other);
 auto wait2=tracker.prepare_wait(third);if(!wait2)return 38;
 tracker.publish_wait(*wait2,third,transitive);
 auto covered=tracker.snapshot_dependencies(third);
 if(!covered.contains(x->value)||covered.contains(later->value))return 39;
 if(!tracker.collect_dependencies(covered,[](auto id,auto,auto){return id==100;}))return 40;
 if(!tracker.has_writebacks()||tracker.overlaps_writeback(buffer,8)||!tracker.overlaps_writeback(buffer+8,8))return 41;
 if(tracker.confirm_context()!=1||!devices.busy(8192))return 42;
 if(!tracker.collect_writebacks(std::nullopt,[](auto id,auto,auto){return id==101;})||tracker.confirm_context()!=1)return 43;
 auto first=tracker.reserve(stream,make(4096));if(!first||!tracker.submitted(*first))return 44;
 auto legacy_plan=tracker.prepare_command(CompletionStream::legacy());if(!legacy_plan||!legacy_plan->tickets.contains(first->value))return 45;
 tracker.publish_command(CompletionStream::legacy(),*legacy_plan);
 auto late=tracker.reserve(stream,make(8192));if(!late||!tracker.submitted(*late))return 46;
 auto blocking_plan=tracker.prepare_command(other);if(!blocking_plan||!blocking_plan->tickets.contains(first->value)||blocking_plan->tickets.contains(late->value))return 47;
 tracker.publish_command(other,*blocking_plan);
 auto legacy_event=tracker.snapshot_dependencies(CompletionStream::legacy());
 if(!legacy_event.contains(first->value)||legacy_event.contains(late->value))return 48;
 auto uncommitted=tracker.prepare_command(CompletionStream::legacy());if(!uncommitted||!uncommitted->tickets.contains(late->value))return 49;
 if(tracker.snapshot_dependencies(CompletionStream::legacy()).contains(late->value))return 50;
 if(tracker.confirm_context()!=2)return 51;
 auto multi=tracker.reserve(stream,make(4096));if(!multi||!tracker.prepare_writeback(*multi,buffer,24))return 52;
 if(!tracker.append_writeback(*multi,0,8,201)||tracker.append_writeback(*multi,9,8,202)||!tracker.append_writeback(*multi,8,8,202)||!tracker.finish_writeback_prefix(*multi,16)||!tracker.submitted(*multi))return 53;
 unsigned collected=0;
 if(tracker.collect_writebacks(std::nullopt,[&](auto id,void* p,auto n){++collected;return id==201&&p==buffer&&n==8;})||collected!=2||tracker.confirm_context())return 54;
 if(!tracker.collect_writebacks(std::nullopt,[&](auto id,void* p,auto n){++collected;return id==202&&p==buffer+8&&n==8;})||collected!=3||tracker.confirm_context()!=1)return 55;
 auto uncertain=tracker.reserve(stream,make(8192));if(!uncertain||!tracker.prepare_writeback(*uncertain,buffer,16)||!tracker.append_writeback(*uncertain,0,8,203)||!tracker.append_writeback(*uncertain,8,8,0)||!tracker.uncertain(*uncertain))return 56;
 if(tracker.collect_writebacks(std::nullopt,[](auto id,auto,auto){return id==203;})||tracker.confirm_context()||!devices.busy(8192))return 57;
 // Unknown segment remains protected until destruction; use a separate
 // tracker for this test so normal cleanup checks remain meaningful.
 {
   HostAllocations staging_hosts;DeviceLeases staging_devices;auto staging_storage=std::make_unique<TransferCompletion>();auto& staging_tracker=*staging_storage;
   unsigned char target[24]{};
   auto host=staging_hosts.reserve(2,sizeof(target));if(!host)return 58;host->pointer=target;
   auto resolve=[](std::uint64_t p,std::uint64_t)->std::optional<std::uint64_t>{return p;};
   auto ticket=staging_tracker.reserve(stream,{staging_hosts.acquire(2,target,sizeof(target)),staging_devices.acquire(4096,sizeof(target),resolve),{}});
   if(!ticket||!staging_tracker.prepare_writeback(*ticket,target,24)||!staging_tracker.prepare_streaming_writeback(*ticket))return 59;
   if(!staging_tracker.append_writeback(*ticket,0,8,301)||!staging_tracker.append_writeback(*ticket,8,8,302))return 60;
   if(!staging_tracker.stage_writeback_wave(*ticket,[](auto id,void* p,auto n){std::memset(p,id==301?1:2,n);return true;}))return 61;
   for(auto byte:target)if(byte)return 62;
   if(!staging_tracker.append_writeback(*ticket,16,8,303)||!staging_tracker.submitted(*ticket))return 63;
   if(!staging_tracker.collect_writebacks(std::nullopt,[](auto id,void* p,auto n){if(id!=303)return false;std::memset(p,3,n);return true;})||staging_tracker.confirm_context()!=1)return 64;
   for(unsigned i=0;i<24;++i)if(target[i]!=1+i/8)return 65;
   if(!staging_hosts.release(*host)||!staging_devices.empty())return 66;
 }
 {
   DeviceLeases leases;HostAllocations hosts;auto ledger_storage=std::make_unique<TransferCompletion>();auto& ledger=*ledger_storage;
   unsigned char data[16]{};
   auto host=hosts.reserve(3,sizeof(data));if(!host)return 67;host->pointer=data;
   auto resolve=[](std::uint64_t p,std::uint64_t)->std::optional<std::uint64_t>{return p;};
   auto a=CompletionStream::object(100),b=CompletionStream::object(101);
   auto reserve=[&](CompletionStream stream,std::uint64_t base){TransferCompletion::Resources res;res.source=leases.acquire(base,1,resolve);return ledger.reserve(stream,std::move(res));};
   auto upload=reserve(a,4096),copy=reserve(a,8192),uncertain=reserve(b,12288);
   if(!upload||!copy||!uncertain||!ledger.submitted(*upload)||!ledger.submitted(*copy)||!ledger.uncertain(*uncertain))return 68;
   TransferCompletion::Resources res;res.host=hosts.acquire(3,data,sizeof(data));res.source=leases.acquire(16384,1,resolve);
   auto download=ledger.reserve(a,std::move(res));
   if(!download||!ledger.prepare_writeback(*download,data,sizeof(data))||!ledger.set_remote_ticket(*download,1)||!ledger.submitted(*download))return 69;
   auto streams=ledger.pollable_streams();if(streams[0]!=a||streams[1].valid())return 70;
   if(ledger.confirm_polled_stream(a)!=2||ledger.confirm_polled_stream(b)||leases.busy(4096)||leases.busy(8192)||!leases.busy(12288)||!leases.busy(16384)||!ledger.has_writebacks())return 71;
   if(!ledger.collect_writebacks(std::nullopt,[](auto,auto,auto){return true;})||ledger.confirm_context()!=2||!hosts.release(*host)||!leases.empty())return 72;
 }
 // Exact remote receipts are aggregated per logical transfer, not per stream.
 {
   DeviceLeases leases;auto ledger_storage=std::make_unique<TransferCompletion>();auto& ledger=*ledger_storage;
   auto stream=CompletionStream::object(99);
   auto reserve=[&](std::uint64_t base){
     TransferCompletion::Resources res;res.source=leases.acquire(base,1,resolve);
     return ledger.reserve(stream,std::move(res));
   };
   auto a=reserve(4096),b=reserve(8192),c=reserve(12288);
   if(!a||!b||!c)return 79;
   auto ids=ledger.prepare_receipts(*a,3),other=ledger.prepare_receipts(*b,1);
   if(ids.size()!=3||other.size()!=1||!ledger.prepare_receipts(*c,async_stream_upload_max_chunks+1).empty())return 80;
   ids[0]=10;ids[1]=12;other[0]=13;
   if(ledger.submitted(*a)||ledger.confirm_receipt(*a,10))return 81;
   ids[2]=12;if(ledger.submitted(*a))return 82;
   ids[2]=14;
   if(!ledger.submitted(*a)||!ledger.submitted(*b)||!ledger.uncertain(*c))return 83;
   auto polls=ledger.pollable_receipts();
   if(polls[0].local.value!=a->value||polls[0].remote!=10||polls[1].local.value!=b->value||polls[1].remote!=13||polls[2].local.value)return 84;
   if(!ledger.confirm_receipt(*a,12)||ledger.confirm_receipt(*a,12)||!leases.busy(4096)||!leases.busy(8192))return 85;
   if(!ledger.confirm_receipt(*a,10)||!leases.busy(4096)||!ledger.confirm_receipt(*a,14)||leases.busy(4096)||!leases.busy(8192))return 86;
   if(!ledger.forget_receipts(*b)||ledger.confirm_receipt(*b,13)||!leases.busy(8192)||ledger.pollable_receipts()[0].local.value)return 87;
   if(ledger.confirm_polled_stream(stream)!=1||leases.busy(8192)||!leases.busy(12288)||ledger.confirm_context()!=1||!leases.empty())return 88;
 }
 // A capped receipt snapshot must reach later slots and rotate chunks only
 // for visited transfers, rather than repeatedly polling the first slots.
 {
   DeviceLeases leases;auto ledger_storage=std::make_unique<TransferCompletion>();auto& ledger=*ledger_storage;
   for(std::uint64_t i=1;i<=65;++i){
     TransferCompletion::Resources res;res.source=leases.acquire(4096,1,resolve);
     auto t=ledger.reserve(CompletionStream::object(99),std::move(res));
     if(!t)return 89;
     auto ids=ledger.prepare_receipts(*t,2);if(ids.size()!=2)return 90;
     ids[0]=2*i;ids[1]=2*i+1;
     if(!ledger.submitted(*t))return 91;
   }
   auto first=ledger.pollable_receipts(32),second=ledger.pollable_receipts(32),third=ledger.pollable_receipts(32);
   if(first[0].remote!=2||first[31].remote!=64||first[32].local.value||
      second[0].remote!=66||second[31].remote!=128||
      third[0].remote!=130||third[1].remote!=3)return 92;
   if(ledger.confirm_context()!=65||!leases.empty())return 93;
 }
 // Native background polling cannot observe a foreign PTDS, an uncertain
 // submission, or a deferred remote download. Owner-thread polling can.
 {
   DeviceLeases leases;auto ledger_storage=std::make_unique<TransferCompletion>();auto& ledger=*ledger_storage;
   auto add=[&](CompletionStream stream,std::uint64_t base){
     TransferCompletion::Resources res;res.source=leases.acquire(base,1,resolve);
     return ledger.reserve(stream,std::move(res));
   };
   const auto own=CompletionStream::thread(10),foreign=CompletionStream::thread(20);
   const auto explicit_stream=CompletionStream::object(99),legacy=CompletionStream::legacy();
   auto a=add(own,4096),b=add(foreign,8192),c=add(explicit_stream,12288),d=add(legacy,16384),u=add(explicit_stream,20480);
   if(!a||!b||!c||!d||!u||!ledger.submitted(*a)||!ledger.submitted(*b)||!ledger.submitted(*c)||!ledger.submitted(*d)||!ledger.uncertain(*u))return 94;
   auto first=ledger.pollable_native_streams(1),second=ledger.pollable_native_streams(1);
   if(first[0]!=explicit_stream||second[0]!=legacy)return 95;
   if(ledger.confirm_polled_stream(explicit_stream)!=1||ledger.confirm_polled_stream(legacy)!=1||
      !leases.busy(4096)||!leases.busy(8192)||!leases.busy(20480))return 96;
   if(ledger.pollable_native_streams(8)[0].valid())return 97;
   auto local=ledger.pollable_native_streams(8,10);
   if(local[0]!=own||local[1].valid()||ledger.confirm_polled_stream(own)!=1||leases.busy(4096)||!leases.busy(8192))return 98;
   if(ledger.confirm_context()!=2||!leases.empty())return 99;
 }
 // Private event handles survive public fence retirement, and ambiguous
 // destroy results remain quarantined. A PTDS ticket needs no stream query.
 {
   DeviceLeases leases;auto ledger_storage=std::make_unique<TransferCompletion>();auto& ledger=*ledger_storage;NativeCompletionEvents events;
   auto add=[&](CompletionStream stream,std::uint64_t base){
     TransferCompletion::Resources res;res.source=leases.acquire(base,1,resolve);
     return ledger.reserve(stream,std::move(res));
   };
   auto a=add(CompletionStream::thread(10),4096),b=add(CompletionStream::thread(20),8192),c=add(CompletionStream::legacy(),12288);
   if(!a||!b||!c)return 100;
   auto ea=events.reserve(*a),eb=events.reserve(*b),ec=events.reserve(*c);
   if(!ea||!eb||!ec||events.reserve(*a))return 101;
   ea->handle=1;eb->handle=2;ec->handle=3;ea->recorded=eb->recorded=true;
   if(events.next_poll(ledger)||!ledger.submitted(*a)||!ledger.submitted(*b)||!ledger.uncertain(*c))return 102;
   if(events.next_poll(ledger)!=ea||events.next_poll(ledger)!=eb)return 103;
   if(!ledger.confirm(*a)||!leases.busy(8192)||!leases.busy(12288)||events.retired(ledger)!=ea)return 104;
   events.finish_destroy(*ea,false);
   if(!events.quarantined()||events.retired(ledger))return 105;
   if(ledger.confirm_context()!=2||!leases.empty()||events.retired(ledger)!=eb)return 106;
   events.finish_destroy(*eb,true);
   if(events.retired(ledger)!=ec)return 107;
   events.finish_destroy(*ec,true);
   if(events.empty()||events.retired(ledger)||events.next_poll(ledger))return 108;
   // A quarantined slot consumes capacity even after the ticket is retired.
   for(std::size_t i=1;i<NativeCompletionEvents::capacity;++i)
     if(!events.reserve({1000+i}))return 109;
   if(events.reserve({9999}))return 110;
 }
 // Queued cross-stream plans reserve distinct dependency destinations but
 // must not expose speculative dependencies or include later reserved jobs.
 {
   DeviceLeases leases;auto storage=std::make_unique<TransferCompletion>();auto& ledger=*storage;
   const auto a=CompletionStream::object(1),b=CompletionStream::legacy(),c=CompletionStream::thread(9);
   auto add=[&](CompletionStream stream,std::uint64_t base){
     TransferCompletion::Resources res;res.source=leases.acquire(base,1,resolve);
     return ledger.reserve(stream,std::move(res));
   };
   auto ta=add(a,4096),tb=add(b,8192),tc=add(c,12288),td=add(a,16384);
   auto pa=ledger.reserve_queued_command(a),pb=ledger.reserve_queued_command(b),
        pc=ledger.reserve_queued_command(c),pd=ledger.reserve_queued_command(a);
   if(!ta||!tb||!tc||!td||!pa||!pb||!pc||!pd||*pa==*pb||*pa==*pc||*pb==*pc||*pd!=*pa)return 111;
   if(!ledger.snapshot_dependencies(b).empty()||ledger.confirm_context()!=0)return 112;
   auto plan_a=ledger.prepare_queued_command(*pa,a);
   if(!plan_a||!plan_a->tickets.empty()||!ledger.submitted(*ta))return 113;
   ledger.publish_command(a,*plan_a);ledger.release_queued_command(*pa,a);
   auto plan_b=ledger.prepare_queued_command(*pb,b);
   if(!plan_b||!plan_b->tickets.contains(ta->value)||plan_b->tickets.contains(tb->value)||
      plan_b->tickets.contains(tc->value)||plan_b->tickets.contains(td->value)||!ledger.submitted(*tb))return 114;
   ledger.publish_command(b,*plan_b);ledger.release_queued_command(*pb,b);
   auto plan_c=ledger.prepare_queued_command(*pc,c);
   if(!plan_c||!plan_c->tickets.contains(ta->value)||!plan_c->tickets.contains(tb->value)||
      plan_c->tickets.contains(td->value)||!ledger.submitted(*tc))return 115;
   ledger.publish_command(c,*plan_c);ledger.release_queued_command(*pc,c);
   // A cancelled suffix has no positive dependency or completion evidence.
   if(!ledger.cancel_unsubmitted(*td))return 116;
   ledger.release_queued_command(*pd,a);
   auto covered=ledger.snapshot_dependencies(c);
   if(!covered.contains(ta->value)||!covered.contains(tb->value)||!covered.contains(tc->value)||
      covered.contains(td->value)||ledger.confirm_dependencies(covered)!=3||!leases.empty())return 117;
   // Pins with no live tickets cannot be stolen by a different stream.
   std::array<std::size_t,TransferCompletion::capacity> indices{};
   for(std::size_t i=0;i<indices.size();++i){
     auto slot=ledger.reserve_queued_command(CompletionStream::object(1000+i));
     if(!slot)return 118;indices[i]=*slot;
   }
   if(ledger.reserve_queued_command(CompletionStream::object(9999)))return 119;
   ledger.release_queued_command(indices[0],CompletionStream::object(1000));
   auto reused=ledger.reserve_queued_command(CompletionStream::object(9999));
   if(!reused||*reused!=indices[0])return 120;
 }
 // Queued metadata alone does not write host bytes. Only a positive
 // fence may collect segments; unknown IDs and blocked imports retain leases.
 for(unsigned mode=0;mode<3;++mode){
   HostAllocations hosts;DeviceLeases leases;
   unsigned char output[16]{};
   auto storage=std::make_unique<TransferCompletion>();auto& ledger=*storage;
   auto entry=hosts.reserve(1,sizeof(output));if(!entry)return 121;entry->pointer=output;
   TransferCompletion::Resources res;res.host=hosts.acquire(1,output,sizeof(output));res.source=leases.acquire(4096,1,resolve);
   auto t=ledger.reserve(CompletionStream::legacy(),std::move(res));
   if(!t||!ledger.prepare_writeback(*t,output,sizeof(output)))return 122;
   QueuedDownload job;job.segments[0]={0,8,41};job.segments[1]={8,8,mode==1?0u:42u};job.count=2;
   if(!job.import(ledger,*t))return 123;
   if(mode==2)ledger.block_writeback(*t);
   if(!(mode?ledger.uncertain(*t):ledger.submitted(*t))||output[0]||output[8]||ledger.confirm_context())return 124;
   auto collected=ledger.collect_writebacks(std::nullopt,[](auto id,void* dst,auto n){
      std::memset(dst,static_cast<int>(id),n);return true;
   });
   if(!mode){
     if(!collected||output[0]!=41||output[8]!=42||ledger.confirm_context()!=1||!leases.empty()||entry->leases)return 125;
   }else if(collected||output[0]!=(mode==1?41:0)||output[8]||ledger.confirm_context()||leases.empty()||entry->leases!=1)return 126;
 }
 // Record/wait/re-record sees the acknowledged event generation at its
 // exact FIFO position, excluding future reserved tickets and cancelled jobs.
 {
   using O=HostSubmissionQueue::Outcome;
   struct Event {std::optional<TransferCompletion::EventFence> fence;TransferCompletion::TicketSet dependencies;bool record_uncertain=false;};
   Event event;DeviceLeases leases;auto storage=std::make_unique<TransferCompletion>();auto& ledger=*storage;
   auto a=CompletionStream::object(11),b=CompletionStream::object(12),c=CompletionStream::object(13);
   auto add=[&](CompletionStream stream,std::uint64_t base){
     TransferCompletion::Resources r;r.source=leases.acquire(base,1,resolve);return ledger.reserve(stream,std::move(r));
   };
   auto t1=add(a,4096),t2=add(c,8192),t3=add(a,12288);
   auto r1=ledger.reserve_queued_command(a),w1=ledger.reserve_queued_command(b),
        r2=ledger.reserve_queued_command(c),w2=ledger.reserve_queued_command(b);
   if(!t1||!t2||!t3||!r1||!w1||!r2||!w2||!ledger.submitted(*t1))return 127;
   if(!finalize_queued_event(ledger,event,QueuedEventKind::record,a,*r1,O::submitted)||
      !event.fence||event.fence->through!=t1->value||!event.dependencies.contains(t1->value)||
      event.dependencies.contains(t2->value)||event.dependencies.contains(t3->value))return 128;
   if(!finalize_queued_event(ledger,event,QueuedEventKind::wait,b,*w1,O::submitted)||
      !ledger.snapshot_dependencies(b).contains(t1->value)||ledger.snapshot_dependencies(b).contains(t2->value))return 129;
   if(!ledger.submitted(*t2)||!finalize_queued_event(ledger,event,QueuedEventKind::record,c,*r2,O::submitted)||
      event.dependencies.contains(t1->value)||!event.dependencies.contains(t2->value))return 130;
   if(!finalize_queued_event(ledger,event,QueuedEventKind::wait,b,*w2,O::submitted)||
      !ledger.snapshot_dependencies(b).contains(t1->value)||!ledger.snapshot_dependencies(b).contains(t2->value))return 131;
   if(finalize_queued_event(ledger,event,QueuedEventKind::record,a,*r1,O::cancelled)||
      event.record_uncertain||!event.dependencies.contains(t2->value))return 132;
   if(finalize_queued_event(ledger,event,QueuedEventKind::record,a,*r1,O::uncertain)||
      !event.record_uncertain||event.fence||!event.dependencies.empty()||!ledger.cancel_unsubmitted(*t3))return 133;
   if(finalize_queued_event(ledger,event,QueuedEventKind::wait,b,*w1,O::submitted))return 134;
   ledger.release_queued_command(*r1,a);ledger.release_queued_command(*w1,b);
   ledger.release_queued_command(*r2,c);ledger.release_queued_command(*w2,b);
   if(ledger.confirm_context()!=2||!leases.empty())return 135;
 }
 // Streaming queued downloads own scratch until the FIFO result is
 // finalized. A public fence is the only host writeback boundary.
 for(unsigned mode=0;mode<4;++mode){
   HostAllocations hosts;DeviceLeases leases;
   unsigned char output[40]{};
   auto storage=std::make_unique<TransferCompletion>();auto& ledger=*storage;
   auto entry=hosts.reserve(1,sizeof(output));if(!entry)return 136;entry->pointer=output;
   TransferCompletion::Resources res;res.host=hosts.acquire(1,output,sizeof(output));res.source=leases.acquire(4096,1,resolve);
   auto t=ledger.reserve(CompletionStream::legacy(),std::move(res));
   if(!t||!ledger.prepare_writeback(*t,output,sizeof(output)))return 137;
   QueuedDownload job;
   if(!job.prepare_streaming(sizeof(output))||DeferredDownload::used_bytes()!=sizeof(output))return 138;
   unsigned sent=0,credits_calls=0,reserves=0,collections=0;
   auto outcome=job.dispatch_streaming(sizeof(output),4,HostSubmissionQueue::Clock::now()+std::chrono::seconds(5),
     [&](TransferCredits& credits){
       ++credits_calls;credits.download=mode==3&&credits_calls==1?0:3;
       return MemoryReply{IoStatus::ok,MemoryStatus::ok};
     },[&](auto count){
       ++reserves;
       return MemoryReply{IoStatus::ok,count&&count<=3?MemoryStatus::ok:MemoryStatus::invalid};
     },[&](auto offset,auto n){
       ++sent;
       if(offset!=(sent-1)*4||n!=4)return MemoryReply{IoStatus::error};
       if(mode==1&&sent==5)return MemoryReply{IoStatus::error};
       return MemoryReply{IoStatus::ok,MemoryStatus::ok,sent};
     },[&](auto id,auto n,auto){
       ++collections;
       if(mode==2&&id==2)return MemoryReply{IoStatus::error};
       return MemoryReply{IoStatus::ok,MemoryStatus::ok,0,std::vector<std::uint8_t>(n,static_cast<std::uint8_t>(id))};
     });
   using D=HostSubmissionQueue::Dispatch;
   if(mode==3){
     if(outcome!=D::rejected||sent||reserves||!ledger.cancel_unsubmitted(*t))return 139;
     continue;
   }
   if(!job.import(ledger,*t)||job.scratch.size()||DeferredDownload::used_bytes()!=sizeof(output)||
      !ledger.overlaps_writeback(output+39,1)||output[0]||output[12]||output[39])return 140;
   if(!mode){
     if(outcome!=D::submitted||sent!=10||collections!=9||reserves!=4||!ledger.submitted(*t)||
        ledger.confirm_context())return 141;
   }else if(outcome!=D::uncertain||!ledger.uncertain(*t))return 142;
   auto collected=ledger.collect_writebacks(std::nullopt,[](auto id,void* dst,auto n){
     std::memset(dst,static_cast<int>(id),n);return true;
   });
   if(!mode){
     if(!collected||output[0]!=1||output[39]!=10||ledger.confirm_context()!=1||
        !leases.empty()||entry->leases||DeferredDownload::used_bytes())return 143;
   }else if(collected||output[0]!=1||output[mode==1?16:4]||ledger.confirm_context()||
            leases.empty()||entry->leases!=1)return 144;
 }
 // Streaming batch submission observes credits, skips redundant reserve
 // RPCs, and validates monotonic download IDs across consumed waves.
 for(unsigned mode=0;mode<5;++mode){
   QueuedDownload job;
   if(!job.prepare_streaming(40))return 145;
   unsigned batches=0,reserves=0,singles=0,collections=0;
   auto outcome=job.dispatch_streaming(40,4,HostSubmissionQueue::Clock::now()+std::chrono::seconds(5),
     [](TransferCredits& c){c.download=3;return MemoryReply{IoStatus::ok,MemoryStatus::ok};},
     [&](auto n){++reserves;return MemoryReply{IoStatus::ok,n==1?MemoryStatus::ok:MemoryStatus::invalid};},
     [&](auto offset,auto n){++singles;return MemoryReply{IoStatus::ok,n==4?MemoryStatus::ok:MemoryStatus::invalid,offset/4+1};},
     [&](auto id,auto n,auto){++collections;return MemoryReply{IoStatus::ok,MemoryStatus::ok,0,std::vector<std::uint8_t>(n,static_cast<std::uint8_t>(id))};},
     [&](auto offset,auto bytes,auto ids)->std::optional<TransferResult>{
       if(ids.size()==1)return {};
       ++batches;
       if(ids.size()!=3||bytes!=12||offset!=(batches-1)*12)return TransferResult{IoStatus::error,MemoryStatus::driver_error,0};
       if(batches==2&&mode==1)return TransferResult{IoStatus::error,MemoryStatus::driver_error,0};
       for(std::size_t i=0;i<ids.size();++i)ids[i]=offset/4+i+1;
       if(batches==2&&mode==2){ids[1]=ids[2]=0;return TransferResult{IoStatus::ok,MemoryStatus::limit,4};}
       if(batches==2&&mode==3)ids[0]=3; // duplicate across waves
       if(batches==2&&mode==4)return TransferResult{IoStatus::ok,MemoryStatus::ok,5}; // invalid prefix
       return TransferResult{IoStatus::ok,MemoryStatus::ok,bytes};
     });
   using D=HostSubmissionQueue::Dispatch;
   if(!mode){
     if(outcome!=D::submitted||batches!=3||reserves!=1||singles!=1||collections!=9||
        job.collected_prefix!=36||job.count!=1||job.segments[0].remote!=10||job.scratch.data()[32]!=9)return 146;
   }else{
     if(outcome!=D::uncertain||batches!=2||reserves||singles||collections!=3||job.collected_prefix!=12||
        job.count!=1||job.segments[0].offset!=12||job.segments[0].remote!=(mode==2?4u:0u)||
        job.acknowledged!=(mode==2?16u:12u))return 147;
   }
 }
 // Batch collection consumes a known prefix, falls back to singleton
 // polling only on an explicit not-ready first ID, never replays unknown IDs.
 for(unsigned mode=0;mode<3;++mode){
   QueuedDownload job;
   if(!job.prepare_streaming(40))return 148;
   unsigned calls=0,singles=0,sends=0;
   auto outcome=job.dispatch_streaming(40,4,HostSubmissionQueue::Clock::now()+std::chrono::seconds(5),
     [](TransferCredits& c){c.download=3;return MemoryReply{IoStatus::ok,MemoryStatus::ok};},
     [](auto){return MemoryReply{IoStatus::ok,MemoryStatus::ok};},
     [&](auto offset,auto){++sends;return MemoryReply{IoStatus::ok,MemoryStatus::ok,offset/4+1};},
     [&](auto id,auto n,auto){++singles;return MemoryReply{IoStatus::ok,MemoryStatus::ok,0,std::vector<std::uint8_t>(n,static_cast<std::uint8_t>(id))};},
     nullptr,[&](auto segments,auto* scratch,auto)->std::optional<TransferResult>{
       if(segments.size()<2)return {};
       ++calls;
       if(mode==1)return TransferResult{IoStatus::error,MemoryStatus::driver_error,0};
       if(mode==2)return TransferResult{IoStatus::ok,MemoryStatus::ok,5};
       if(calls==1){std::memset(scratch,1,4);return TransferResult{IoStatus::ok,MemoryStatus::not_ready,4};}
       if(calls==2)return TransferResult{IoStatus::ok,MemoryStatus::not_ready,0};
       std::size_t bytes=0;
       for(auto part:segments){std::memset(scratch+bytes,static_cast<int>(part.remote),part.bytes);bytes+=part.bytes;}
       return TransferResult{IoStatus::ok,MemoryStatus::ok,bytes};
     });
   using D=HostSubmissionQueue::Dispatch;
   if(!mode){
     if(outcome!=D::submitted||sends!=10||singles!=2||job.collected_prefix!=36||
        job.count!=1||job.segments[0].remote!=10||job.scratch.data()[0]!=1||
        job.scratch.data()[4]!=2||job.scratch.data()[32]!=9)return 149;
   }else if(outcome!=D::uncertain||sends!=3||singles||calls!=1||job.collected_prefix||
            job.count!=1||job.segments[0].remote)return 150;
 }
 // Final public-fence collection: consume only covered logical slots.
 // A not-ready prefix is not replayed; ambiguous and malformed replies
 // permanently block the affected writeback until context teardown.
 for(unsigned mode=0;mode<4;++mode){
   HostAllocations hosts;DeviceLeases leases;
   unsigned char output[24]{},other[8]{};
   auto storage=std::make_unique<TransferCompletion>();auto& ledger=*storage;
   auto entry=hosts.reserve(1,sizeof(output)),entry2=hosts.reserve(1,sizeof(other));
   if(!entry||!entry2)return 151;
   entry->pointer=output;entry2->pointer=other;
   auto make=[&](void* dest,std::size_t bytes,std::uint64_t address,CompletionStream stream){
     TransferCompletion::Resources r;r.host=hosts.acquire(1,dest,bytes);r.source=leases.acquire(address,1,resolve);
     return ledger.reserve(stream,std::move(r));
   };
   auto t=make(output,sizeof(output),4096,CompletionStream::object(1));
   auto u=make(other,sizeof(other),8192,CompletionStream::object(2));
   if(!t||!u||!ledger.prepare_writeback(*t,output,sizeof(output))||
      !ledger.prepare_writeback(*u,other,sizeof(other)))return 152;
   for(unsigned i=0;i<3;++i)if(!ledger.append_writeback(*t,i*8,8,11+i))return 153;
   if(!ledger.append_writeback(*u,0,8,21)||!ledger.submitted(*t)||!ledger.submitted(*u))return 154;
   auto covered=ledger.snapshot_dependencies(CompletionStream::object(1));
   using R=TransferCompletion::WritebackBatchResult;
   unsigned calls=0,singles=0;
   auto single=[&](auto id,void* dest,auto bytes){
     ++singles;std::memset(dest,static_cast<int>(id),bytes);return true;
   };
   auto batch=[&](auto parts,unsigned char* dest)->std::optional<R>{
     ++calls;
     if(calls==1){
       if(parts.size()!=3||parts[0].remote!=11||parts[2].remote!=13)return R{R::State::uncertain,0};
       if(mode==1)return R{R::State::uncertain,0};
       if(mode==2)return R{R::State::complete,5};
       std::memset(dest,11,8);
       return R{mode==0?R::State::not_ready:R::State::complete,8};
     }
     if(parts.size()!=2||parts[0].remote!=12||parts[1].remote!=13)return R{R::State::uncertain,0};
     std::memset(dest,12,8);std::memset(dest+8,13,8);
     return R{R::State::complete,16};
   };
   if(other[0]||output[0]||ledger.confirm_dependencies(covered))return 155;
   auto first=ledger.collect_dependencies(covered,single,batch);
   if(mode==3){
     if(!first||calls!=2)return 156;
   }else{
     if(first||calls!=1||ledger.confirm_dependencies(covered))return 157;
     auto second=ledger.collect_dependencies(covered,single,batch);
     if(mode==0){if(!second||calls!=2)return 158;}
     else if(second||calls!=1||output[0]||output[8]||output[16])return 159;
   }
   if(other[0]||singles||entry2->leases!=1)return 160;
   if(mode==0||mode==3){
     if(output[0]!=11||output[8]!=12||output[16]!=13||
        ledger.confirm_dependencies(covered)!=1||entry->leases||!ledger.has_writebacks())return 161;
   }else if(ledger.confirm_dependencies(covered)||entry->leases!=1||!ledger.has_writebacks())return 162;
   if(mode==0||mode==3){
     // Singleton fallback remains valid for a different positively fenced slot.
     if(!ledger.collect_writebacks(TransferCompletion::EventFence{CompletionStream::object(2),u->value},single)||
        other[0]!=21||singles!=1||ledger.confirm_context()!=1||!leases.empty())return 163;
   }
 }
 // A dead remote session can never publish an outstanding host write.
 // Discard releases local leases but is not positive completion.
 {
   HostAllocations host;DeviceLeases device;TransferCompletion ledger;
   unsigned char data[8]{};auto* entry=host.reserve(1,sizeof(data),HostAllocations::Kind::os_locked);
   if(!entry)return 164;entry->pointer=data;
   auto resolve=[](auto p,auto)->std::optional<std::uint64_t>{return p;};
   TransferCompletion::Resources resources{};
   resources.host=host.acquire(1,data,sizeof(data));
   resources.source=device.acquire(1,1,resolve);
   auto ticket=ledger.reserve(CompletionStream::object(1),std::move(resources));
   if(!ticket||!ledger.uncertain(*ticket))return 165;
   if(ledger.discard_disconnected_remote()!=1||!ledger.empty()||!device.empty()||entry->leases||data[0])return 166;
   if(ledger.discard_disconnected_remote()!=0||!host.release(*entry))return 167;
 }
 // The dedicated CTest environment supplies a small deterministic budget.
 if(DeferredDownload::used_bytes()!=0)return 73;
 const auto budget=DeferredDownload::configured_limit();
 if(budget==4096){
   std::array<DeferredDownload,8> allocations;
   std::array<bool,8> accepted{};
   {
     std::barrier start(8);
     std::array<std::jthread,8> workers;
     for(std::size_t i=0;i<workers.size();++i)
       workers[i]=std::jthread([&,i]{start.arrive_and_wait();accepted[i]=allocations[i].allocate(1024);});
   }
   unsigned count=0;
   for(auto ok:accepted)if(ok)++count;
   if(count!=4||DeferredDownload::used_bytes()!=4096||DeferredDownload::peak_bytes()!=4096)return 74;
   DeferredDownload blocked;
   if(blocked.allocate(1))return 75;
   for(std::size_t i=0;i<accepted.size();++i)if(accepted[i]){
     DeferredDownload moved(std::move(allocations[i]));
     if(allocations[i].size()||moved.size()!=1024||DeferredDownload::used_bytes()!=4096)return 76;
     moved.reset();
     if(DeferredDownload::used_bytes()!=3072||!blocked.allocate(1024))return 77;
     break;
   }
   for(auto& allocation:allocations)allocation.reset();
   blocked.reset();
   if(DeferredDownload::used_bytes()!=0||DeferredDownload::peak_bytes()!=4096)return 78;
 }
 return 0;
}
