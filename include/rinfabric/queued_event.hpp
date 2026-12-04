// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/transfer_completion.hpp>
#include <rinfabric/host_submission_queue.hpp>
namespace rinfabric {
enum class QueuedEventKind {none,record,wait};
// Called only by the context owner, in FIFO acknowledgement order. An event
// object has the same snapshot fields as the public proxy registry.
template<class Event>
bool finalize_queued_event(TransferCompletion& ledger,Event& event,
    QueuedEventKind kind,CompletionStream stream,std::size_t dependency,
    HostSubmissionQueue::Outcome outcome)noexcept{
 using Outcome=HostSubmissionQueue::Outcome;
 // Unexecuted records must not replace the last acknowledged generation.
 if(outcome==Outcome::cancelled||outcome==Outcome::expired)return false;
 auto invalidate=[&]{
   if(kind==QueuedEventKind::record){
     event.fence.reset();event.dependencies={};event.record_uncertain=true;
     ledger.mark_dispatched_uncertain();
   }
 };
 if(outcome!=Outcome::submitted){invalidate();return false;}
 auto plan=kind==QueuedEventKind::wait?
    ledger.prepare_queued_command(dependency,stream,event.dependencies):
    ledger.prepare_queued_command(dependency,stream);
 if(!plan||(kind==QueuedEventKind::wait&&event.record_uncertain)){invalidate();return false;}
 ledger.publish_command(stream,*plan);
 if(kind==QueuedEventKind::record){
   event.fence=ledger.snapshot_dispatched(stream);
   event.dependencies=ledger.snapshot_dependencies(stream);
   event.record_uncertain=false;
 }
 return true;
}
}
