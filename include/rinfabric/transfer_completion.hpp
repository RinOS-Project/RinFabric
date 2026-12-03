// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/device_leases.hpp>
#include <rinfabric/host_allocations.hpp>
#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>
namespace rinfabric {
// Context-owned ledger. All operations and destruction require external
// serialization, including the shared host ledger. Reserve BEFORE submitting.
// Stream keys must be stable, nonreused logical identities (not driver handles).
struct CompletionStream {
 enum class Kind {invalid,legacy,explicit_object,per_thread};
 Kind kind=Kind::invalid;
 std::uint64_t id=0;
 static constexpr CompletionStream legacy()noexcept{return {Kind::legacy,0};}
 static constexpr CompletionStream object(std::uint64_t id)noexcept{return {Kind::explicit_object,id};}
 static constexpr CompletionStream thread(std::uint64_t id)noexcept{return {Kind::per_thread,id};}
 constexpr bool valid()const noexcept{return kind==Kind::legacy? id==0 : (kind==Kind::explicit_object||kind==Kind::per_thread)&&id!=0;}
 constexpr bool operator==(const CompletionStream&)const noexcept=default;
};
class TransferCompletion {
public:
 enum class Phase {reserved,submitted,uncertain};
 struct Resources {
   HostAllocations::Lease host;
   DeviceLeases::Lease source,destination;
 };
 struct Ticket {std::uint64_t value=0;};
 struct EventFence {CompletionStream stream{};std::uint64_t through=0;};
 static constexpr std::size_t capacity=128;
 struct TicketSet {
   std::array<std::uint64_t,capacity> ids{};
   bool empty()const noexcept{for(auto id:ids)if(id)return false;return true;}
   bool contains(std::uint64_t id)const noexcept{if(!id)return false;for(auto v:ids)if(v==id)return true;return false;}
   bool add(std::uint64_t id)noexcept{if(!id||contains(id))return true;for(auto& v:ids)if(!v){v=id;return true;}return false;}
 };
private:
 struct Slot {
   Ticket ticket{};
   CompletionStream stream{};
   Phase phase=Phase::reserved;
   Resources resources{};
   void* writeback=nullptr;
   std::size_t writeback_bytes=0;
   struct Segment {std::size_t offset=0,bytes=0;std::uint64_t remote=0;};
   std::array<Segment,8> segments{};
   std::size_t segment_count=0;
 };
 std::array<Slot,capacity> slots_{};
 struct Dependency {CompletionStream stream{};TicketSet tickets{};};
 std::array<Dependency,capacity> dependencies_{};
 void prune_dependencies()noexcept{
   for(auto& d:dependencies_)if(d.stream.valid()){
     bool live=false;for(auto& id:d.tickets.ids){if(id&&!find(Ticket{id}))id=0;if(id)live=true;}
     if(!live)d=Dependency{};
   }
 }
 std::uint64_t next_=1;
 Slot* find(Ticket t)noexcept{
   if(!t.value)return nullptr;
   for(auto& s:slots_)if(s.ticket.value==t.value)return &s;
   return nullptr;
 }
 static void clear(Slot& s)noexcept{s=Slot{};}
public:
 TransferCompletion()=default;
 TransferCompletion(const TransferCompletion&)=delete;
 TransferCompletion& operator=(const TransferCompletion&)=delete;
 TransferCompletion(TransferCompletion&&)=delete;
 TransferCompletion& operator=(TransferCompletion&&)=delete;
 // On failure resources remain with caller. Every accepted entry needs at
 // least one device lease and a valid tagged stream identity.
 std::optional<Ticket> reserve(CompletionStream stream,Resources&& resources)noexcept{
   if(!stream.valid()||(!resources.source&&!resources.destination)||next_==std::numeric_limits<std::uint64_t>::max())return {};
   for(auto& s:slots_)if(!s.ticket.value){
     s.ticket={next_++};s.stream=stream;s.phase=Phase::reserved;
     s.resources=std::move(resources);return s.ticket;
   }
   return {};
 }
 // Explicit wait dependencies only. Implicit legacy-stream edges require
 // submission-time ordering information and must not be inferred at query time.
 TicketSet snapshot_dependencies(CompletionStream stream)const noexcept{
   TicketSet result;
   if(!stream.valid())return result;
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.phase!=Phase::reserved){
     if(slot.stream==stream)result.add(slot.ticket.value);
     for(const auto& d:dependencies_)if(d.stream==stream&&d.tickets.contains(slot.ticket.value))result.add(slot.ticket.value);
   }
   return result;
 }
 // Capture implicit ordering at command submission, not at observation.
 // Legacy commands wait for all previously issued blocking-stream work.
 // Blocking commands wait for the last legacy command, including its inherited
 // dependencies. All remote explicit and emulated thread streams are blocking.
 TicketSet implicit_dependencies(CompletionStream stream)const noexcept{
   TicketSet result;
   if(!stream.valid())return result;
   if(stream==CompletionStream::legacy()){
     for(const auto& slot:slots_)if(slot.ticket.value&&slot.phase!=Phase::reserved)result.add(slot.ticket.value);
   }else result=snapshot_dependencies(CompletionStream::legacy());
   return result;
 }
 // Build a wait plan without mutation; commit only after backend wait succeeds.
 // A failed/ambiguous wait cannot create a false completion guarantee.
 std::optional<std::size_t> prepare_wait(CompletionStream stream)noexcept{
   if(!stream.valid())return {};
   prune_dependencies();
   for(std::size_t i=0;i<dependencies_.size();++i)if(dependencies_[i].stream==stream)return i;
   for(std::size_t i=0;i<dependencies_.size();++i)if(!dependencies_[i].stream.valid())return i;
   return {};
 }
 void publish_wait(std::size_t index,CompletionStream stream,const TicketSet& tickets)noexcept{
   auto& d=dependencies_[index];d.stream=stream;
   for(auto id:tickets.ids)if(id&&find(Ticket{id}))d.tickets.add(id);
 }
 struct CommandPlan {std::optional<std::size_t> index;TicketSet tickets;};
 std::optional<CommandPlan> prepare_command(CompletionStream stream,const TicketSet& extra)noexcept{
   if(!stream.valid())return {};
   auto tickets=implicit_dependencies(stream);
   // Event snapshots may contain dead IDs; never allow them to fill the set.
   for(auto id:extra.ids)if(id&&find(Ticket{id}))tickets.add(id);
   if(tickets.empty())return CommandPlan{};
   auto index=prepare_wait(stream);if(!index)return {};
   return CommandPlan{index,tickets};
 }
 std::optional<CommandPlan> prepare_command(CompletionStream stream)noexcept{return prepare_command(stream,TicketSet{});}
 void publish_command(CompletionStream stream,const CommandPlan& plan)noexcept{
   if(plan.index)publish_wait(*plan.index,stream,plan.tickets);
 }
 template<class Collect> bool collect_dependencies(const TicketSet& tickets,Collect&& collect){
   for(auto& slot:slots_)if(slot.ticket.value&&slot.writeback&&tickets.contains(slot.ticket.value)){
     if(!collect_slot(slot,collect))return false;
   }
   return true;
 }
 // Retire exact ticket identities only after a proven fence and writeback.
 std::size_t confirm_dependencies(const TicketSet& tickets)noexcept{
   std::size_t n=0;for(auto& slot:slots_)if(slot.ticket.value&&tickets.contains(slot.ticket.value)&&slot.phase!=Phase::reserved&&!slot.writeback){clear(slot);++n;}return n;
 }
 // Reject overlapping outstanding destinations, and HtoD reads of pending
 // destinations. Until a fence collects them, their CPU bytes are stale.
 bool overlaps_writeback(const void* pointer,std::size_t bytes)const noexcept{
   auto p=reinterpret_cast<std::uintptr_t>(pointer);
   for(const auto& s:slots_)if(s.ticket.value&&s.writeback){
     auto q=reinterpret_cast<std::uintptr_t>(s.writeback);
     if(p<=q?q-p<bytes:p-q<s.writeback_bytes)return true;
   }
   return false;
 }
 bool prepare_writeback(Ticket t,void* destination,std::size_t bytes)noexcept{
   auto s=find(t);
   if(!s||s->phase!=Phase::reserved||!s->resources.host||!destination||!bytes||overlaps_writeback(destination,bytes))return false;
   s->writeback=destination;s->writeback_bytes=bytes;return true;
 }
 // Segment offsets must form a contiguous prefix; zero remote ID means
 // an ambiguous submission and must never be treated as completed.
 bool append_writeback(Ticket t,std::size_t offset,std::size_t bytes,std::uint64_t remote)noexcept{
   auto s=find(t);if(!s||s->phase!=Phase::reserved||!s->writeback||!bytes||s->segment_count==s->segments.size())return false;
   const auto expected=s->segment_count?s->segments[s->segment_count-1].offset+s->segments[s->segment_count-1].bytes:0;
   if(offset!=expected||offset>s->writeback_bytes||bytes>s->writeback_bytes-offset)return false;
   for(std::size_t i=0;i<s->segment_count;++i)if(!s->segments[i].remote)return false;
   s->segments[s->segment_count++]={offset,bytes,remote};return true;
 }
 bool set_remote_ticket(Ticket t,std::uint64_t remote)noexcept{
   auto s=find(t);return s&&remote&&!s->segment_count&&append_writeback(t,0,s->writeback_bytes,remote);
 }
 // A definite rejection leaves only the acknowledged prefix. No suffix
 // writeback is invented. Keep the original range lease until fence.
 bool finish_writeback_prefix(Ticket t,std::size_t bytes)noexcept{
   auto s=find(t);if(!s||s->phase!=Phase::reserved||!s->segment_count)return false;
   const auto& last=s->segments[s->segment_count-1];
   return bytes==last.offset+last.bytes&&bytes<=s->writeback_bytes;
 }
private:
 template<class Collect> static bool collect_slot(Slot& s,Collect& collect){
   if(!s.segment_count)return false;
   for(std::size_t i=0;i<s.segment_count;++i){
     auto& part=s.segments[i];
     if(!part.bytes)continue; // already collected, never replay
     if(!part.remote||!collect(part.remote,static_cast<unsigned char*>(s.writeback)+part.offset,part.bytes))return false;
     part.bytes=0;
   }
   s.writeback=nullptr;s.writeback_bytes=0;s.segment_count=0;return true;
 }
public:
 // Called under context lock, NOT host ledger lock, after a positive GPU fence.
 // Successful collection clears the writeback marker, not the resource leases.
 // Retrying a consumed ticket is forbidden; failed slots remain protected.
 template<class Collect> bool collect_writebacks(std::optional<EventFence> fence,Collect&& collect){
   for(auto& s:slots_)if(s.ticket.value&&s.writeback&&(!fence||(s.stream==fence->stream&&s.ticket.value<=fence->through))){
     if(!collect_slot(s,collect))return false;
   }
   return true;
 }
 bool untracked_legacy_writeback(CompletionStream stream,const TicketSet& covered)const noexcept{
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.writeback&&slot.stream!=stream&&(slot.stream==CompletionStream::legacy()||stream==CompletionStream::legacy())&&!covered.contains(slot.ticket.value))return true;
   return false;
 }
 bool writebacks_conflict_legacy(CompletionStream stream)const noexcept{
   for(const auto& s:slots_)if(s.ticket.value&&s.writeback&&s.stream!=stream&&(s.stream==CompletionStream::legacy()||stream==CompletionStream::legacy()))return true;
   return false;
 }
 bool writebacks_on_other_stream(CompletionStream stream)const noexcept{
   for(const auto& s:slots_)if(s.ticket.value&&s.writeback&&s.stream!=stream)return true;
   return false;
 }
 bool has_writebacks()const noexcept{
   for(const auto& s:slots_)if(s.ticket.value&&s.writeback)return true;
   return false;
 }
 bool submitted(Ticket t)noexcept{
   auto s=find(t);if(!s||s->phase!=Phase::reserved)return false;
   s->phase=Phase::submitted;return true;
 }
 bool uncertain(Ticket t)noexcept{
   auto s=find(t);if(!s)return false;
   s->phase=Phase::uncertain;return true;
 }
 // Cancellation is safe only when backend execution is known not to have begun.
 bool cancel_unsubmitted(Ticket t)noexcept{
   auto s=find(t);if(!s||s->phase!=Phase::reserved)return false;
   clear(*s);return true;
 }
 // Individual completion must be positively confirmed by the backend.
 bool confirm(Ticket t)noexcept{
   auto s=find(t);if(!s||s->phase==Phase::reserved||s->writeback)return false;
   clear(*s);return true;
 }
 // Successful synchronization of the exact stream is a completion fence.
 // Caller must prevent new submissions until the fence has been processed.
 std::size_t confirm_stream(CompletionStream stream)noexcept{
   std::size_t n=0;
   for(auto& s:slots_)if(s.ticket.value&&s.stream==stream&&s.phase!=Phase::reserved&&!s.writeback){clear(s);++n;}
   return n;
 }
 // Capture while holding the context lock, before recording the backend event.
 // Only publish the snapshot after successful record. Later submissions have
 // strictly greater tickets; re-record replaces the previous snapshot.
 EventFence snapshot(CompletionStream stream)const noexcept{return {stream,next_-1};}
 std::size_t confirm_event(EventFence fence)noexcept{
   if(!fence.stream.valid())return 0;
   std::size_t n=0;
   for(auto& s:slots_)if(s.ticket.value&&s.ticket.value<=fence.through&&s.stream==fence.stream&&s.phase!=Phase::reserved&&!s.writeback){clear(s);++n;}
   return n;
 }
 // A successful context-wide fence covers all submitted/uncertain work.
 std::size_t confirm_context()noexcept{
   std::size_t n=0;
   for(auto& s:slots_)if(s.ticket.value&&s.phase!=Phase::reserved&&!s.writeback){clear(s);++n;}
   return n;
 }
 void mark_uncertain()noexcept{
   for(auto& s:slots_)if(s.ticket.value)s.phase=Phase::uncertain;
 }
 bool pending_stream(CompletionStream stream)const noexcept{
   for(const auto& s:slots_)if(s.ticket.value&&s.stream==stream)return true;
   return false;
 }
 std::size_t available()const noexcept{
   std::size_t n=0;for(const auto& s:slots_)if(!s.ticket.value)++n;return n;
 }
 bool empty()const noexcept{
   for(const auto& s:slots_)if(s.ticket.value)return false;
   return true;
 }
};
}
