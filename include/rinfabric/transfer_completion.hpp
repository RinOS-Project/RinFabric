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
private:
 struct Slot {
   Ticket ticket{};
   CompletionStream stream{};
   Phase phase=Phase::reserved;
   Resources resources{};
   void* writeback=nullptr;
   std::size_t writeback_bytes=0;
   std::uint64_t remote_ticket=0;
 };
 std::array<Slot,capacity> slots_{};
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
 bool set_remote_ticket(Ticket t,std::uint64_t remote)noexcept{
   auto s=find(t);if(!s||!s->writeback||!remote||s->remote_ticket)return false;
   s->remote_ticket=remote;return true;
 }
 // Called under context lock, NOT host ledger lock, after a positive GPU fence.
 // Successful collection clears the writeback marker, not the resource leases.
 // Retrying a consumed ticket is forbidden; failed slots remain protected.
 template<class Collect> bool collect_writebacks(std::optional<EventFence> fence,Collect&& collect){
   for(auto& s:slots_)if(s.ticket.value&&s.writeback&&(!fence||(s.stream==fence->stream&&s.ticket.value<=fence->through))){
     if(!s.remote_ticket||!collect(s.remote_ticket,s.writeback,s.writeback_bytes))return false;
     s.writeback=nullptr;s.writeback_bytes=0;s.remote_ticket=0;
   }
   return true;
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
 bool empty()const noexcept{
   for(const auto& s:slots_)if(s.ticket.value)return false;
   return true;
 }
};
}
