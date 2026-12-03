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
class TransferCompletion {
public:
 enum class Phase {reserved,submitted,uncertain};
 struct Resources {
   HostAllocations::Lease host;
   DeviceLeases::Lease source,destination;
 };
 struct Ticket {std::uint64_t value=0;};
 static constexpr std::size_t capacity=128;
private:
 struct Slot {
   Ticket ticket{};
   std::uint64_t stream=0;
   Phase phase=Phase::reserved;
   Resources resources{};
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
 // least one device lease, and stream zero is reserved as an invalid key.
 std::optional<Ticket> reserve(std::uint64_t stream,Resources&& resources)noexcept{
   if(!stream||(!resources.source&&!resources.destination)||next_==std::numeric_limits<std::uint64_t>::max())return {};
   for(auto& s:slots_)if(!s.ticket.value){
     s.ticket={next_++};s.stream=stream;s.phase=Phase::reserved;
     s.resources=std::move(resources);return s.ticket;
   }
   return {};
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
   auto s=find(t);if(!s||s->phase==Phase::reserved)return false;
   clear(*s);return true;
 }
 // Successful synchronization of the exact stream is a completion fence.
 // Caller must prevent new submissions until the fence has been processed.
 std::size_t confirm_stream(std::uint64_t stream)noexcept{
   std::size_t n=0;
   for(auto& s:slots_)if(s.ticket.value&&s.stream==stream&&s.phase!=Phase::reserved){clear(s);++n;}
   return n;
 }
 // A successful context-wide fence covers all submitted/uncertain work.
 std::size_t confirm_context()noexcept{
   std::size_t n=0;
   for(auto& s:slots_)if(s.ticket.value&&s.phase!=Phase::reserved){clear(s);++n;}
   return n;
 }
 void mark_uncertain()noexcept{
   for(auto& s:slots_)if(s.ticket.value)s.phase=Phase::uncertain;
 }
 bool pending_stream(std::uint64_t stream)const noexcept{
   for(const auto& s:slots_)if(s.ticket.value&&s.stream==stream)return true;
   return false;
 }
 bool empty()const noexcept{
   for(const auto& s:slots_)if(s.ticket.value)return false;
   return true;
 }
};
}
