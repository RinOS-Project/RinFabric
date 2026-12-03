// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/transfer_completion.hpp>
namespace rinfabric {
// Context-owned, externally serialized, independent of lease retirement.
// Public fences may remove tickets before their event handles are reclaimed.
class NativeCompletionEvents {
public:
 struct Entry {
   TransferCompletion::Ticket ticket{};
   std::uintptr_t handle=0;
   bool recorded=false,quarantined=false;
 };
 static constexpr auto capacity=TransferCompletion::capacity;
private:
 std::array<Entry,capacity> entries_{};
 std::size_t cursor_=0;
public:
 Entry* reserve(TransferCompletion::Ticket ticket)noexcept{
   if(!ticket.value)return nullptr;
   for(auto& e:entries_)if(e.ticket.value==ticket.value)return nullptr;
   for(auto& e:entries_)if(!e.ticket.value){e.ticket=ticket;return &e;}
   return nullptr;
 }
 // No retry of a possibly consumed native handle after failed destruction.
 void finish_destroy(Entry& e,bool confirmed)noexcept{
   if(confirmed)e={};
   else{e.recorded=false;e.quarantined=true;}
 }
 bool quarantined()const noexcept{
   for(const auto& e:entries_)if(e.quarantined)return true;
   return false;
 }
 bool empty()const noexcept{
   for(const auto& e:entries_)if(e.ticket.value)return false;
   return true;
 }
 // A positive public fence may remove the ticket, but never the handle.
 Entry* retired(const TransferCompletion& ledger)noexcept{
   for(auto& e:entries_)if(e.ticket.value&&!e.quarantined&&!ledger.pending(e.ticket))return &e;
   return nullptr;
 }
 Entry* next_poll(const TransferCompletion& ledger)noexcept{
   for(std::size_t i=0;i<capacity;++i){
     auto& e=entries_[cursor_++%capacity];
     if(e.ticket.value&&e.handle&&e.recorded&&!e.quarantined&&ledger.submitted_pending(e.ticket))return &e;
   }
   return nullptr;
 }
};
}
