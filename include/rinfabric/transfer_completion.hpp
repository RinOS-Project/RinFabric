// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/device_leases.hpp>
#include <rinfabric/host_allocations.hpp>
#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>
#include <atomic>
#include <cstdlib>
#include <rinfabric/async_upload_chunks.hpp>
#include <memory>
#include <new>
#include <cstring>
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
// Shared process-wide budget for early-collected download bytes. Allocation
// happens before any DMA is submitted; move-only ownership releases on retirement.
class DeferredDownload {
 static inline std::atomic<std::size_t> used_{0},peak_{0};
 std::unique_ptr<unsigned char[]> data_;
 std::size_t size_=0;
public:
 static constexpr std::size_t limit=256ull*1024*1024;
 // Immutable process-wide cap; invalid settings disable scratch allocation.
 static std::size_t configured_limit()noexcept{
   static const auto value=parse_async_byte_limit(std::getenv("RINFABRIC_ASYNC_DOWNLOAD_BUDGET_BYTES"),limit);
   return value;
 }
 static std::size_t used_bytes()noexcept{return used_.load();}
 // Charged high-water includes in-progress allocations, even if new fails.
 static std::size_t peak_bytes()noexcept{return peak_.load();}
 DeferredDownload()=default;
 DeferredDownload(const DeferredDownload&)=delete;
 DeferredDownload& operator=(const DeferredDownload&)=delete;
 DeferredDownload(DeferredDownload&& x)noexcept:data_(std::move(x.data_)),size_(std::exchange(x.size_,0)){}
 DeferredDownload& operator=(DeferredDownload&& x)noexcept{
   if(this!=&x){reset();data_=std::move(x.data_);size_=std::exchange(x.size_,0);}return *this;
 }
 ~DeferredDownload(){reset();}
 void reset()noexcept{data_.reset();if(size_)used_.fetch_sub(std::exchange(size_,0));}
 bool allocate(std::size_t n)noexcept{
   const auto budget=configured_limit();
   if(!n||n>budget||size_)return false;
   auto used=used_.load();
   while(used<=budget-n){
     if(used_.compare_exchange_weak(used,used+n)){
       auto high=peak_.load();while(high<used+n&&!peak_.compare_exchange_weak(high,used+n)){}
       data_.reset(new(std::nothrow) unsigned char[n]);
       if(!data_){used_.fetch_sub(n);return false;}
       size_=n;return true;
     }
   }
   return false;
 }
 unsigned char* data()noexcept{return data_.get();}
 std::size_t size()const noexcept{return size_;}
};
class TransferCompletion {
public:
 enum class Phase {reserved,submitted,uncertain};
 // A collection callback can return a validated prefix and a retryable
 // not-ready status, or an ambiguous/fatal failure that blocks writeback.
 struct WritebackBatchResult {
   enum class State {complete,not_ready,uncertain};
   State state=State::uncertain;
   std::size_t bytes=0;
 };
 struct NoWritebackBatch {
   template<class Parts> std::optional<WritebackBatchResult> operator()(Parts,unsigned char*)const noexcept{return {};}
 };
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
   bool kernel=false,unknown_kernel=false;
   std::uint64_t kernel_src=0,kernel_dst=0;
   void* writeback=nullptr;
   std::size_t writeback_bytes=0;
   bool writeback_blocked=false;
   struct Segment {std::size_t offset=0,bytes=0;std::uint64_t remote=0;};
   std::array<Segment,8> segments{};
   std::size_t segment_count=0;
   std::size_t staged_prefix=0;
   DeferredDownload staged;
   std::unique_ptr<std::uint64_t[]> receipts;
   std::size_t receipt_count=0,receipt_cursor=0;
 };
 std::array<Slot,capacity> slots_{};
 std::size_t poll_cursor_=0,native_poll_cursor_=0,kernel_poll_cursor_=0;
 struct Dependency {CompletionStream stream{};TicketSet tickets{};std::size_t queued_pins=0;};
 std::array<Dependency,capacity> dependencies_{};
 void prune_dependencies()noexcept{
   for(auto& d:dependencies_)if(d.stream.valid()){
     bool live=false;for(auto& id:d.tickets.ids){if(id&&!find(Ticket{id}))id=0;if(id)live=true;}
     if(!live&&!d.queued_pins)d=Dependency{};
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
 // Server-side opaque kernel marker. No buffer argument list is a
 // proof of a kernel's footprint (globals/indirect pointers exist).
 // It participates in the same exact stream/event dependency snapshots,
 // but has no transfer receipt or speculative buffer lease.
 std::optional<Ticket> reserve_unknown_kernel(CompletionStream stream)noexcept{
   if(!stream.valid()||next_==std::numeric_limits<std::uint64_t>::max())return {};
   for(auto& slot:slots_)if(!slot.ticket.value){
     slot.ticket={next_++};slot.stream=stream;slot.phase=Phase::reserved;
     slot.kernel=slot.unknown_kernel=true;return slot.ticket;
   }
   return {};
 }
 // Server-proven bounded kernel: retain whole-allocation leases even
 // when the actual validated byte interval is smaller. No wire receipt.
 std::optional<Ticket> reserve_bounded_kernel(CompletionStream stream,Resources&& resources,
     std::uint64_t src,std::uint64_t dst)noexcept{
   if(!src||!dst||!resources.source||!resources.destination)return {};
   auto ticket=reserve(stream,std::move(resources));if(!ticket)return {};
   auto* slot=find(*ticket);slot->kernel=true;slot->kernel_src=src;slot->kernel_dst=dst;return ticket;
 }
 bool has_kernel()const noexcept{
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.kernel)return true;
   return false;
 }
 bool has_kernel(CompletionStream stream)const noexcept{
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.kernel&&slot.stream==stream)return true;
   return false;
 }
 bool bounded_kernel_uses(std::uint64_t handle)const noexcept{
   if(!handle)return false;
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.kernel&&!slot.unknown_kernel&&
       (slot.kernel_src==handle||slot.kernel_dst==handle))return true;
   return false;
 }
 bool has_unknown_kernel()const noexcept{
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.unknown_kernel)return true;
   return false;
 }
 bool has_unknown_kernel(CompletionStream stream)const noexcept{
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.unknown_kernel&&slot.stream==stream)return true;
   return false;
 }
 // A bounded rotating snapshot of streams containing submitted tracked
 // kernels. Never query a reserved or uncertain marker as proof.
 static constexpr std::size_t kernel_poll_limit=4;
 std::array<CompletionStream,kernel_poll_limit> pollable_kernel_streams()noexcept{
   std::array<CompletionStream,kernel_poll_limit> result{};
   std::size_t n=0;
   for(std::size_t visited=0;visited<capacity&&n<result.size();++visited){
     const auto& slot=slots_[kernel_poll_cursor_++%capacity];
     if(!slot.ticket.value||!slot.kernel||slot.phase!=Phase::submitted)continue;
     bool duplicate=false;
     for(std::size_t i=0;i<n;++i)if(result[i]==slot.stream){duplicate=true;break;}
     if(!duplicate)result[n++]=slot.stream;
   }
   return result;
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
 // Reserve the dependency destination before dispatch, but do not publish
 // speculative edges. Pins survive pruning even when no tickets exist yet.
 std::optional<std::size_t> reserve_queued_command(CompletionStream stream)noexcept{
   auto index=prepare_wait(stream);
   if(!index)return {};
   auto& d=dependencies_[*index];
   if(d.queued_pins>=capacity)return {};
   d.stream=stream;++d.queued_pins;return index;
 }
 // Called in FIFO acknowledgement order, BEFORE the current ticket leaves
 // reserved phase. Only the positively submitted prefix contributes edges.
 std::optional<CommandPlan> prepare_queued_command(std::size_t index,CompletionStream stream,const TicketSet& extra)const noexcept{
   if(index>=dependencies_.size()||dependencies_[index].stream!=stream||!dependencies_[index].queued_pins)return {};
   auto tickets=implicit_dependencies(stream);
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.phase!=Phase::reserved&&extra.contains(slot.ticket.value))
     tickets.add(slot.ticket.value);
   return CommandPlan{index,tickets};
 }
 std::optional<CommandPlan> prepare_queued_command(std::size_t index,CompletionStream stream)const noexcept{
   return prepare_queued_command(index,stream,TicketSet{});
 }
 void release_queued_command(std::size_t index,CompletionStream stream)noexcept{
   if(index>=dependencies_.size())return;
   auto& d=dependencies_[index];
   if(d.stream==stream&&d.queued_pins)--d.queued_pins;
 }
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
 template<class Collect,class Batch=NoWritebackBatch> bool collect_dependencies(const TicketSet& tickets,Collect&& collect,Batch&& batch=NoWritebackBatch{}){
   for(auto& slot:slots_)if(slot.ticket.value&&slot.writeback&&tickets.contains(slot.ticket.value)){
     if(!collect_slot(slot,collect,batch))return false;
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
 // Preallocate scratch before enqueue; early collection never writes user memory.
 bool prepare_streaming_writeback(Ticket t)noexcept{
   auto s=find(t);return s&&s->phase==Phase::reserved&&s->writeback&&!s->segment_count&&s->staged.allocate(s->writeback_bytes);
 }
 // Move worker-private, already collected bytes into the reserved ledger.
 // No allocation, no host write and no duplicate budget charge at handoff.
 bool adopt_streaming_writeback(Ticket t,DeferredDownload&& scratch,std::size_t prefix)noexcept{
   auto s=find(t);
   if(!s||s->phase!=Phase::reserved||!s->writeback||s->segment_count||s->staged.size()||
      scratch.size()!=s->writeback_bytes||prefix>scratch.size())return false;
   s->staged=std::move(scratch);s->staged_prefix=prefix;return true;
 }
 template<class Collect> bool stage_writeback_wave(Ticket t,Collect&& collect){
   auto s=find(t);if(!s||s->phase!=Phase::reserved||!s->staged.size()||!s->segment_count)return false;
   for(std::size_t i=0;i<s->segment_count;++i){
     auto& part=s->segments[i];if(!part.bytes)continue;
     if(part.offset!=s->staged_prefix||!part.remote||!collect(part.remote,s->staged.data()+part.offset,part.bytes))return false;
     s->staged_prefix+=part.bytes;part.bytes=0;
   }
   s->segment_count=0;return true;
 }
 // Segment offsets must form a contiguous prefix; zero remote ID means
 // an ambiguous submission and must never be treated as completed.
 bool append_writeback(Ticket t,std::size_t offset,std::size_t bytes,std::uint64_t remote)noexcept{
   auto s=find(t);if(!s||s->phase!=Phase::reserved||!s->writeback||!bytes||s->segment_count==s->segments.size())return false;
   const auto expected=s->segment_count?s->segments[s->segment_count-1].offset+s->segments[s->segment_count-1].bytes:s->staged_prefix;
   if(offset!=expected||offset>s->writeback_bytes||bytes>s->writeback_bytes-offset)return false;
   for(std::size_t i=0;i<s->segment_count;++i)if(!s->segments[i].remote)return false;
   s->segments[s->segment_count++]={offset,bytes,remote};return true;
 }
 // Internal metadata corruption is not proof of a complete writeback.
 void block_writeback(Ticket t)noexcept{
   auto s=find(t);if(s&&s->writeback)s->writeback_blocked=true;
 }
 bool set_remote_ticket(Ticket t,std::uint64_t remote)noexcept{
   auto s=find(t);return s&&remote&&!s->segment_count&&append_writeback(t,0,s->writeback_bytes,remote);
 }
 // A definite rejection leaves only the acknowledged prefix. No suffix
 // writeback is invented. Keep the original range lease until fence.
 bool finish_writeback_prefix(Ticket t,std::size_t bytes)noexcept{
   auto s=find(t);if(!s||s->phase!=Phase::reserved)return false;
   if(!s->segment_count)return bytes==s->staged_prefix&&bytes!=0;
   const auto& last=s->segments[s->segment_count-1];
   return bytes==last.offset+last.bytes&&bytes<=s->writeback_bytes;
 }
private:
 template<class Collect,class Batch> static bool collect_slot(Slot& s,Collect& collect,Batch& batch){
   if(s.writeback_blocked||(!s.segment_count&&!s.staged_prefix))return false;
   if(s.staged_prefix){std::memcpy(s.writeback,s.staged.data(),s.staged_prefix);s.staged_prefix=0;}
   for(std::size_t i=0;i<s.segment_count;){
     auto& part=s.segments[i];
     if(!part.bytes){++i;continue;} // already collected, never replay
     if(!part.remote)return false;
     auto* destination=static_cast<unsigned char*>(s.writeback)+part.offset;
     // Only one logical writeback slot per batch; never cross a fence
     // boundary or an unknown ID. The caller may choose a shorter prefix.
     std::size_t end=i+1,offset=part.offset+part.bytes;
     while(end<s.segment_count&&s.segments[end].remote&&s.segments[end].bytes&&s.segments[end].offset==offset){
       offset+=s.segments[end].bytes;++end;
     }
     std::optional<WritebackBatchResult> result;
     try{result=batch(std::span<const Slot::Segment>(s.segments).subspan(i,end-i),destination);}
     catch(...){s.writeback_blocked=true;return false;}
     if(result){
       std::size_t bytes=0,next=i;
       while(next<end&&bytes<result->bytes)bytes+=s.segments[next++].bytes;
       if(bytes!=result->bytes||(result->state==WritebackBatchResult::State::complete&&next==i)){
         s.writeback_blocked=true;return false;
       }
       for(;i<next;++i)s.segments[i].bytes=0;
       if(result->state!=WritebackBatchResult::State::complete){
         if(result->state==WritebackBatchResult::State::uncertain)s.writeback_blocked=true;
         return false;
       }
       continue;
     }
     if(!collect(part.remote,destination,part.bytes))return false;
     part.bytes=0;++i;
   }
   s.writeback=nullptr;s.writeback_bytes=0;s.segment_count=0;s.staged.reset();return true;
 }
public:
 // Called under context lock, NOT host ledger lock, after a positive GPU fence.
 // Successful collection clears the writeback marker, not the resource leases.
 // Retrying a consumed ticket is forbidden; failed slots remain protected.
 template<class Collect,class Batch=NoWritebackBatch> bool collect_writebacks(std::optional<EventFence> fence,Collect&& collect,Batch&& batch=NoWritebackBatch{}){
   for(auto& s:slots_)if(s.ticket.value&&s.writeback&&(!fence||(s.stream==fence->stream&&s.ticket.value<=fence->through))){
     if(!collect_slot(s,collect,batch))return false;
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
 // Allocate the bounded receipt list before submission; no allocation is
 // permitted when recording a successful remote acknowledgement.
 std::span<std::uint64_t> prepare_receipts(Ticket t,std::size_t count)noexcept{
   auto s=find(t);
   if(!s||s->phase!=Phase::reserved||s->writeback||s->receipts||!count||count>async_stream_upload_max_chunks)return {};
   s->receipts.reset(new(std::nothrow) std::uint64_t[count]{});
   if(!s->receipts)return {};
   s->receipt_count=count;
   return {s->receipts.get(),count};
 }
 struct ReceiptPoll {Ticket local{};std::uint64_t remote=0;};
 // At most one pending receipt per logical transfer in a snapshot.
 // Rotate within a transfer, so a pending first receipt cannot hide others.
 std::array<ReceiptPoll,capacity> pollable_receipts(std::size_t budget=capacity)noexcept{
   std::array<ReceiptPoll,capacity> result{};
   std::size_t n=0;
   for(std::size_t visited=0;visited<capacity&&n<budget;++visited){
     auto& s=slots_[poll_cursor_++%capacity];
     if(!s.ticket.value||s.phase!=Phase::submitted||s.writeback||!s.receipts)continue;
     for(std::size_t i=0;i<s.receipt_count;++i){
       const auto j=s.receipt_cursor++%s.receipt_count;
       if(s.receipts[j]){result[n++]={s.ticket,s.receipts[j]};break;}
     }
   }
   return result;
 }
 // An invalid/evicted remote receipt is not proof of completion.
 // Drop the receipt list only; keep the logical transfer and all leases.
 bool forget_receipts(Ticket t)noexcept{
   auto s=find(t);
   if(!s||s->phase!=Phase::submitted||!s->receipts)return false;
   s->receipts.reset();s->receipt_count=0;s->receipt_cursor=0;return true;
 }
 bool confirm_receipt(Ticket t,std::uint64_t remote)noexcept{
   auto s=find(t);
   if(!s||s->phase!=Phase::submitted||s->writeback||!s->receipts||!remote)return false;
   bool found=false;
   for(std::size_t i=0;i<s->receipt_count;++i)if(s->receipts[i]==remote){
     if(found)return false; // duplicate receipts cannot establish completion
     found=true;
   }
   if(!found)return false;
   for(std::size_t i=0;i<s->receipt_count;++i)if(s->receipts[i]==remote)s->receipts[i]=0;
   for(std::size_t i=0;i<s->receipt_count;++i)if(s->receipts[i])return true;
   clear(*s);return true;
 }
 bool submitted(Ticket t)noexcept{
   auto s=find(t);if(!s||s->phase!=Phase::reserved)return false;
   if(s->receipts){
     // The entire list must be filled with distinct increasing session IDs
     // before it can become eligible for exact completion polling.
     for(std::size_t i=0;i<s->receipt_count;++i)
       if(!s->receipts[i]||(i&&s->receipts[i]<=s->receipts[i-1]))return false;
   }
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
 EventFence snapshot_dispatched(CompletionStream stream)const noexcept{
   std::uint64_t through=0;
   for(const auto& slot:slots_)if(slot.stream==stream&&slot.phase!=Phase::reserved)through=std::max(through,slot.ticket.value);
   return {stream,through};
 }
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
 // Only for a permanently disconnected REMOTE session, after all
 // local submission owners have joined. No more host writebacks can
 // arrive; discard pending bytes without publishing or claiming a fence.
 std::size_t discard_disconnected_remote()noexcept{
   std::size_t n=0;for(auto& s:slots_)if(s.ticket.value){clear(s);++n;}return n;
 }
 // A queued event error cannot turn its unexecuted suffix into DMA.
 void mark_dispatched_uncertain()noexcept{
   for(auto& s:slots_)if(s.ticket.value&&s.phase!=Phase::reserved)s.phase=Phase::uncertain;
 }
 void mark_uncertain()noexcept{
   for(auto& s:slots_)if(s.ticket.value)s.phase=Phase::uncertain;
 }
 bool submitted_pending(Ticket ticket)const noexcept{
   if(!ticket.value)return false;
   for(const auto& slot:slots_)if(slot.ticket.value==ticket.value)return slot.phase==Phase::submitted&&!slot.writeback;
   return false;
 }
 bool pending(Ticket ticket)const noexcept{
   if(!ticket.value)return false;
   for(const auto& slot:slots_)if(slot.ticket.value==ticket.value)return true;
   return false;
 }
 bool pending_stream(CompletionStream stream)const noexcept{
   for(const auto& s:slots_)if(s.ticket.value&&s.stream==stream)return true;
   return false;
 }
 // Internal polling may not publish deferred host bytes or retire uncertain
 // submissions. The stream list is a bounded snapshot under context lock.
 std::array<CompletionStream,capacity> pollable_streams()const noexcept{
   std::array<CompletionStream,capacity> result{};
   std::size_t n=0;
   for(const auto& slot:slots_)if(slot.ticket.value&&slot.phase==Phase::submitted&&!slot.writeback){
     bool duplicate=false;
     for(std::size_t i=0;i<n;++i)if(result[i]==slot.stream){duplicate=true;break;}
     if(!duplicate)result[n++]=slot.stream;
   }
   return result;
 }
 // Native per-thread default streams can be queried only by their
 // original submitting thread. Zero means no PTDS is eligible (idle worker).
 std::array<CompletionStream,capacity> pollable_native_streams(std::size_t budget,std::uint64_t owner_thread=0)noexcept{
   std::array<CompletionStream,capacity> result{};
   std::size_t n=0;
   for(std::size_t visited=0;visited<capacity&&n<budget;++visited){
     const auto& slot=slots_[native_poll_cursor_++%capacity];
     if(!slot.ticket.value||slot.phase!=Phase::submitted||slot.writeback||slot.receipts)continue;
     const auto stream=slot.stream;
     if(stream.kind==CompletionStream::Kind::per_thread&&stream.id!=owner_thread)continue;
     bool duplicate=false;
     for(std::size_t i=0;i<n;++i)if(result[i]==stream){duplicate=true;break;}
     if(!duplicate)result[n++]=stream;
   }
   return result;
 }
 std::size_t confirm_polled_stream(CompletionStream stream)noexcept{
   std::size_t n=0;
   for(auto& slot:slots_)if(slot.ticket.value&&slot.stream==stream&&slot.phase==Phase::submitted&&!slot.writeback){clear(slot);++n;}
   return n;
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
