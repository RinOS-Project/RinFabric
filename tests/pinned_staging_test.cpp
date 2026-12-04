// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/pinned_staging.hpp>
#include <memory>
#include <array>
#include <barrier>
#include <thread>
using namespace rinfabric;
int main(){
 using namespace std::chrono_literals;
 if(pinned_idle_reclaimable(1s,true,30s,true)||!pinned_idle_reclaimable(2s,true,30s,true)||
    !pinned_idle_reclaimable(0s,false,30s,true)||pinned_idle_reclaimable(29s,true,30s,false)||
    !pinned_idle_reclaimable(30s,true,30s,false)||!pinned_idle_reclaimable(1s,true,1s,true))return 26;
 PinnedBudget b;
 // A rejected batch never consumes a prefix of the global budget.
 if(!b.reserve(63)||b.reserve(2)||b.reserve(65)||b.used()!=63*PinnedBudget::chunk)return 27;
 if(!b.reserve(1)||b.used()!=PinnedBudget::limit)return 28;
 for(unsigned i=0;i<64;++i)b.release();
 // Competing multi-chunk batches cannot split the last eight chunks.
 if(!b.reserve(56))return 29;
 std::array<bool,2> won{};
 std::barrier start(3);
 std::jthread left([&]{start.arrive_and_wait();won[0]=b.reserve(8);});
 std::jthread right([&]{start.arrive_and_wait();won[1]=b.reserve(8);});
 start.arrive_and_wait();left.join();right.join();
 if(won[0]==won[1]||b.used()!=PinnedBudget::limit)return 30;
 for(unsigned i=0;i<64;++i)b.release();
 {
   PinnedSessionBudget quota(b);
   const auto cap=quota.effective_limit()/PinnedBudget::chunk;
   if(!quota.reserve(cap-1)||quota.reserve(2)||quota.used()!=(cap-1)*PinnedBudget::chunk)return 31;
   if(!quota.reserve()||quota.used()!=cap*PinnedBudget::chunk)return 32;
   for(std::size_t i=0;i<cap;++i)quota.release();
   if(b.used()||quota.peak()!=cap*PinnedBudget::chunk||b.peak()!=PinnedBudget::limit)return 33;
 }
 // Distinguish local quota denial from shared pressure; cancellation is idempotent
 // and does not return any bytes that were already admitted.
 {
   PinnedBudget global;PinnedSessionBudget session(global);
   const auto cap=session.effective_limit()/PinnedBudget::chunk;
   if(session.reserve_ordered_result(cap+1,1)!=PinnedAdmission::quota_limit||global.has_waiters())return 44;
   if(!global.reserve(64))return 45;
   if(session.reserve_ordered_result(1,1)!=PinnedAdmission::contended||!global.has_waiters()||session.used())return 46;
   session.cancel_wait();session.cancel_wait();
   if(global.has_waiters()||global.used()!=PinnedBudget::limit)return 47;
   global.release();
   if(session.reserve_ordered_result(1,1)!=PinnedAdmission::admitted||session.used()!=PinnedBudget::chunk)return 48;
   session.cancel_wait();if(session.used()!=PinnedBudget::chunk||global.used()!=PinnedBudget::limit)return 49;
   session.release();for(unsigned i=0;i<63;++i)global.release();
   if(global.used())return 50;
 }
 // A smaller newcomer cannot jump a blocked head; retries do not renew expiry.
 {
   PinnedBudget fifo;int a=0,c=0;
   const auto t=std::chrono::steady_clock::now();
   if(!fifo.reserve(64)||fifo.reserve_ordered(&a,8,8,t)||fifo.reserve_ordered(&c,1,1,t))return 34;
   fifo.release();
   if(fifo.reserve_ordered(&c,1,1,t)||fifo.reserve()||!fifo.has_waiters(t))return 35;
   for(unsigned i=0;i<7;++i)fifo.release();
   if(!fifo.reserve_ordered(&a,8,8,t)||fifo.reserve_ordered(&c,1,1,t))return 36;
   fifo.release();if(!fifo.reserve_ordered(&c,1,1,t)||fifo.has_waiters(t))return 37;
   if(fifo.reserve_ordered(&a,8,8,t)||fifo.reserve_ordered(&a,8,8,t+2s)||fifo.has_waiters(t+3s))return 38;
   if(fifo.reserve_ordered(&a,8,8,t+3s)||fifo.reserve_ordered(&c,1,1,t+3s)||fifo.reserve_ordered(&a,7,7,t+3s))return 39;
   fifo.release();if(!fifo.reserve_ordered(&c,1,1,t+3s)||!fifo.reserve_ordered(&a,7,0,t+3s)||fifo.has_waiters(t+3s))return 40;
   {PinnedSessionBudget gone(fifo);if(gone.reserve_ordered(1,1)||!fifo.has_waiters())return 41;}
   if(fifo.has_waiters())return 42;
   for(unsigned i=0;i<64;++i)fifo.release();
   if(fifo.used())return 43;
 }
 if(PinnedSessionBudget::adaptive()){
   PinnedSessionBudget first(b);
   if(first.effective_limit()!=PinnedBudget::limit)return 19;
   for(unsigned i=0;i<64;++i)if(!first.reserve())return 20;
   {
     PinnedSessionBudget second(b);
     if(first.effective_limit()!=32*PinnedBudget::chunk||first.available()!=0||second.reserve())return 21;
     for(unsigned i=0;i<32;++i)first.release();
     for(unsigned i=0;i<32;++i)if(!second.reserve())return 22;
     if(second.reserve()||first.reserve())return 23;
     for(unsigned i=0;i<32;++i)second.release();
   }
   if(first.available()!=32*PinnedBudget::chunk)return 24;
   for(unsigned i=0;i<32;++i)first.release();
   return b.used()?25:0;
 }
 for(unsigned i=0;i<64;++i)if(!b.reserve())return 1;
 if(b.reserve()||b.used()!=PinnedBudget::limit)return 2;
 for(unsigned i=0;i<64;++i)b.release();
 PinnedStaging s(b);auto data=std::make_unique<std::uint8_t[]>(PinnedBudget::chunk);
 if(s.ensure([](void**){return false;})||b.used())return 3;
 if(!s.ensure([&](void** p){*p=data.get();return true;})||s.bytes().size()!=PinnedBudget::chunk)return 4;
 s.mark_uncertain();if(!s.bytes().empty()||s.close([](void*){return true;})||b.used()!=PinnedBudget::chunk)return 5;
 s.confirm_idle();if(!s.close([](void*){return true;})||b.used())return 6;
 if(s.ensure([&](void** p){*p=data.get();return false;})||b.used()!=PinnedBudget::chunk||!s.bytes().empty())return 7;
 s.confirm_idle();if(!s.close([](void*){return true;})||b.used())return 8;
 PinnedSessionBudget first(b),second(b),third(b),fourth(b),fifth(b);
 for(auto* q:{&first,&second,&third,&fourth}){
   for(unsigned i=0;i<16;++i)if(!q->reserve())return 9;
   if(q->reserve()||q->used()!=PinnedSessionBudget::limit)return 10;
 }
 if(fifth.reserve()||fifth.used()||b.used()!=PinnedBudget::limit)return 11;
 first.release();
 if(!fifth.reserve()||b.used()!=PinnedBudget::limit)return 12;
 fifth.release();
 for(unsigned i=0;i<15;++i)first.release();
 for(auto* q:{&second,&third,&fourth})for(unsigned i=0;i<16;++i)q->release();
 if(b.used())return 13;
 PinnedStaging<PinnedSessionBudget> local(first);
 if(!local.ensure([&](void** p){*p=data.get();return true;}))return 14;
 if(first.used()!=PinnedBudget::chunk||b.used()!=PinnedBudget::chunk)return 15;
 local.mark_uncertain();
 if(local.close([](void*){return true;})||first.used()!=PinnedBudget::chunk)return 16;
 local.confirm_idle();
 if(!local.close([](void*){return true;})||first.used()||b.used())return 17;
 // Eight independent owner threads compete for the same global budget.
 std::array<unsigned,8> acquired{};
 std::barrier phase(9);
 std::array<std::jthread,8> workers;
 for(std::size_t i=0;i<workers.size();++i)workers[i]=std::jthread([&,i]{
   PinnedSessionBudget quota(b);
   phase.arrive_and_wait();
   while(quota.reserve())++acquired[i];
   phase.arrive_and_wait();
   phase.arrive_and_wait();
   for(unsigned n=0;n<acquired[i];++n)quota.release();
 });
 phase.arrive_and_wait();
 phase.arrive_and_wait();
 unsigned total=0;bool valid=true;
 for(auto n:acquired){total+=n;if(n>16)valid=false;}
 valid=valid&&total==64&&b.used()==PinnedBudget::limit;
 phase.arrive_and_wait();
 for(auto& worker:workers)worker.join();
 if(!valid||b.used()||b.peak()!=PinnedBudget::limit)return 18;
 return 0;
}
