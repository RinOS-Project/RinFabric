// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/transfer_completion.hpp>
using namespace rinfabric;
int main(){
 HostAllocations hosts;
 DeviceLeases devices;
 TransferCompletion tracker;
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
 if(!devices.empty()||!hosts.release(*entry))return 15;
 return 0;
}
