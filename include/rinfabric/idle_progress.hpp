// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/context_gate.hpp>
#include <chrono>
#include <thread>
#include <utility>
#include <cstdint>
namespace rinfabric {
// The caller owns the map and cursor. The shared gate pins all entries;
// try-lock only: an idle pass must not queue behind an application operation.
// Visit at most one context per pass and advance even when it is busy.
template<class Map,class Poll>
bool try_idle_context(ContextGate& gate,Map& contexts,std::uintptr_t& cursor,Poll&& poll){
 auto shared=gate.try_shared();
 if(!shared.owns_lock()||contexts.empty())return false;
 auto first=contexts.end(),next=contexts.end();
 for(auto i=contexts.begin();i!=contexts.end();++i){
   if(first==contexts.end()||i->first<first->first)first=i;
   if(i->first>cursor&&(next==contexts.end()||i->first<next->first))next=i;
 }
 if(next==contexts.end())next=first;
 cursor=next->first;
 auto& context=*next->second;
 std::unique_lock operation(context.operation_mutex,std::try_to_lock);
 if(!operation.owns_lock())return false;
 poll(context);return true;
}
// Owner must stop/join before destroying captured state. The callback must
// be bounded and must never wait for the exclusive owner while stopping.
class IdleProgress {
 std::jthread worker_;
public:
 IdleProgress()=default;
 IdleProgress(const IdleProgress&)=delete;
 IdleProgress& operator=(const IdleProgress&)=delete;
 ~IdleProgress(){stop();}
 template<class Poll> void start(std::chrono::milliseconds interval,Poll&& poll){
   if(worker_.joinable()||interval<=std::chrono::milliseconds::zero())return;
   worker_=std::jthread([interval,fn=std::forward<Poll>(poll)](std::stop_token stop)mutable{
     while(!stop.stop_requested()){
       std::this_thread::sleep_for(interval);
       if(stop.stop_requested())break;
       try{fn();}catch(...){break;} // fail closed; never unwind a worker
     }
   });
 }
 void stop(){
   if(worker_.joinable()){worker_.request_stop();worker_.join();}
 }
};
}
