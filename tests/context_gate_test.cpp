// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/context_gate.hpp>
#include <rinfabric/idle_progress.hpp>
#include <unordered_map>
#include <memory>
#include <atomic>
#include <future>
#include <chrono>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(){
 ContextGate gate;
 std::promise<void> entered,release;
 auto ready=entered.get_future();auto stop=release.get_future();
 auto first=std::async(std::launch::async,[&]{auto lock=gate.shared();entered.set_value();stop.wait();});
 ready.wait();
 auto second=std::async(std::launch::async,[&]{auto lock=gate.shared();return 1;});
 bool parallel=second.wait_for(2s)==std::future_status::ready;
 release.set_value();first.get();if(second.get()!=1||!parallel)return 1;
 std::promise<void> attempt;
 auto attempted=attempt.get_future();
 std::future<int> writer;
 bool excluded=false;
 {
   auto lock=gate.shared();
   writer=std::async(std::launch::async,[&]{attempt.set_value();auto exclusive=gate.exclusive();return 2;});
   attempted.wait();excluded=writer.wait_for(50ms)==std::future_status::timeout;
 }
 if(writer.get()!=2||!excluded)return 2;
 struct Context {std::mutex operation_mutex;unsigned visits=0;};
 std::unordered_map<std::uintptr_t,std::unique_ptr<Context>> contexts;
 for(auto id:{3u,1u,2u})contexts.emplace(id,std::make_unique<Context>());
 std::uintptr_t cursor=0;
 auto poll=[&](Context& c){++c.visits;};
 // A lifecycle owner excludes the idle pass without blocking.
 {
   auto exclusive=gate.exclusive();
   auto attempt=std::async(std::launch::async,[&]{return try_idle_context(gate,contexts,cursor,poll);});
   if(attempt.wait_for(2s)!=std::future_status::ready||attempt.get()||cursor)return 3;
 }
 // Busy context 1 is skipped, and cursor advances so 2 and 3 get service.
 {
   auto held=std::unique_lock(contexts.at(1)->operation_mutex);
   auto attempt=std::async(std::launch::async,[&]{return try_idle_context(gate,contexts,cursor,poll);});
   if(attempt.wait_for(2s)!=std::future_status::ready||attempt.get()||cursor!=1)return 4;
 }
 if(!try_idle_context(gate,contexts,cursor,poll)||cursor!=2||
    !try_idle_context(gate,contexts,cursor,poll)||cursor!=3||
    !try_idle_context(gate,contexts,cursor,poll)||cursor!=1)return 5;
 for(const auto& [id,c]:contexts)if(c->visits!=1)return 6;
 // Worker makes progress without API calls; stop/join under the exclusive
 // gate is safe because its callback never blocks acquiring the gate.
 IdleProgress idle;
 std::promise<void> tick;
 auto ready_tick=tick.get_future();
 std::atomic<unsigned> ticks=0;
 idle.start(1ms,[&]{
   try_idle_context(gate,contexts,cursor,[&](Context& c){
     ++c.visits;if(++ticks==1)tick.set_value();
   });
 });
 if(ready_tick.wait_for(2s)!=std::future_status::ready){idle.stop();return 7;}
 {
   auto exclusive=gate.exclusive();
   idle.stop();contexts.clear();
 }
 auto stopped=ticks.load();
 std::this_thread::sleep_for(5ms);
 if(!stopped||ticks.load()!=stopped)return 8;
 // Restart after all contexts have closed.
 std::promise<void> restarted;
 auto restarted_ready=restarted.get_future();
 idle.start(1ms,[&]{restarted.set_value();});
 if(restarted_ready.wait_for(2s)!=std::future_status::ready){idle.stop();return 9;}
 idle.stop();
 return 0;
}
