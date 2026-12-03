// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/context_gate.hpp>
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
 return 0;
}
