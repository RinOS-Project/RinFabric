// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/context_gate.hpp>
#include <thread>
#include <functional>
#include <barrier>
#include <atomic>
#include <future>
#include <chrono>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(){
 ContextGate gate;std::mutex a,b,c,d;
 unsigned count=0;
 std::barrier start(2);
 auto run=[&](std::mutex& x,std::mutex& y){
   start.arrive_and_wait();
   for(unsigned i=0;i<2000;++i){auto g=gate.shared();ContextPairLock lock(x,y);++count;}
 };
 std::thread x(run,std::ref(a),std::ref(b)),y(run,std::ref(b),std::ref(a));x.join();y.join();
 if(count!=4000)return 1;
 {auto g=gate.shared();ContextPairLock lock(a,a);++count;}
 if(count!=4001)return 2;
 std::promise<void> entered,release;
 auto ready=entered.get_future(),stop=release.get_future();
 auto first=std::async(std::launch::async,[&]{auto g=gate.shared();ContextPairLock lock(a,b);entered.set_value();stop.wait();});
 ready.wait();
 auto second=std::async(std::launch::async,[&]{auto g=gate.shared();ContextPairLock lock(c,d);return 1;});
 bool independent=second.wait_for(2s)==std::future_status::ready;
 release.set_value();first.get();
 if(second.get()!=1||!independent)return 3;
 return 0;
}
