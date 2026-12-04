// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/group_partition.hpp>
#include <atomic>
#include <chrono>
#include <thread>
using namespace rinfabric;
int main(){
  GroupPartition<unsigned,4,8> p{};
  if(!p.add(9,0)||!p.add(4,1)||!p.add(9,2)||!p.add(7,3)||!p.add(4,4))return 1;
  if(p.count!=3||p.total!=5||p.parts[0].key!=9||p.parts[0].count!=2||
     p.parts[0].indices[1]!=2||p.parts[1].indices[1]!=4||p.parts[2].indices[0]!=3)return 2;
  if(!p.add(8,5)||p.add(6,6)||p.add(0,6)||p.total!=6||p.count!=4)return 3;
  if(!p.add(9,6)||!p.add(8,7)||p.add(9,8))return 4;
  std::array<unsigned,4> contexts{1,2,3,4};
  if(!distinct_group_contexts<unsigned>(contexts))return 5;
  contexts[3]=2;if(distinct_group_contexts<unsigned>(contexts))return 6;
  contexts[3]=0;if(distinct_group_contexts<unsigned>(contexts))return 7;
  std::atomic<unsigned> entered{0},finished{0};
  std::array<int,4> results{};
  const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
  if(!run_group_workers(4,[&](std::size_t i)noexcept{
    entered.fetch_add(1);
    while(entered.load()!=4){
      if(std::chrono::steady_clock::now()>=deadline)return -1;
      std::this_thread::yield();
    }
    finished.fetch_add(1);return static_cast<int>(i+10);
  },results)||finished!=4||results!=std::array<int,4>{10,11,12,13})return 8;
  if(run_group_workers(0,[](auto){return 0;},results)||run_group_workers(5,[](auto){return 0;},results))return 9;
  return 0;
}
