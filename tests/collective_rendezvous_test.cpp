// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/collective_rendezvous.hpp>
#include <atomic>
#include <future>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(){
  const auto req=RendezvousRequest{2,128,0};
  const auto good=[](RendezvousResult r){return r.code==RendezvousCode::executed&&!r.backend_status;};
  auto deadline=[](){return std::chrono::steady_clock::now()+5s;};
  std::atomic<unsigned> executions=0;
  auto execute=[&](const RendezvousRequest& request,std::span<const RendezvousBuffers> b,TcpDeadline){
    ++executions;return request==req&&b.size()==2&&b[0].send==10&&b[1].send==20?0:1;
  };
  CollectiveRendezvous group(2);
  for(unsigned round=0;round<3;++round){
    auto a=std::async(std::launch::async,[&]{return group.submit(0,req,{10,11},deadline(),execute);});
    auto b=group.submit(1,req,{20,21},deadline(),execute);
    if(!good(a.get())||!good(b)||executions!=round+1)return 1;
  }
  CollectiveRendezvous mismatch(2);
  auto a=std::async(std::launch::async,[&]{return mismatch.submit(0,req,{10,11},deadline(),execute);});
  auto b=mismatch.submit(1,{2,256,0},{20,21},deadline(),execute);
  if(a.get().code!=RendezvousCode::mismatch||b.code!=RendezvousCode::mismatch||executions!=3)return 2;
  if(mismatch.submit(0,req,{10,11},deadline(),execute).code!=RendezvousCode::closed)return 3;
  CollectiveRendezvous timeout(2);
  if(timeout.submit(0,req,{10,11},std::chrono::steady_clock::now()+20ms,execute).code!=RendezvousCode::timeout||
     timeout.submit(1,req,{20,21},deadline(),execute).code!=RendezvousCode::closed||executions!=3)return 4;
  CollectiveRendezvous duplicate(2);
  auto first=std::async(std::launch::async,[&]{return duplicate.submit(0,req,{10,11},deadline(),execute);});
  auto second=duplicate.submit(0,req,{10,11},deadline(),execute);
  if(first.get().code!=RendezvousCode::mismatch||second.code!=RendezvousCode::mismatch||executions!=3)return 5;
  CollectiveRendezvous busy(2);
  std::promise<void> entered,release;
  auto entered_future=entered.get_future();auto ready=release.get_future();
  auto gated=[&](const RendezvousRequest&,std::span<const RendezvousBuffers>,TcpDeadline){entered.set_value();ready.wait();return 17;};
  auto x=std::async(std::launch::async,[&]{return busy.submit(0,req,{10,11},deadline(),gated);});
  auto y=std::async(std::launch::async,[&]{return busy.submit(1,req,{20,21},deadline(),gated);});
  const bool active=entered_future.wait_for(5s)==std::future_status::ready;
  const bool cannot_close=active&&!busy.close();
  release.set_value();
  auto xr=x.get(),yr=y.get();
  if(!cannot_close||xr.code!=RendezvousCode::executed||yr.code!=RendezvousCode::executed||xr.backend_status!=17||yr.backend_status!=17)return 6;
  if(busy.submit(0,req,{10,11},deadline(),execute).code!=RendezvousCode::closed||!busy.close())return 7;
  CollectiveRendezvous closed(2);
  auto z=std::async(std::launch::async,[&]{return closed.submit(0,req,{10,11},deadline(),execute);});
  if(!closed.close()||z.get().code!=RendezvousCode::closed)return 8;
  // Complete-rank group calls and rank-wise rounds may alternate.
  const std::array<RendezvousBuffers,2> buffers{{{10,11},{20,21}}};
  CollectiveRendezvous grouped(2);
  if(grouped.submit_group(req,std::span(buffers).first(1),deadline(),execute).code!=RendezvousCode::invalid||
     grouped.submit_group(req,buffers,std::chrono::steady_clock::now()-1ms,execute).code!=RendezvousCode::timeout||executions!=3)return 9;
  if(!good(grouped.submit_group(req,buffers,deadline(),execute))||executions!=4)return 10;
  auto ga=std::async(std::launch::async,[&]{return grouped.submit(0,req,{10,11},deadline(),execute);});
  auto gb=grouped.submit(1,req,{20,21},deadline(),execute);
  if(!good(ga.get())||!good(gb)||executions!=5)return 11;
  std::promise<void> group_enter,group_release;
  auto group_entered=group_enter.get_future();auto group_ready=group_release.get_future();
  auto grouped_worker=std::async(std::launch::async,[&]{
    return grouped.submit_group(req,buffers,deadline(),[&](auto&&,auto&&,auto){group_enter.set_value();group_ready.wait();return 23;});
  });
  const bool running=group_entered.wait_for(5s)==std::future_status::ready;
  const bool denied=running&&!grouped.close()&&
    grouped.submit(0,req,{10,11},deadline(),execute).code==RendezvousCode::busy&&
    grouped.submit_group(req,buffers,deadline(),execute).code==RendezvousCode::busy;
  group_release.set_value();
  auto result=grouped_worker.get();
  if(!denied||result.code!=RendezvousCode::executed||result.backend_status!=23||executions!=5)return 12;
  if(grouped.submit_group(req,buffers,deadline(),execute).code!=RendezvousCode::closed||!grouped.close())return 13;
  return 0;
}
