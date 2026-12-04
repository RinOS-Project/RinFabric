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
  // Rank-major and operation-major staging match by per-rank ordinal.
  CollectiveBatch batch(2);
  const RendezvousRequest second_req{1,64,0};
  if(!batch.add(0,req,{10,11})||!batch.add(0,second_req,{30,31})||
     !batch.add(1,req,{20,21})||!batch.add(1,second_req,{40,41})||!batch.complete()||batch.size()!=2)return 14;
  CollectiveRendezvous multi(2);
  std::size_t completed=99;
  unsigned calls=0;
  auto batch_exec=[&](const RendezvousRequest& request,std::span<const RendezvousBuffers> b,TcpDeadline){
    ++calls;
    if(multi.close()||multi.submit_group(req,buffers,deadline(),execute).code!=RendezvousCode::busy)return 90;
    return (calls==1&&request==req&&b[0].send==10&&b[1].send==20)||
           (calls==2&&request==second_req&&b[0].send==30&&b[1].send==40)?0:91;
  };
  if(!good(multi.submit_batch(batch,deadline(),completed,batch_exec))||completed!=2||calls!=2)return 15;
  CollectiveBatch incomplete(2);
  incomplete.add(0,req,{10,11});
  if(multi.submit_batch(incomplete,deadline(),completed,batch_exec).code!=RendezvousCode::invalid||completed||calls!=2)return 16;
  CollectiveBatch wrong(2);wrong.add(0,req,{10,11});
  if(wrong.add(1,second_req,{20,21})||wrong.complete()||
     multi.submit_batch(wrong,deadline(),completed,batch_exec).code!=RendezvousCode::invalid||calls!=2)return 17;
  CollectiveBatch capped(1);
  for(std::size_t i=0;i<collective_batch_limit;++i)if(!capped.add(0,req,{10,11}))return 18;
  if(capped.add(0,req,{10,11})||capped.complete())return 19;
  CollectiveBatch empty(2);
  if(!good(multi.submit_batch(empty,deadline(),completed,batch_exec))||completed||calls!=2)return 20;
  if(multi.submit_batch(batch,std::chrono::steady_clock::now()-1ms,completed,batch_exec).code!=RendezvousCode::timeout||completed||calls!=2)return 21;
  calls=0;
  auto partial=multi.submit_batch(batch,deadline(),completed,[&](auto&&,auto&&,auto){return ++calls==2?27:0;});
  if(partial.code!=RendezvousCode::executed||partial.backend_status!=27||completed!=1||calls!=2||
     multi.submit_batch(batch,deadline(),completed,batch_exec).code!=RendezvousCode::closed)return 22;
  CollectiveMultiBatch across;
  std::size_t seq=99;
  if(!across.add(10,2,0,req,{10,11},&seq)||seq!=0||
     !across.add(20,2,0,second_req,{30,31},&seq)||seq!=1||
     !across.add(10,2,0,req,{50,51},&seq)||seq!=2||
     !across.add(10,2,1,req,{20,21},&seq)||seq!=0||
     !across.add(20,2,1,second_req,{40,41},&seq)||seq!=1||
     !across.add(10,2,1,req,{60,61},&seq)||seq!=2||!across.complete())return 23;
  CollectiveRendezvous left(2),right(2);
  std::array<CollectiveRendezvous*,2> groups{&left,&right};
  unsigned multi_calls=0;
  auto multi_exec=[&](std::size_t slot,const RendezvousRequest& r,std::span<const RendezvousBuffers> b,TcpDeadline){
    auto i=multi_calls++;
    if(left.close()||right.close()||
       left.submit_group(req,buffers,deadline(),execute).code!=RendezvousCode::busy||
       right.submit(0,req,{10,11},deadline(),execute).code!=RendezvousCode::busy)return 92;
    return (i==0&&slot==0&&r==req&&b[0].send==10)||
           (i==1&&slot==1&&r==second_req&&b[1].send==40)||
           (i==2&&slot==0&&r==req&&b[1].send==60)?0:93;
  };
  if(!good(CollectiveRendezvous::submit_multi(across,groups,deadline(),completed,multi_exec))||
     completed!=3||multi_calls!=3)return 24;
  std::promise<void> hold_enter,hold_release;
  auto hold_entered=hold_enter.get_future();auto hold_ready=hold_release.get_future();
  auto hold=std::async(std::launch::async,[&]{return right.submit_group(req,buffers,deadline(),
    [&](auto&&,auto&&,auto){hold_enter.set_value();hold_ready.wait();return 0;});});
  bool held=hold_entered.wait_for(5s)==std::future_status::ready;
  bool refused=held&&CollectiveRendezvous::submit_multi(across,groups,deadline(),completed,multi_exec).code==RendezvousCode::busy&&
    !completed&&multi_calls==3&&good(left.submit_group(req,buffers,deadline(),execute));
  hold_release.set_value();
  if(!good(hold.get())||!refused)return 25;
  std::array<CollectiveRendezvous*,2> aliases{&left,&left};
  if(CollectiveRendezvous::submit_multi(across,aliases,deadline(),completed,multi_exec).code!=RendezvousCode::invalid)return 26;
  multi_calls=0;
  auto failed=CollectiveRendezvous::submit_multi(across,groups,deadline(),completed,[&](auto&&...){return ++multi_calls==2?29:0;});
  if(failed.backend_status!=29||completed!=1||multi_calls!=2||
     left.submit_group(req,buffers,deadline(),execute).code!=RendezvousCode::closed||
     right.submit_group(req,buffers,deadline(),execute).code!=RendezvousCode::closed)return 27;
  CollectiveMultiBatch too_many;
  for(std::size_t i=0;i<collective_multi_limit;++i)if(!too_many.add(i+1,1,0,req,{10,11}))return 28;
  if(too_many.add(collective_multi_limit+1,1,0,req,{10,11})||too_many.complete())return 29;
  // Each operation carries distinct per-rank stream tokens. Mixing
  // legacy and explicit stream modes in one operation rejects the
  // whole staged batch before any backend callback.
  CollectiveMultiBatch stream_batch;
  if(!stream_batch.add(10,2,0,req,{10,11,101})||
     !stream_batch.add(10,2,0,second_req,{30,31,103})||
     !stream_batch.add(10,2,1,req,{20,21,102})||
     !stream_batch.add(10,2,1,second_req,{40,41,104})||
     !stream_batch.add(20,1,0,req,{50,51})||!stream_batch.complete())return 30;
  CollectiveRendezvous streams_left(2),streams_right(1);
  std::array<CollectiveRendezvous*,2> stream_groups{&streams_left,&streams_right};
  unsigned stream_calls=0;
  if(!good(CollectiveRendezvous::submit_multi(stream_batch,stream_groups,deadline(),completed,
    [&](std::size_t slot,const RendezvousRequest& r,std::span<const RendezvousBuffers> b,TcpDeadline){
      auto i=stream_calls++;
      if(i==0&&slot==0&&r==req&&b.size()==2&&b[0].stream==101&&b[1].stream==102)return 0;
      if(i==1&&slot==0&&r==second_req&&b.size()==2&&b[0].stream==103&&b[1].stream==104)return 0;
      if(i==2&&slot==1&&b.size()==1&&!b[0].stream)return 0;
      return 94;
    }))||completed!=3||stream_calls!=3)return 31;
  CollectiveMultiBatch mixed;
  if(!mixed.add(10,2,0,req,{10,11,101})||mixed.add(10,2,1,req,{20,21})||mixed.complete())return 32;
  std::array<CollectiveRendezvous*,1> one{&streams_left};
  if(CollectiveRendezvous::submit_multi(mixed,one,deadline(),completed,[&](auto&&...){++stream_calls;return 0;}).code!=RendezvousCode::invalid||
     completed||stream_calls!=3)return 33;
  // Scope restrictions only narrow, and are restored on inner End.
  CollectiveGroupScopes scopes;
  if(scopes.depth()!=1||!scopes.permits(10)||!scopes.permits(20)||scopes.pop_inner())return 34;
  if(!scopes.push(10)||scopes.depth()!=2||!scopes.permits(10)||scopes.permits(20)||
     scopes.push(20)||!scopes.push(0)||scopes.depth()!=3||scopes.permits(20))return 35;
  if(!scopes.pop_inner()||!scopes.pop_inner()||!scopes.permits(20)||scopes.depth()!=1)return 36;
  CollectiveGroupScopes fixed(10);
  for(std::size_t i=1;i<collective_group_depth_limit;++i)if(!fixed.push(i%2?0:10))return 37;
  if(fixed.push(0)||fixed.depth()!=collective_group_depth_limit||fixed.permits(20))return 38;
  for(std::size_t i=1;i<collective_group_depth_limit;++i)if(!fixed.pop_inner())return 39;
  if(fixed.pop_inner()||!fixed.permits(10)||fixed.permits(20))return 40;
  return 0;
}
