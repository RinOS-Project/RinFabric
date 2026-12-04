// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/rdma_policy.hpp>
using namespace rinfabric;
int main(){
  constexpr auto n=512*1024;
  RdmaRoutePolicy p;
  if(p.prefer_rdma(1,false,false)||!p.prefer_rdma(n,true,true))return 1;
  for(int i=0;i<3;++i)p.observe(n,PeerRoute::rdma_reused,1000);
  if(p.prefer_rdma(n,true,true))return 2;
  for(int i=0;i<3;++i)p.observe(n,PeerRoute::tls,100);
  unsigned choose=0;
  for(int i=0;i<8;++i)choose+=p.prefer_rdma(n,true,true);
  if(choose!=1)return 3;
  if(!p.prefer_rdma(n,false,true)||!p.prefer_rdma(1024*1024,true,true))return 4;
  RdmaRoutePolicy fast;
  for(int i=0;i<40;++i){fast.observe(n,PeerRoute::rdma_new,100);fast.observe(n,PeerRoute::tls,1000);}
  choose=0;for(int i=0;i<8;++i)choose+=fast.prefer_rdma(n,false,false);
  if(choose!=7)return 5;
  PeerRouteDirection d{};
  record_peer_route(d,PeerRoute::rdma_reused,n,12);
  if(d.routes[2].transfers!=1||d.routes[2].bytes!=n||d.routes[2].elapsed_ns!=12||d.routes[0].bytes)return 6;
  peer_route_add(d.routes[2].bytes,std::numeric_limits<std::uint64_t>::max());
  if(d.routes[2].bytes!=std::numeric_limits<std::uint64_t>::max())return 7;
  return 0;
}
