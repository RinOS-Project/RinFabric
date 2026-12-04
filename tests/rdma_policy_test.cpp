// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/rdma_policy.hpp>
using namespace rinfabric;
int main(){
  constexpr auto n=512*1024;
  constexpr auto tls=PeerRoute::tls,host=PeerRoute::rdma_reused,gdr=PeerRoute::gdr_aead_reused,cold=PeerRoute::gdr_aead_new;
  constexpr auto mask=route_bit(tls)|route_bit(host)|route_bit(gdr);
  RdmaRoutePolicy p;
  if(p.choose(1,mask)!=tls||p.choose(n,mask)!=gdr)return 1;
  for(int i=0;i<3;++i)p.observe(n,gdr,1000);
  if(p.choose(n,mask)!=host)return 2;
  for(int i=0;i<3;++i)p.observe(n,host,400);
  if(p.choose(n,mask)!=tls)return 3;
  for(int i=0;i<3;++i)p.observe(n,tls,100);
  unsigned tls_count=0,host_count=0,gdr_count=0;
  for(int i=0;i<96;++i){auto r=p.choose(n,mask);tls_count+=r==tls;host_count+=r==host;gdr_count+=r==gdr;}
  if(tls_count<84||!host_count||!gdr_count)return 4;
  if(p.choose(n,route_bit(cold))!=cold||p.choose(1024*1024,mask)!=gdr)return 5;
  for(int i=0;i<40;++i){p.observe(n,gdr,10);p.observe(n,tls,1000);p.observe(n,host,1000);}
  gdr_count=0;for(int i=0;i<96;++i)gdr_count+=p.choose(n,mask)==gdr;
  if(gdr_count<84)return 6;
  for(int i=0;i<64;++i)if(p.choose(n,route_bit(host))==gdr)return 7;
  PeerRouteDirection d{};
  record_peer_route(d,gdr,n,12);
  auto& sample=d.routes[static_cast<std::size_t>(gdr)];
  if(sample.transfers!=1||sample.bytes!=n||sample.elapsed_ns!=12||d.routes[0].bytes)return 8;
  peer_route_add(sample.bytes,std::numeric_limits<std::uint64_t>::max());
  if(sample.bytes!=std::numeric_limits<std::uint64_t>::max())return 9;
  return 0;
}
