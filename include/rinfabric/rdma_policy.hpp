// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/peer_transfer.hpp>
#include <rinfabric/rdma.hpp>
#include <limits>
namespace rinfabric {
inline void peer_route_increment(std::uint64_t& value) noexcept{
  if(value!=std::numeric_limits<std::uint64_t>::max())++value;
}
inline void peer_route_add(std::uint64_t& value,std::uint64_t n) noexcept{
  const auto max=std::numeric_limits<std::uint64_t>::max();
  value=n>max-value?max:value+n;
}
inline void record_peer_route(PeerRouteDirection& d,PeerRoute route,std::uint64_t bytes,std::uint64_t elapsed_ns)noexcept{
  auto& s=d.routes[static_cast<std::size_t>(route)];
  peer_route_increment(s.transfers);peer_route_add(s.bytes,bytes);peer_route_add(s.elapsed_ns,elapsed_ns);
}
// Compare only routes eligible on this transfer; caller enforces trust,
// negotiated capability, quota and cache identity before selection.
class RdmaRoutePolicy {
  struct Band{
    std::array<PeerRouteSample,peer_route_count> samples{};
    unsigned trials=0,exploration=0;
  };
  std::array<Band,3> bands_{};
  static std::size_t band(std::uint64_t n)noexcept{return n<512*1024?0:n<768*1024?1:2;}
public:
  PeerRoute choose(std::uint64_t n,unsigned available)noexcept{
    if(n<rdma_threshold||n>rdma_payload_limit)return PeerRoute::tls;
    available|=route_bit(PeerRoute::tls);
    auto& b=bands_[band(n)];
    const auto trial=b.trials++%8;
    // Sample eligible alternatives at least three times before exploitation.
    // Prefer the fastest established path when estimates are within 10%.
    for(std::size_t j=peer_route_count;j>0;--j){
      auto i=j-1;
      if((available&(1u<<i))&&b.samples[i].transfers<3)return static_cast<PeerRoute>(i);
    }
    // Bounded round-robin exploration independent of sample history.
    if(trial==0){
      for(std::size_t j=0;j<peer_route_count;++j){
        auto i=b.exploration++%peer_route_count;
        if(available&(1u<<i))return static_cast<PeerRoute>(i);
      }
    }
    PeerRoute best=PeerRoute::tls;
    double cost=static_cast<double>(b.samples[0].elapsed_ns)/b.samples[0].bytes;
    for(std::size_t i=1;i<peer_route_count;++i)if(available&(1u<<i)){
      const auto& s=b.samples[i];
      const auto candidate=static_cast<double>(s.elapsed_ns)/s.bytes;
      if(candidate<=cost*0.90){best=static_cast<PeerRoute>(i);cost=candidate;}
    }
    return best;
  }
  void observe(std::uint64_t n,PeerRoute route,std::uint64_t elapsed_ns)noexcept{
    if(n<rdma_threshold||n>rdma_payload_limit||!elapsed_ns)return;
    auto& s=bands_[band(n)].samples[static_cast<std::size_t>(route)];
    if(s.transfers>=32){s.transfers/=2;s.bytes/=2;s.elapsed_ns/=2;}
    ++s.transfers;peer_route_add(s.bytes,n);peer_route_add(s.elapsed_ns,elapsed_ns);
  }
};
}
