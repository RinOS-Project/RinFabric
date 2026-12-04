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
// Receiver-owner local policy. Separate size bands, new/reused QPs and
// recent observations. No cross-peer, cross-direction or IPC estimates.
class RdmaRoutePolicy {
  struct Band{
    std::array<PeerRouteSample,3> samples{};
    unsigned trials=0;
  };
  std::array<Band,3> bands_{};
  static std::size_t band(std::uint64_t n)noexcept{return n<512*1024?0:n<768*1024?1:2;}
public:
  bool prefer_rdma(std::uint64_t n,bool cached,bool persistent)noexcept{
    if(n<rdma_threshold||n>rdma_payload_limit)return false;
    auto& b=bands_[band(n)];
    const auto trial=b.trials++%8;
    if(persistent&&!cached)return true;
    const auto& tls=b.samples[0];
    const auto& rdma=b.samples[cached?2:1];
    if(rdma.transfers<3)return true;
    if(tls.transfers<3)return false;
    if(trial==0)return false;
    if(trial==1)return true;
    const auto tls_cost=static_cast<double>(tls.elapsed_ns)/static_cast<double>(tls.bytes);
    const auto rdma_cost=static_cast<double>(rdma.elapsed_ns)/static_cast<double>(rdma.bytes);
    return rdma_cost<=tls_cost*1.10;
  }
  void observe(std::uint64_t n,PeerRoute route,std::uint64_t elapsed_ns)noexcept{
    if(n<rdma_threshold||n>rdma_payload_limit||!elapsed_ns)return;
    auto& s=bands_[band(n)].samples[static_cast<std::size_t>(route)];
    if(s.transfers>=32){s.transfers/=2;s.bytes/=2;s.elapsed_ns/=2;}
    ++s.transfers;peer_route_add(s.bytes,n);peer_route_add(s.elapsed_ns,elapsed_ns);
  }
};
}
