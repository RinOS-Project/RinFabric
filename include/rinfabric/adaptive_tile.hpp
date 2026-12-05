// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
namespace rinfabric {
// Bounded owner-local history of successful full-operation durations.
// Extent changes reset the comparison; failed rounds never train it.
class AdaptiveTile {
  struct History {
    std::uint64_t bytes=0;
    std::size_t tile=0;
    std::array<double,2> us{};
    std::array<unsigned,2> samples{};
    unsigned stable=0;
  };
  std::array<History,11> history_{};
  History& get(unsigned op,std::uint64_t bytes,std::size_t tile)noexcept{
    auto& h=history_[op];
    if(h.bytes!=bytes||h.tile!=tile){h={};h.bytes=bytes;h.tile=tile;}
    return h;
  }
public:
  static constexpr unsigned warmup=3,probe_interval=8;
  static constexpr std::size_t min_half=64*1024;
  static constexpr std::size_t half(std::size_t tile,unsigned element)noexcept{
    return element?tile/2-(tile/2)%element:0;
  }
  bool propose(unsigned op,std::uint64_t bytes,std::size_t tile,unsigned element)noexcept{
    if(op>=history_.size()||bytes<=tile||half(tile,element)<min_half)return false;
    auto& h=get(op,bytes,tile);
    if(h.samples[0]<warmup)return false;
    if(!h.samples[1])return true;
    const bool prefer_half=h.us[1]<0.95*h.us[0];
    if(++h.stable>=probe_interval){h.stable=0;return !prefer_half;}
    return prefer_half;
  }
  void observe(unsigned op,std::uint64_t bytes,std::size_t tile,bool smaller,double elapsed_us)noexcept{
    if(op>=history_.size()||bytes<=tile||!std::isfinite(elapsed_us)||elapsed_us<=0)return;
    auto& h=get(op,bytes,tile);auto i=smaller?1u:0u;
    h.us[i]=h.samples[i]?0.5*h.us[i]+0.5*elapsed_us:elapsed_us;
    if(h.samples[i]<warmup)++h.samples[i];
  }
};
}
