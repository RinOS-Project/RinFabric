// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
namespace rinfabric {
// Owner-only statistics. All times measure successful local work, not
// remote GPU time alone; include scheduling/join cost in the overlap.
struct WindowTiming {
  using Clock=std::chrono::steady_clock;
  double network_us=0,write_us=0,overlap_us=0;
  static double elapsed(Clock::time_point start)noexcept{
    return std::chrono::duration<double,std::micro>(Clock::now()-start).count();
  }
  void add(double net,double write,double overlap)noexcept{
    network_us+=net;write_us+=write;overlap_us+=overlap;
  }
};
class AdaptiveWindow {
  struct History {
    double gain=0;
    unsigned samples=0,cooldown=0;
  };
  // Per operation and extent bucket. No unbounded key map.
  std::array<std::array<History,3>,11> histories_{};
  static std::size_t bucket(std::uint64_t bytes,std::uint64_t tile)noexcept{
    if(!tile||bytes<=tile)return 0;
    const auto extra=bytes-tile;
    return extra<tile/2?0:extra<=tile?1:2;
  }
public:
  static constexpr unsigned min_samples=3,skip_rounds=2;
  static constexpr double min_gain=0.05;
  // Cold start prefers overlap. Cooldown is bounded and consumed even
  // if another participant declines. After cooldown keep offering
  // until a successful measured window, avoiding permanent disagreement.
  bool offer(std::uint32_t op,std::uint64_t bytes,std::uint64_t tile)noexcept{
    if(op>=histories_.size()||!tile||bytes<=tile)return true;
    auto& h=histories_[op][bucket(bytes,tile)];
    if(h.cooldown){--h.cooldown;return false;}
    return true;
  }
  void observe(std::uint32_t op,std::uint64_t bytes,std::uint64_t tile,const WindowTiming& t)noexcept{
    if(op>=histories_.size()||!tile||bytes<=tile)return;
    const auto serial=t.network_us+t.write_us;
    if(!std::isfinite(serial)||!std::isfinite(t.overlap_us)||serial<=0||
       t.network_us<=0||t.write_us<=0||t.overlap_us<=0)return;
    const auto gain=std::clamp((serial-t.overlap_us)/serial,-1.0,1.0);
    auto& h=histories_[op][bucket(bytes,tile)];
    h.gain=h.samples?0.5*h.gain+0.5*gain:gain;
    if(h.samples<min_samples)++h.samples;
    h.cooldown=h.samples>=min_samples&&h.gain<min_gain?skip_rounds:0;
  }
};
}
