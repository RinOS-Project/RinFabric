// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstdint>
#include <cstddef>
#include <limits>
#include <optional>
#include <span>
namespace rinfabric {
inline constexpr std::size_t copy_graph_limit=16,copy_graph_record_bytes=52;
struct CopyGraphNode {
  std::uint64_t dst=0,dst_offset=0,src=0,src_offset=0,bytes=0,stream=0;
  // Explicit predecessors are earlier input indices only.
  std::uint32_t after=0;
};
struct CopyGraphPlan {
  std::array<std::uint32_t,copy_graph_limit> predecessors{};
  std::array<std::size_t,copy_graph_limit> order{};
  std::uint32_t event_mask=0;
  std::size_t waves=0;
};
constexpr bool copy_graph_overlap(std::uint64_t a,std::uint64_t ao,std::uint64_t an,
                                  std::uint64_t b,std::uint64_t bo,std::uint64_t bn)noexcept{
  return a==b&&(ao<=bo?bo-ao<an:ao-bo<bn);
}
inline std::optional<CopyGraphPlan> plan_copy_graph(std::span<const CopyGraphNode> nodes)noexcept{
  if(nodes.empty()||nodes.size()>copy_graph_limit)return {};
  CopyGraphPlan plan{};
  for(std::size_t i=0;i<nodes.size();++i){
    const auto& n=nodes[i];
    const auto earlier=(std::uint32_t{1}<<i)-1;
    if(!n.dst||!n.src||!n.bytes||!n.stream||(n.after&~earlier)||
       n.bytes>std::numeric_limits<std::size_t>::max()||
       n.bytes>std::numeric_limits<std::uint64_t>::max()-n.dst_offset||
       n.bytes>std::numeric_limits<std::uint64_t>::max()-n.src_offset||
       copy_graph_overlap(n.dst,n.dst_offset,n.bytes,n.src,n.src_offset,n.bytes))return {};
    auto deps=n.after;
    for(std::size_t j=0;j<i;++j){
      const auto& p=nodes[j];
      // Preserve stream FIFO and RAW/WAR/WAW hazards. Read-read
      // overlap and disjoint byte ranges impose no extra dependency.
      if(p.stream==n.stream||
         copy_graph_overlap(p.dst,p.dst_offset,p.bytes,n.src,n.src_offset,n.bytes)||
         copy_graph_overlap(p.src,p.src_offset,p.bytes,n.dst,n.dst_offset,n.bytes)||
         copy_graph_overlap(p.dst,p.dst_offset,p.bytes,n.dst,n.dst_offset,n.bytes))
        deps|=std::uint32_t{1}<<j;
    }
    plan.predecessors[i]=deps;
    for(std::size_t j=0;j<i;++j)
      if((deps&(std::uint32_t{1}<<j))&&nodes[j].stream!=n.stream)plan.event_mask|=std::uint32_t{1}<<j;
  }
  // Snapshot each ready wave; large independent copies first, stable
  // ties. Newly ready dependents never overtake remaining wave roots.
  std::uint32_t done=0;std::size_t out=0;
  while(out<nodes.size()){
    std::uint32_t ready=0;
    for(std::size_t i=0;i<nodes.size();++i)
      if(!(done&(std::uint32_t{1}<<i))&&!(plan.predecessors[i]&~done))ready|=std::uint32_t{1}<<i;
    if(!ready)return {};
    ++plan.waves;
    while(ready){
      std::size_t best=nodes.size();
      for(std::size_t i=0;i<nodes.size();++i)
        if((ready&(std::uint32_t{1}<<i))&&(best==nodes.size()||nodes[i].bytes>nodes[best].bytes))best=i;
      const auto bit=std::uint32_t{1}<<best;
      plan.order[out++]=best;done|=bit;ready&=~bit;
    }
  }
  return plan;
}
}
