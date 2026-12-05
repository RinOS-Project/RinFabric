// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
namespace rinfabric {
// Preserve collective ordinal order and fuse only contiguous P2P
// calls. Never move a peer message across a collective boundary.
template<std::size_t Limit> struct GroupPhasePlan {
  struct Phase {std::size_t begin=0,count=0;bool peer=false;};
  std::array<Phase,Limit> phases{};
  std::size_t count=0;
  bool valid=false;
  bool mixed=false;
};
template<std::size_t Limit,class IsPeer>
GroupPhasePlan<Limit> plan_group_phases(std::size_t count,IsPeer&& is_peer){
  GroupPhasePlan<Limit> plan{};
  if(!count||count>Limit)return plan;
  bool peer_seen=false,collective_seen=false;
  for(std::size_t i=0;i<count;){
    const bool peer=is_peer(i);
    auto end=i+1;
    if(peer)while(end<count&&is_peer(end))++end;
    plan.phases[plan.count++]={i,end-i,peer};
    peer_seen|=peer;collective_seen|=!peer;
    i=end;
  }
  plan.mixed=peer_seen&&collective_seen;plan.valid=true;
  return plan;
}
// An async group must establish every stream dependency at admission;
// a later phase cannot be submitted after GroupEnd returns.
template<std::size_t Limit>
bool single_admission_phase(const GroupPhasePlan<Limit>& plan){
  return plan.valid&&plan.count==1;
}
// Caller validates plan and owns the communicator. Each callback
// must order itself after the previous phase, including async jobs.
template<std::size_t Limit,class Result,class Execute>
Result run_group_phases(const GroupPhasePlan<Limit>& plan,Result success,Execute&& execute){
  for(std::size_t i=0;i<plan.count;++i){
    auto result=execute(plan.phases[i]);
    if(result!=success)return result;
  }
  return success;
}
}
