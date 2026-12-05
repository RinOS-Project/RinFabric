// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/group_phase_plan.hpp>
#include <array>
using namespace rinfabric;
int main(){
  const std::array<bool,8> kinds{true,true,false,false,true,false,true,true};
  const auto plan=plan_group_phases<8>(kinds.size(),[&](auto i){return kinds[i];});
  if(!plan.valid||!plan.mixed||plan.count!=6)return 1;
  const std::array<std::size_t,6> starts{0,2,3,4,5,6},counts{2,1,1,1,1,2};
  for(std::size_t i=0;i<plan.count;++i){
    const auto p=plan.phases[i];
    if(p.begin!=starts[i]||p.count!=counts[i]||p.peer!=kinds[p.begin])return 2;
  }
  unsigned calls=0;
  auto rc=run_group_phases(plan,0,[&](auto phase){++calls;return phase.begin==3?42:0;});
  if(rc!=42||calls!=3)return 3;
  calls=0;
  if(run_group_phases(plan,0,[&](auto){++calls;return 0;})||calls!=6)return 4;
  auto peers=plan_group_phases<8>(8,[](auto){return true;});
  auto collectives=plan_group_phases<8>(8,[](auto){return false;});
  if(!peers.valid||peers.mixed||peers.count!=1||peers.phases[0].count!=8||
     !collectives.valid||collectives.mixed||collectives.count!=8)return 5;
  if(plan_group_phases<8>(0,[](auto){return true;}).valid||
     plan_group_phases<8>(9,[](auto){return true;}).valid)return 6;
  const auto single=plan_group_phases<8>(1,[](auto){return false;});
  if(!single_admission_phase(single)||!single_admission_phase(peers)||
     single_admission_phase(plan)||single_admission_phase(collectives)||
     single_admission_phase(plan_group_phases<8>(0,[](auto){return true;})))return 7;
  return 0;
}
