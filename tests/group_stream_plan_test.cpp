// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/group_stream_plan.hpp>
#include <limits>
using namespace rinfabric;
int main(){
  unsigned resolutions=0;
  auto resolve=[&](std::uintptr_t token)->std::optional<std::uint64_t>{
    ++resolutions;if(token==99)return {};return token+100;
  };
  auto scoped=[](std::uintptr_t token){return token!=7;};
  std::array<std::uintptr_t,4> tokens{3,5,3,5};
  auto plan=plan_group_streams<4>(tokens,resolve,scoped);
  if(!plan||plan->full_context||plan->count!=2||resolutions!=2||
     plan->entries[0].token!=3||plan->entries[1].remote!=105)return 1;
  tokens={0,1,2,3};resolutions=0;
  plan=plan_group_streams<4>(tokens,resolve,scoped);
  if(!plan||!plan->full_context||plan->count!=1||resolutions!=1)return 2;
  if(plan_group_streams<4>(tokens,resolve,scoped,true))return 3;
  tokens={0,3,99,5};
  if(plan_group_streams<4>(tokens,resolve,scoped))return 4;
  tokens={3,7,5,3};
  plan=plan_group_streams<4>(tokens,resolve,scoped);
  if(!plan||!plan->full_context||plan->count!=3)return 5;
  if(plan_group_streams<2>(tokens,resolve,scoped))return 6;
  plan=plan_group_streams<4>({},resolve,scoped);
  if(!plan||!plan->full_context||plan->count)return 7;
  tokens={3,5,3,5};
  plan=plan_group_streams<4>(tokens,resolve,scoped,true);
  if(!plan||plan->full_context||plan->count!=2)return 8;
  if(plan_group_streams<4>(tokens,[](auto){return std::optional<std::uint64_t>{0};},scoped))return 9;
  return 0;
}
