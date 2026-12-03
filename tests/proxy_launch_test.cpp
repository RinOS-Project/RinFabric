// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/proxy_launch.hpp>
using namespace rinfabric;
int main(){
  VirtualAddressSpace space;auto base=space.insert(1,7,64);if(!base)return 1;
  std::uint64_t ptr=*base+4,scalar=ptr;std::uint32_t n=42;
  std::array<ArgKind,3> kinds{ArgKind::buffer,ArgKind::u64,ArgKind::u32};
  std::array<void*,3> params{&ptr,&scalar,&n};
  auto a=marshal_parameters(space,1,kinds,params);
  if(!a||(*a)[0].value!=7||(*a)[0].offset!=4||(*a)[1].value!=scalar||(*a)[2].value!=42)return 2;
  if(marshal_parameters(space,2,kinds,params))return 3;
  ptr=*base+64;if(marshal_parameters(space,1,kinds,params))return 4;
  ptr=*base;space.invalidate(1);if(marshal_parameters(space,1,kinds,params))return 5;
  return 0;
}
