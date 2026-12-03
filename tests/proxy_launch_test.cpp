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
  ptr=*base+4;
  std::array<ParameterInfo,3> layout{{{0,8},{16,8},{24,4}}};
  std::array<std::uint8_t,32> packed{};
  std::memcpy(packed.data(),&ptr,8);std::memcpy(packed.data()+16,&scalar,8);std::memcpy(packed.data()+24,&n,4);
  auto b=marshal_packed_parameters(space,1,kinds,layout,packed);
  if(!b||(*b)[0].value!=7||(*b)[0].offset!=4||(*b)[1].value!=scalar||(*b)[2].value!=42)return 6;
  if(marshal_packed_parameters(space,1,kinds,layout,std::span<const std::uint8_t>(packed).first(27)))return 7;
  if(marshal_packed_parameters(space,2,kinds,layout,packed))return 8;
  auto invalid=layout;invalid[1].offset=4;if(marshal_packed_parameters(space,1,kinds,invalid,packed))return 9;
  invalid=layout;invalid[2].size=8;if(marshal_packed_parameters(space,1,kinds,invalid,packed))return 10;
  invalid=layout;invalid[2].offset=~std::uint64_t{0};if(marshal_packed_parameters(space,1,kinds,invalid,packed))return 11;
  ptr=*base;space.invalidate(1);
  if(marshal_packed_parameters(space,1,kinds,layout,packed))return 12;
  if(marshal_parameters(space,1,kinds,params))return 5;
  return 0;
}
