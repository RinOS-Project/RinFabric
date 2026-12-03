// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/session.hpp>
#include <limits>
using namespace rinfabric;
int main(){
  Capabilities a{1,7,4096},b{1,3,1024};
  auto f=encode_capabilities(hello_opcode,a);
  auto decoded=decode_capabilities(f,hello_opcode);
  if(!decoded || decoded->features!=7 || decoded->frame_limit!=4096) return 1;
  auto c=intersect_capabilities(a,b,1);
  if(!c || c->features!=3 || c->frame_limit!=1024) return 2;
  if(intersect_capabilities(a,b,4)) return 3;
  f.payload[3]=2;if(decode_capabilities(f,hello_opcode)) return 4;
  f=encode_capabilities(hello_opcode,a);f.header.request_id=2;
  if(decode_capabilities(f,hello_opcode)) return 5;
  if(intersect_capabilities(a,{1,0,11})) return 6;
  ResourceLedger l(100,2);
  auto x=l.reserve(60),y=l.reserve(40);
  if(!x||!y||*x==*y||l.used_bytes()!=100||l.objects()!=2||l.reserve(1)) return 7;
  if(!l.release(*x)||l.release(*x)||l.owns(*x)||l.used_bytes()!=40) return 8;
  if(l.reserve(61)||l.reserve(0)) return 9;
  auto z=l.reserve(60);if(!z||*z==*x||!l.owns(*z)) return 10;
  ResourceLedger wide(std::numeric_limits<std::uint64_t>::max(),2);
  if(!wide.reserve(std::numeric_limits<std::uint64_t>::max())||wide.reserve(1)) return 11;
  return 0;
}
