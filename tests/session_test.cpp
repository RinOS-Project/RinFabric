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
  // Preserve the exact legacy wire size; extensions are a separate phase.
  Capabilities extended{1,feature_capability_extensions|7,4096};
  if(!extended.extensions.set(0)||!extended.extensions.set(31)||!extended.extensions.set(255)||
     extended.extensions.set(256)||extended.extensions.has(256))return 12;
  auto legacy=encode_capabilities(hello_opcode,extended);
  auto parsed=decode_capabilities(legacy,hello_opcode);
  if(legacy.payload.size()!=12||!parsed||parsed->extensions!=CapabilityExtensions{})return 13;
  auto ext=encode_extensions(extension_hello_opcode,extended.extensions);
  auto decoded_ext=decode_extensions(ext,extension_hello_opcode);
  if(ext.payload.size()!=extension_payload_limit||!decoded_ext||*decoded_ext!=extended.extensions||
     ext.payload[8]!=0x80||ext.payload[11]!=1||ext.payload.back()!=0||
     ext.payload[ext.payload.size()-4]!=0x80)return 14;
  CapabilityExtensions empty{},required{};required.set(255);
  auto zero=encode_extensions(extension_welcome_opcode,empty);
  if(zero.payload.size()!=8||decode_extensions(zero,extension_welcome_opcode)!=empty)return 15;
  auto peer=extended;peer.extensions={};peer.extensions.set(255);peer.extensions.set(1);
  auto both=intersect_capabilities(extended,peer);
  if(!both||both->extensions!=required||!both->extensions.contains(required)||both->extensions.contains(extended.extensions))return 16;
  auto old=intersect_capabilities(extended,b);
  if(!old||old->extensions!=empty||old->features!=3)return 17;
  for(unsigned mode=0;mode<7;++mode){
    auto bad=ext;
    switch(mode){
      case 0:bad.header.request_id=2;break;
      case 1:bad.header.opcode=extension_welcome_opcode;break;
      case 2:bad.payload[3]=2;break;
      case 3:bad.payload[7]=9;break;
      case 4:bad.payload.pop_back();--bad.header.payload_size;break;
      case 5:bad.payload[bad.payload.size()-4]=0;break;
      case 6:--bad.header.payload_size;break;
    }
    if(decode_extensions(bad,extension_hello_opcode))return 18;
  }
  return 0;
}
