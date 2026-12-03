// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/session.hpp>
#include <algorithm>
namespace rinfabric {
namespace {
bool valid(Capabilities c){return c.version==protocol_version && c.frame_limit>=12 && c.frame_limit<=max_payload;}
void append(std::vector<std::uint8_t>& b,std::uint32_t n){
  for(int i=24;i>=0;i-=8) b.push_back(static_cast<std::uint8_t>(n>>i));
}
std::uint32_t get(const std::vector<std::uint8_t>& b,std::size_t i){
  std::uint32_t v=0; for(unsigned n=0;n<4;++n) v=(v<<8)|b[i+n]; return v;
}
}
Frame encode_capabilities(std::uint32_t opcode,Capabilities c){
  Frame f{{opcode,1,12},{}}; f.payload.reserve(12);
  append(f.payload,c.version);append(f.payload,c.features);append(f.payload,c.frame_limit);return f;
}
std::optional<Capabilities> decode_capabilities(const Frame& f,std::uint32_t opcode){
  if(f.header.opcode!=opcode || f.header.request_id!=1 || f.header.payload_size!=12 || f.payload.size()!=12) return {};
  Capabilities c{get(f.payload,0),get(f.payload,4),get(f.payload,8)};
  if(!valid(c)) return {};
  return c;
}
std::optional<Capabilities> intersect_capabilities(Capabilities a,Capabilities b,std::uint32_t required){
  if(!valid(a)||!valid(b)) return {};
  Capabilities c{protocol_version,a.features&b.features,std::min(a.frame_limit,b.frame_limit)};
  if((c.features&required)!=required) return {};
  return c;
}
}
