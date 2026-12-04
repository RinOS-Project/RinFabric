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
Frame encode_extensions(std::uint32_t opcode,const CapabilityExtensions& extensions){
  std::size_t count=extensions.words.size();
  while(count&&!extensions.words[count-1])--count;
  Frame f{{opcode,1,static_cast<std::uint32_t>(8+4*count)},{}};
  f.payload.reserve(f.header.payload_size);
  append(f.payload,extension_version);append(f.payload,static_cast<std::uint32_t>(count));
  for(std::size_t i=0;i<count;++i)append(f.payload,extensions.words[i]);
  return f;
}
std::optional<CapabilityExtensions> decode_extensions(const Frame& f,std::uint32_t opcode){
  if((opcode!=extension_hello_opcode&&opcode!=extension_welcome_opcode)||f.header.opcode!=opcode||
     f.header.request_id!=1||f.payload.size()!=f.header.payload_size||f.payload.size()<8||
     f.payload.size()>extension_payload_limit||get(f.payload,0)!=extension_version)return {};
  const auto count=get(f.payload,4);
  if(count>extension_word_limit||f.payload.size()!=8+4*count)return {};
  CapabilityExtensions result{};
  for(std::size_t i=0;i<count;++i)result.words[i]=get(f.payload,8+4*i);
  if(count&&!result.words[count-1])return {}; // canonical encoding
  return result;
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
  if(c.features&feature_capability_extensions)c.extensions=intersect_extensions(a.extensions,b.extensions);
  return c;
}
}
