// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory_rpc.hpp>
#include <initializer_list>
namespace rinfabric::memory_wire {
inline void put(std::vector<std::uint8_t>& b,std::uint64_t v,unsigned n=8){
  while(n){--n;b.push_back(static_cast<std::uint8_t>(v>>(n*8)));}
}
inline std::uint64_t get(const std::vector<std::uint8_t>& b,std::size_t pos,unsigned n=8){
  std::uint64_t v=0;while(n--)v=(v<<8)|b[pos++];return v;
}
inline std::vector<std::uint8_t> words(std::initializer_list<std::uint64_t> values){
  std::vector<std::uint8_t> b;for(auto v:values)put(b,v);return b;
}
inline bool enabled(Capabilities c){
  return c.version==protocol_version && (c.features&feature_memory) && c.frame_limit>=memory_min_frame && c.frame_limit<=max_payload;
}
inline Frame reply(std::uint32_t id,MemoryStatus status,std::vector<std::uint8_t> data={}){
  Frame f{{memory_reply_opcode,id,0},{}};
  put(f.payload,static_cast<std::uint32_t>(status),4);
  if(status==MemoryStatus::ok)f.payload.insert(f.payload.end(),data.begin(),data.end());
  f.header.payload_size=static_cast<std::uint32_t>(f.payload.size());return f;
}
}
