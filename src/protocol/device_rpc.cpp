// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device_rpc.hpp>
#include <utility>
#include <unordered_set>
namespace rinfabric {
namespace {
void put(std::vector<std::uint8_t>& b,std::uint64_t v,unsigned bytes){
  for(unsigned i=bytes;i>0;--i) b.push_back(static_cast<std::uint8_t>(v>>((i-1)*8)));
}
std::uint64_t get(const std::vector<std::uint8_t>& b,std::size_t& p,unsigned n){
  std::uint64_t v=0;while(n--)v=(v<<8)|b[p++];return v;
}
bool valid_status(DeviceStatus s){return static_cast<std::uint32_t>(s)<=3;}
bool enabled(Capabilities c){return c.version==protocol_version && (c.features&feature_device_list)!=0 && c.frame_limit>=12 && c.frame_limit<=max_payload;}
}
std::optional<Frame> encode_device_list(std::uint32_t id,const DeviceList& list,std::uint32_t limit,bool with_uuid){
  if(id<2 || limit<8 || limit>max_payload || !valid_status(list.status) || list.devices.size()>max_devices ||
     (list.status!=DeviceStatus::ok && !list.devices.empty())) return {};
  Frame f{{device_list_opcode,id,0},{}};
  put(f.payload,static_cast<std::uint32_t>(list.status),4);put(f.payload,list.devices.size(),4);
  std::unordered_set<std::uint32_t> seen;
  for(const auto& d:list.devices){
    if(d.name.empty()||d.name.size()>max_device_name||d.name.find('\0')!=std::string::npos||!seen.insert(d.ordinal).second ||
       (with_uuid&&!valid_uuid(d.uuid)) || 24+d.name.size()+(with_uuid?16:0)>limit-f.payload.size()) return {};
    put(f.payload,d.ordinal,4);put(f.payload,d.major,4);put(f.payload,d.minor,4);put(f.payload,d.total_bytes,8);put(f.payload,d.name.size(),4);
    f.payload.insert(f.payload.end(),d.name.begin(),d.name.end());
    if(with_uuid)f.payload.insert(f.payload.end(),d.uuid.begin(),d.uuid.end());
  }
  f.header.payload_size=static_cast<std::uint32_t>(f.payload.size());return f;
}
std::optional<DeviceList> decode_device_list(const Frame& f,std::uint32_t id,bool with_uuid){
  if(id<2||f.header.opcode!=device_list_opcode||f.header.request_id!=id||f.header.payload_size!=f.payload.size()||f.payload.size()<8||f.payload.size()>max_payload) return {};
  std::size_t p=0;auto status=static_cast<DeviceStatus>(get(f.payload,p,4));auto n=get(f.payload,p,4);
  if(!valid_status(status)||n>max_devices||(status!=DeviceStatus::ok&&n)) return {};
  DeviceList list{status,{}};std::unordered_set<std::uint32_t> seen;
  while(n--){
    if(f.payload.size()-p<24) return {};
    DeviceInfo d{};d.ordinal=static_cast<std::uint32_t>(get(f.payload,p,4));d.major=static_cast<std::uint32_t>(get(f.payload,p,4));d.minor=static_cast<std::uint32_t>(get(f.payload,p,4));d.total_bytes=get(f.payload,p,8);auto len=get(f.payload,p,4);
    if(!len||len>max_device_name||len>f.payload.size()-p||!seen.insert(d.ordinal).second) return {};
    d.name.assign(reinterpret_cast<const char*>(f.payload.data()+p),static_cast<std::size_t>(len));p+=static_cast<std::size_t>(len);
    if(d.name.find('\0')!=std::string::npos) return {};
    if(with_uuid){
      if(f.payload.size()-p<16)return {};
      std::copy_n(f.payload.begin()+p,16,d.uuid.begin());p+=16;
      if(!valid_uuid(d.uuid))return {};
    }
    list.devices.push_back(std::move(d));
  }
  if(p!=f.payload.size()) return {};
  return list;
}
std::optional<Frame> dispatch_device_request(const Frame& f,Capabilities c,DeviceBackend& backend){
  if(!enabled(c)||f.header.opcode!=list_devices_opcode||f.header.request_id<2||f.header.payload_size||!f.payload.empty()) return {};
  auto reply=encode_device_list(f.header.request_id,backend.enumerate(),c.frame_limit,(c.features&feature_device_uuid)!=0);
  if(!reply) return encode_device_list(f.header.request_id,{DeviceStatus::limit,{}},c.frame_limit,(c.features&feature_device_uuid)!=0);
  return reply;
}
}
