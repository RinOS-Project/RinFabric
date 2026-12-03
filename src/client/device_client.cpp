// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device_rpc.hpp>
#include <utility>
namespace rinfabric {
DeviceReply query_devices(TlsStream& stream,Capabilities c,std::uint32_t id,TcpDeadline deadline){
  DeviceReply result{IoStatus::invalid_frame,{DeviceStatus::unavailable,{}}};
  if(c.version!=protocol_version||!(c.features&feature_device_list)||c.frame_limit<12||c.frame_limit>max_payload||id<2) return result;
  stream.set_deadline(deadline);
  result.io=write_frame(stream,{{list_devices_opcode,id,0},{}},c.frame_limit);
  if(result.io!=IoStatus::ok)return result;
  Frame reply{};result.io=read_frame(stream,reply,c.frame_limit);
  if(result.io!=IoStatus::ok)return result;
  auto list=decode_device_list(reply,id,(c.features&feature_device_uuid)!=0);
  if(!list){result.io=IoStatus::invalid_frame;return result;}
  result.list=std::move(*list);return result;
}
}
