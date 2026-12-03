// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device_rpc.hpp>
using namespace rinfabric;
struct Fake final:DeviceBackend{
  int calls=0;
  DeviceList enumerate()override{++calls;return {DeviceStatus::ok,{{0,12,0,16ull<<30,"test GPU"}}};}
};
int main(){
  Fake backend;
  Frame request{{list_devices_opcode,2,0},{}};
  if(dispatch_device_request(request,{1,0,1024},backend)||backend.calls) return 1;
  auto reply=dispatch_device_request(request,{1,feature_device_list,1024},backend);
  if(!reply||backend.calls!=1) return 2;
  auto list=decode_device_list(*reply,2);
  if(!list||list->devices.size()!=1||list->devices[0].total_bytes!=(16ull<<30)||list->devices[0].name!="test GPU") return 3;
  if(decode_device_list(*reply,3)) return 4;
  reply->payload.pop_back();--reply->header.payload_size;
  if(decode_device_list(*reply,2)) return 5;
  reply=dispatch_device_request(request,{1,feature_device_list,12},backend);
  if(!reply) return 6;
  list=decode_device_list(*reply,2);
  if(!list||list->status!=DeviceStatus::limit) return 7;
  request.header.opcode=99;
  if(dispatch_device_request(request,{1,feature_device_list,1024},backend)) return 8;
  DeviceInfo info{0,12,0,16ull<<30,"test GPU"};info.uuid[0]=42;info.uuid[15]=255;
  auto extended=encode_device_list(2,{DeviceStatus::ok,{info}},1024,true);
  if(!extended)return 9;
  auto decoded=decode_device_list(*extended,2,true);
  if(!decoded||decoded->devices[0].uuid!=info.uuid||decode_device_list(*extended,2))return 10;
  extended->payload.pop_back();--extended->header.payload_size;
  if(decode_device_list(*extended,2,true))return 11;
  info.uuid={};if(encode_device_list(2,{DeviceStatus::ok,{info}},1024,true))return 12;
  auto legacy=encode_device_list(2,{DeviceStatus::ok,{info}},1024);
  if(!legacy||decode_device_list(*legacy,2,true))return 13;
  return 0;
}
