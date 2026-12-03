// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
using namespace rinfabric;
struct Fake:DeviceBackend{
 DeviceList enumerate()override{return {DeviceStatus::ok,{{3,12,0,16ull<<30,"Fake GPU"}}};}
};
int main(){
 Fake fake;
 MemoryDispatcher d({1,feature_memory|feature_device_list,1024},{},1024,8,&fake);
 auto response=d.dispatch({{list_devices_opcode,2,0},{}});
 if(!response)return 1;
 auto list=decode_device_list(*response,2);
 if(!list||list->status!=DeviceStatus::ok||list->devices.size()!=1||list->devices[0].ordinal!=3||list->devices[0].total_bytes!=(16ull<<30))return 2;
 if(d.dispatch({{list_devices_opcode,2,0},{}}))return 3;
 MemoryDispatcher denied({1,feature_memory,1024},{},1024,8,&fake);
 if(denied.dispatch({{list_devices_opcode,2,0},{}}))return 4;
 return 0;
}
