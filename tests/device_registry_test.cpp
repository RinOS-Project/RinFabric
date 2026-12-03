// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device_registry.hpp>
#include <array>
using namespace rinfabric;
DeviceInfo gpu(std::uint32_t ordinal,std::uint8_t id){DeviceInfo d{ordinal,12,0,16ull<<30,"GPU"};d.uuid[0]=id;return d;}
int main(){
 std::array local{gpu(3,1),gpu(0,2)};
 std::array remote{gpu(0,3),gpu(0,4)};
 DeviceRegistry registry;
 if(registry.build(local,remote)!=RegistryError::ok||registry.devices().size()!=4)return 1;
 if(registry.get(0)->info.ordinal!=0||registry.get(1)->info.ordinal!=3||registry.get(2)->route!=DeviceRoute::remote||registry.get(3)->endpoint!=1||registry.get(4))return 2;
 if(registry.find_uuid(remote[1].uuid)!=registry.get(3)||registry.build(local,remote)==RegistryError::ok)return 3;
 DeviceRegistry duplicate;remote[0].uuid=local[0].uuid;
 if(duplicate.build(local,remote)!=RegistryError::duplicate_uuid||duplicate.initialized()||!duplicate.devices().empty())return 4;
 remote[0].uuid={};if(duplicate.build(local,remote)!=RegistryError::invalid_device)return 5;
 remote[0].uuid[0]=3;if(duplicate.build({},remote)!=RegistryError::ok||duplicate.get(0)->endpoint!=0)return 6;
 DeviceRegistry bad;local[1].ordinal=local[0].ordinal;
 if(bad.build(local,{})!=RegistryError::duplicate_route)return 7;
 std::vector<DeviceInfo> many(17,gpu(0,8));
 DeviceRegistry capped;if(capped.build({},many)!=RegistryError::limit)return 8;
 DeviceRegistry remote_only;
 std::array configured{gpu(7,10),gpu(2,11)};
 if(remote_only.build({},configured)!=RegistryError::ok)return 9;
 if(remote_only.get(0)->endpoint!=0||remote_only.get(0)->info.ordinal!=7||remote_only.get(1)->endpoint!=1||remote_only.get(1)->info.ordinal!=2)return 10;
 configured[0].uuid[0]=99;
 if(remote_only.get(0)->info.uuid[0]!=10)return 11;
 return 0;
}
