// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device_registry.hpp>
#include <utility>
namespace rinfabric {
RegistryError DeviceRegistry::build(std::span<const DeviceInfo> native,std::span<const DeviceInfo> remote){
 if(initialized_)return RegistryError::invalid_device;
 if(native.size()>max_devices||remote.size()>16||remote.size()>max_devices-native.size())return RegistryError::limit;
 std::vector<RoutedDevice> next;next.reserve(native.size()+remote.size());
 auto add=[&](const DeviceInfo& d,DeviceRoute route,std::uint32_t endpoint){
   if(!valid_uuid(d.uuid)||d.name.empty()||d.name.size()>max_device_name||d.name.find('\0')!=std::string::npos||!d.total_bytes)return RegistryError::invalid_device;
   for(const auto& prior:next){
     if(prior.info.uuid==d.uuid)return RegistryError::duplicate_uuid;
     if(prior.route==route&&((route==DeviceRoute::native&&prior.info.ordinal==d.ordinal)||(route==DeviceRoute::remote&&prior.endpoint==endpoint)))return RegistryError::duplicate_route;
   }
   next.push_back({static_cast<std::uint32_t>(next.size()),route,endpoint,d});
   return RegistryError::ok;
 };
 std::vector<DeviceInfo> ordered(native.begin(),native.end());
 std::sort(ordered.begin(),ordered.end(),[](const auto& a,const auto& b){return a.ordinal<b.ordinal;});
 for(const auto& d:ordered){auto rc=add(d,DeviceRoute::native,0);if(rc!=RegistryError::ok)return rc;}
 for(std::size_t i=0;i<remote.size();++i){auto rc=add(remote[i],DeviceRoute::remote,static_cast<std::uint32_t>(i));if(rc!=RegistryError::ok)return rc;}
 devices_=std::move(next);initialized_=true;return RegistryError::ok;
}
const RoutedDevice* DeviceRegistry::get(std::uint32_t logical) const noexcept{
 return logical<devices_.size()?&devices_[logical]:nullptr;
}
const RoutedDevice* DeviceRegistry::find_uuid(const DeviceUuid& id) const noexcept{
 for(const auto& d:devices_)if(d.info.uuid==id)return &d;
 return nullptr;
}
}
