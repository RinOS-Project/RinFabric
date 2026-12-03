// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device.hpp>
#include <iostream>
int main(){
  auto list=rinfabric::enumerate_cuda();
  if(list.status!=rinfabric::DeviceStatus::ok){std::cerr<<"CUDA enumeration failed: "<<static_cast<unsigned>(list.status)<<'\n';return 1;}
  for(const auto& d:list.devices)
    std::cout<<d.ordinal<<' '<<d.name<<" CC "<<d.major<<'.'<<d.minor<<" VRAM bytes "<<d.total_bytes<<'\n';
  return 0;
}
