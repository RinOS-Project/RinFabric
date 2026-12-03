// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device.hpp>
#include <array>
#include <algorithm>
#include "loader.hpp"
namespace rinfabric {
namespace {
using cuda_detail::Library;
using Init=int(RF_CUDA_CALL*)(unsigned);
using Count=int(RF_CUDA_CALL*)(int*);
using Get=int(RF_CUDA_CALL*)(int*,int);
using Name=int(RF_CUDA_CALL*)(char*,int,int);
using Memory=int(RF_CUDA_CALL*)(std::size_t*,int);
struct NativeUuid {char bytes[16];};
using Uuid=int(RF_CUDA_CALL*)(NativeUuid*,int);
using Attribute=int(RF_CUDA_CALL*)(int*,int,int);
constexpr int cuda_success=0, cuda_no_device=100;
constexpr int compute_major=75,compute_minor=76;
}
DeviceList enumerate_cuda(){
  Library lib;
  if(!lib) return {DeviceStatus::unavailable,{}};
  auto init=lib.symbol<Init>("cuInit");
  auto count=lib.symbol<Count>("cuDeviceGetCount");
  auto get=lib.symbol<Get>("cuDeviceGet");
  auto name=lib.symbol<Name>("cuDeviceGetName");
  auto memory=lib.symbol<Memory>("cuDeviceTotalMem_v2");
  auto uuid=lib.symbol<Uuid>("cuDeviceGetUuid_v2");
  if(!uuid)uuid=lib.symbol<Uuid>("cuDeviceGetUuid");
  auto attribute=lib.symbol<Attribute>("cuDeviceGetAttribute");
  if(!init||!count||!get||!name||!memory||!attribute) return {DeviceStatus::unavailable,{}};
  auto rc=init(0);
  if(rc==cuda_no_device) return {DeviceStatus::ok,{}};
  if(rc!=cuda_success) return {DeviceStatus::driver_error,{}};
  int n=0;
  if(count(&n)!=cuda_success || n<0) return {DeviceStatus::driver_error,{}};
  if(static_cast<std::size_t>(n)>max_devices) return {DeviceStatus::limit,{}};
  DeviceList list{DeviceStatus::ok,{}};
  for(int i=0;i<n;++i){
    int dev=0,major=0,minor=0;std::size_t bytes=0;
    std::array<char,max_device_name+1> label{};
    if(get(&dev,i)!=cuda_success || name(label.data(),static_cast<int>(label.size()),dev)!=cuda_success ||
       memory(&bytes,dev)!=cuda_success || attribute(&major,compute_major,dev)!=cuda_success ||
       attribute(&minor,compute_minor,dev)!=cuda_success || major<0 || minor<0) return {DeviceStatus::driver_error,{}};
    auto end=std::find(label.begin(),label.end(),'\0');
    if(end==label.end() || end==label.begin()) return {DeviceStatus::driver_error,{}};
    DeviceUuid id{};NativeUuid native{};
    if(uuid&&uuid(&native,dev)==cuda_success)for(std::size_t j=0;j<id.size();++j)id[j]=static_cast<std::uint8_t>(native.bytes[j]);
    list.devices.push_back({static_cast<std::uint32_t>(i),static_cast<std::uint32_t>(major),static_cast<std::uint32_t>(minor),static_cast<std::uint64_t>(bytes),std::string(label.begin(),end),id});
  }
  return list;
}
}
