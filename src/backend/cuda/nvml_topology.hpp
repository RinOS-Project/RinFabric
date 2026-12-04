// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
#include "loader.hpp"
#include <cstddef>
namespace rinfabric::cuda_detail {
// Optional NVML ABI, independently loaded so no toolkit or NVML development
// package is required. Exact public nvmlPciInfo_t layout for the v2 call.
struct NvmlPciInfo {
  char bus_id_legacy[16];
  unsigned domain,bus,device,pci_device_id,pci_subsystem_id;
  char bus_id[32];
};
static_assert(sizeof(unsigned)==4&&sizeof(NvmlPciInfo)==68&&offsetof(NvmlPciInfo,bus_id)==36);
class NvmlLibrary {
#ifdef _WIN32
  HMODULE lib_=LoadLibraryExW(L"nvml.dll",nullptr,LOAD_LIBRARY_SEARCH_SYSTEM32);
#else
  void* lib_=dlopen("libnvidia-ml.so.1",RTLD_NOW|RTLD_LOCAL);
#endif
public:
  NvmlLibrary()=default;
  NvmlLibrary(const NvmlLibrary&)=delete;
  ~NvmlLibrary(){
    if(lib_){
#ifdef _WIN32
      FreeLibrary(lib_);
#else
      dlclose(lib_);
#endif
    }
  }
  template<class T>T symbol(const char* name)const noexcept{
    if(!lib_)return nullptr;
#ifdef _WIN32
    return reinterpret_cast<T>(GetProcAddress(lib_,name));
#else
    return reinterpret_cast<T>(dlsym(lib_,name));
#endif
  }
};
// NVML's Windows API is cdecl (not CUDAAPI). Use the ordinary C ABI.
inline std::array<char,41> nvml_uuid_string(const DeviceUuid& uuid)noexcept{
  std::array<char,41> result{};result[0]='G';result[1]='P';result[2]='U';result[3]='-';
  constexpr char hex[]="0123456789abcdef";
  std::size_t p=4;
  for(std::size_t i=0;i<uuid.size();++i){
    if(i==4||i==6||i==8||i==10)result[p++]='-';
    result[p++]=hex[uuid[i]>>4];result[p++]=hex[uuid[i]&15];
  }
  return result;
}
inline MemoryStatus query_nvlink(const DeviceUuid& source,const DeviceUuid& target,NvlinkTopology& out){
  out={};if(!valid_uuid(source))return MemoryStatus::invalid;
  NvmlLibrary lib;
  using Device=void*;
  using Init=int(*)();
  using ByString=int(*)(const char*,Device*);
  using LinkValue=int(*)(Device,unsigned,unsigned*);
  using RemotePci=int(*)(Device,unsigned,NvmlPciInfo*);
  auto init=lib.symbol<Init>("nvmlInit_v2"),shutdown=lib.symbol<Init>("nvmlShutdown");
  auto by_uuid=lib.symbol<ByString>("nvmlDeviceGetHandleByUUID");
  auto by_bus=lib.symbol<ByString>("nvmlDeviceGetHandleByPciBusId_v2");
  auto state=lib.symbol<LinkValue>("nvmlDeviceGetNvLinkState");
  auto type=lib.symbol<LinkValue>("nvmlDeviceGetNvLinkRemoteDeviceType");
  auto remote=lib.symbol<RemotePci>("nvmlDeviceGetNvLinkRemotePciInfo_v2");
  if(!init||!shutdown||!by_uuid||!state||init()!=0)return MemoryStatus::unavailable;
  struct Shutdown {Init fn;~Shutdown(){fn();}} guard{shutdown};
  Device local=nullptr,peer=nullptr;
  auto id=nvml_uuid_string(source);
  if(by_uuid(id.data(),&local)!=0||!local)return MemoryStatus::unavailable;
  if(valid_uuid(target)&&source!=target){
    auto wanted=nvml_uuid_string(target);
    if(by_uuid(wanted.data(),&peer)==0&&peer&&peer!=local)out.target_present=true;
  }
  // Only successful observations are included. Invalid/unsupported link
  // indices, lost devices, and missing remote APIs do not mean no link.
  for(unsigned i=0;i<nvlink_scan_limit;++i){
    unsigned enabled=2;const auto bit=std::uint32_t{1}<<i;
    if(state(local,i,&enabled)!=0||enabled>1)continue;
    out.inspected|=bit;if(!enabled)continue;
    out.active|=bit;
    unsigned kind=0xffffffffu;
    if(!type||type(local,i,&kind)!=0)continue;
    // Public nvmlIntNvLinkDeviceType_t: GPU=0, SWITCH=2.
    if(kind==2){out.classified|=bit;out.switch_links|=bit;continue;}
    if(kind!=0)continue;
    // GPU-classified link is not necessarily to the requested peer.
    // Resolve the remote PCI address in this same NVML instance.
    if(!remote||!by_bus)continue;
    NvmlPciInfo pci{};Device remote_device=nullptr;
    if(remote(local,i,&pci)!=0||!pci.bus_id[0]||
       std::find(std::begin(pci.bus_id),std::end(pci.bus_id),'\0')==std::end(pci.bus_id)||
       by_bus(pci.bus_id,&remote_device)!=0||!remote_device)continue;
    out.classified|=bit;
    if(out.target_present&&remote_device==peer)out.peer_links|=bit;
  }
  return out.inspected?MemoryStatus::ok:MemoryStatus::unavailable;
}
}
