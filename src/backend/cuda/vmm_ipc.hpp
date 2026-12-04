// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
#include "loader.hpp"
#ifdef __linux__
#include <unistd.h>
#include <fcntl.h>
namespace rinfabric::cuda_detail {
// CUDA public VMM ABI (64-bit). No toolkit headers required.
struct VmmLocation {int type=1,id=0;};
struct VmmProp {int type=1,handles=1;VmmLocation location{};void* metadata=nullptr;unsigned char flags[8]{};};
struct VmmAccess {VmmLocation location;int flags;};
static_assert(sizeof(VmmProp)==32&&sizeof(VmmAccess)==12);
// Driver ABI values, independent of CUDA Toolkit headers.
inline constexpr int vmm_supported_attribute=102;
inline constexpr int posix_fd_supported_attribute=103;
using IpcAttribute=int(RF_CUDA_CALL*)(int*,int,int);
using IpcGranularity=int(RF_CUDA_CALL*)(std::size_t*,const VmmProp*,int);
inline bool vmm_ipc_device_supported(IpcAttribute attribute,IpcGranularity granularity,int device){
  if(!attribute||!granularity)return false;
  int supported=0;
  if(attribute(&supported,vmm_supported_attribute,device)!=0||supported!=1)return false;
  supported=0;
  if(attribute(&supported,posix_fd_supported_attribute,device)!=0||supported!=1)return false;
  VmmProp prop{};prop.location.id=device;
  std::size_t g=0;
  return granularity(&g,&prop,0)==0&&g!=0&&ipc_scratch_bytes%g==0;
}
struct VmmIpc {
  using Handle=unsigned long long;
  IpcGranularity granularity=nullptr;
  int(RF_CUDA_CALL* create)(Handle*,std::size_t,const VmmProp*,unsigned long long)=nullptr;
  int(RF_CUDA_CALL* reserve)(DeviceAddress*,std::size_t,std::size_t,DeviceAddress,unsigned long long)=nullptr;
  int(RF_CUDA_CALL* map)(DeviceAddress,std::size_t,std::size_t,Handle,unsigned long long)=nullptr;
  int(RF_CUDA_CALL* access)(DeviceAddress,std::size_t,const VmmAccess*,std::size_t)=nullptr;
  int(RF_CUDA_CALL* unmap)(DeviceAddress,std::size_t)=nullptr;
  int(RF_CUDA_CALL* address_free)(DeviceAddress,std::size_t)=nullptr;
  int(RF_CUDA_CALL* release)(Handle)=nullptr;
  int(RF_CUDA_CALL* export_fd)(void*,Handle,int,unsigned long long)=nullptr;
  int(RF_CUDA_CALL* import_fd)(Handle*,void*,int)=nullptr;
  int(RF_CUDA_CALL* properties)(VmmProp*,Handle)=nullptr;
  int(RF_CUDA_CALL* clear)(DeviceAddress,unsigned char,std::size_t)=nullptr;
  void load(Library& lib){
#define RF_VMM(member,name) member=lib.symbol<decltype(member)>(name)
    RF_VMM(granularity,"cuMemGetAllocationGranularity");RF_VMM(create,"cuMemCreate");
    RF_VMM(reserve,"cuMemAddressReserve");RF_VMM(map,"cuMemMap");RF_VMM(access,"cuMemSetAccess");
    RF_VMM(unmap,"cuMemUnmap");RF_VMM(address_free,"cuMemAddressFree");RF_VMM(release,"cuMemRelease");
    RF_VMM(export_fd,"cuMemExportToShareableHandle");RF_VMM(import_fd,"cuMemImportFromShareableHandle");
    RF_VMM(properties,"cuMemGetAllocationPropertiesFromHandle");RF_VMM(clear,"cuMemsetD8_v2");
#undef RF_VMM
  }
  bool available()const noexcept{return granularity&&create&&reserve&&map&&access&&unmap&&address_free&&release&&export_fd&&import_fd&&properties&&clear;}
  // All calls are made within one owner-thread CUDA context push.
  // A failed synchronization must not be followed by an unmap.
  template<class Copy,class Sync,class Clear>
  int transfer(int device,DeviceAddress user,std::size_t n,int& fd,bool importing,Copy copy,Sync sync,Clear clear_storage){
    constexpr auto size=ipc_scratch_bytes;
    VmmProp prop{};prop.location.id=device;
    Handle handle=0;DeviceAddress addr=0;bool owned=false,reserved=false,mapped=false;
    int result=0;
    auto cleanup=[&]{
      bool good=true;
      if(mapped&&unmap(addr,size)!=0)good=false;
      if(reserved&&good&&address_free(addr,size)!=0)good=false;
      if(owned&&release(handle)!=0)good=false;
      return good;
    };
    auto finish=[&](int rc){return cleanup()?rc:999;};
    if(importing){
      result=import_fd(&handle,reinterpret_cast<void*>(static_cast<std::intptr_t>(fd)),1);
      if(result)return result;
      owned=true;
      if(properties(&prop,handle)!=0||prop.type!=1||prop.location.type!=1||!(prop.handles&1))return finish(999);
    }else{
      std::size_t g=0;result=granularity(&g,&prop,0);
      if(result)return result;
      if(!g||size%g)return 801;
      result=create(&handle,size,&prop,0);if(result)return result;owned=true;
    }
    result=reserve(&addr,size,0,0,0);if(result)return finish(999);reserved=true;
    result=map(addr,size,0,handle,0);if(result)return finish(999);mapped=true;
    VmmAccess permission{{1,device},importing?1:3};
    if(access(addr,size,&permission,1)!=0)return finish(999);
    if(!importing&&clear_storage(addr,0,size)!=0)return 999; // uncertain; retain mapping
    if(copy(importing?user:addr,importing?addr:user,n)!=0)return 999;
    if(sync()!=0)return 999;
    if(!importing){
      if(export_fd(&fd,handle,1,0)!=0)return finish(999);
      if(fd<0||fcntl(fd,F_SETFD,FD_CLOEXEC)!=0){if(fd>=0)::close(fd);fd=-1;return finish(999);}
    }
    // Kernel-owned FD reference retains physical allocation after release.
    if(!cleanup()){if(!importing&&fd>=0){::close(fd);fd=-1;}return 999;}
    return 0;
  }
};
}
#endif
