// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory.hpp>
using namespace rinfabric;
struct Fake final:MemoryBackend{
  bool launched=false;
  MemoryStatus allocate(std::size_t,DeviceAddress& p)override{p=4096;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress,std::span<const std::uint8_t>)override{return MemoryStatus::ok;}
  MemoryStatus download(DeviceAddress,std::span<std::uint8_t>)override{return MemoryStatus::ok;}
  MemoryStatus copy(DeviceAddress,DeviceAddress,std::size_t)override{return MemoryStatus::ok;}
  MemoryStatus create_sync(SyncKind,NativeObject& n)override{n=1;return MemoryStatus::ok;}
  MemoryStatus destroy_sync(SyncKind,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus synchronize_context()override{return MemoryStatus::ok;}
  MemoryStatus load_ptx(std::string_view,NativeObject& n)override{n=2;return MemoryStatus::ok;}
  MemoryStatus unload_module(NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus get_function(NativeObject,std::string_view,NativeObject& n)override{n=3;return MemoryStatus::ok;}
  MemoryStatus launch(NativeObject f,NativeObject s,LaunchShape,std::span<const KernelArg>a)override{
    launched=f==3&&s==1&&a.size()==2&&a[0].value==4100&&a[1].value==7;
    return launched?MemoryStatus::ok:MemoryStatus::driver_error;
  }
};
int main(){
  auto b=std::make_unique<Fake>();auto* raw=b.get();MemorySession m(std::move(b),1024,8);
  auto a=m.allocate(16),s=m.create_sync(SyncKind::stream),mod=m.load_ptx("test");
  auto f=m.get_function(mod.handle,"test");
  if(a.status!=MemoryStatus::ok||s.status!=MemoryStatus::ok||mod.status!=MemoryStatus::ok||f.status!=MemoryStatus::ok)return 1;
  LaunchShape shape{{1,1,1},{32,1,1},0};
  std::array<KernelArg,2> args{{{ArgKind::buffer,a.handle,4},{ArgKind::u32,7,0}}};
  if(m.launch(f.handle,s.handle,shape,args)!=MemoryStatus::ok||!raw->launched)return 2;
  args[0].offset=16;if(m.launch(f.handle,s.handle,shape,args)!=MemoryStatus::invalid)return 3;
  if(m.unload_module(mod.handle)!=MemoryStatus::invalid||m.release_function(f.handle)!=MemoryStatus::ok||m.unload_module(mod.handle)!=MemoryStatus::ok)return 4;
  return 0;
}
