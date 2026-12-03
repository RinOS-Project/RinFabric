// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory_rpc.hpp>
#include <bit>
#include <iostream>
namespace rinfabric::smoke {
inline constexpr std::string_view vector_ptx=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry vector_add(
 .param .u64 a, .param .u64 b, .param .u64 c, .param .u32 n
){
 .reg .pred %p;
 .reg .b32 %r<6>;
 .reg .b64 %rd<8>;
 ld.param.u64 %rd1,[a];
 ld.param.u64 %rd2,[b];
 ld.param.u64 %rd3,[c];
 ld.param.u32 %r1,[n];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p,%r5,%r1;
 @%p bra DONE;
 mul.wide.u32 %rd4,%r5,4;
 add.u64 %rd5,%rd1,%rd4;
 add.u64 %rd6,%rd2,%rd4;
 add.u64 %rd7,%rd3,%rd4;
 ld.global.u32 %r2,[%rd5];
 ld.global.u32 %r3,[%rd6];
 add.u32 %r4,%r2,%r3;
 st.global.u32 [%rd7],%r4;
DONE:
 ret;
}
)ptx";
inline bool vector_add(RemoteMemory& remote,TcpDeadline deadline){
  constexpr std::uint32_t count=65539;
  constexpr std::size_t bytes=count*4;
  std::vector<std::uint8_t> a(bytes),b(bytes),out(bytes);
  auto store=[](auto& buffer,std::size_t i,std::uint32_t v){for(unsigned j=0;j<4;++j)buffer[4*i+j]=static_cast<std::uint8_t>(v>>(8*j));};
  auto load=[](const auto& buffer,std::size_t i){std::uint32_t v=0;for(unsigned j=0;j<4;++j)v|=static_cast<std::uint32_t>(buffer[4*i+j])<<(8*j);return v;};
  for(std::size_t i=0;i<count;++i){store(a,i,static_cast<std::uint32_t>(i*17u));store(b,i,0xffffffffu-static_cast<std::uint32_t>(i*3u));}
  auto ok=[](const auto& r,const char* step){if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)return true;std::cerr<<step<<" failed: io="<<static_cast<int>(r.io)<<" status="<<static_cast<int>(r.status)<<'\n';return false;};
  auto x=remote.allocate(bytes,deadline);if(!ok(x,"allocate A"))return false;
  auto y=remote.allocate(bytes,deadline);if(!ok(y,"allocate B"))return false;
  auto z=remote.allocate(bytes,deadline);if(!ok(z,"allocate C"))return false;
  if(!ok(remote.upload_all(x.handle,0,a,deadline),"upload A")||!ok(remote.upload_all(y.handle,0,b,deadline),"upload B"))return false;
  auto stream=remote.stream_create(deadline);if(!ok(stream,"stream create"))return false;
  auto event=remote.event_create(deadline);if(!ok(event,"event create"))return false;
  auto module=remote.load_ptx(vector_ptx,deadline);if(!ok(module,"PTX load"))return false;
  auto fn=remote.get_function(module.handle,"vector_add",deadline);if(!ok(fn,"function get"))return false;
  LaunchShape shape{{(count+255)/256,1,1},{256,1,1},0};
  const std::array<KernelArg,4> args{{{ArgKind::buffer,x.handle,0},{ArgKind::buffer,y.handle,0},{ArgKind::buffer,z.handle,0},{ArgKind::u32,count,0}}};
  if(!ok(remote.launch(fn.handle,stream.handle,shape,args,deadline),"launch")||
     !ok(remote.event_record(event.handle,stream.handle,deadline),"event record")||
     !ok(remote.event_sync(event.handle,deadline),"event sync")||
     !ok(remote.stream_sync(stream.handle,deadline),"stream sync")||
     !ok(remote.download_all(z.handle,0,out,deadline),"download"))return false;
  for(std::size_t i=0;i<count;++i)if(load(out,i)!=static_cast<std::uint32_t>(load(a,i)+load(b,i))){std::cerr<<"Mismatch at "<<i<<'\n';return false;}
  if(!ok(remote.release_function(fn.handle,deadline),"function release")||!ok(remote.unload_module(module.handle,deadline),"module unload")||
     !ok(remote.event_destroy(event.handle,deadline),"event destroy")||!ok(remote.stream_destroy(stream.handle,deadline),"stream destroy")||
     !ok(remote.free(x.handle,deadline),"free A")||!ok(remote.free(y.handle,deadline),"free B")||!ok(remote.free(z.handle,deadline),"free C"))return false;
  return true;
}
}
