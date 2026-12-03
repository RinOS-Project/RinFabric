// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/module_image.hpp>
namespace rinfabric {
namespace {
using Bytes=std::span<const std::uint8_t>;
bool range(Bytes b,std::uint64_t offset,std::uint64_t n){return offset<=b.size()&&n<=b.size()-offset;}
std::uint64_t le(Bytes b,std::size_t p,unsigned n){std::uint64_t v=0;for(unsigned i=0;i<n;++i)v|=std::uint64_t(b[p+i])<<(8*i);return v;}
bool table(Bytes b,std::uint64_t offset,std::uint64_t count,std::uint64_t size){return size&&offset<=b.size()&&count<=(b.size()-offset)/size;}
}
bool valid_module_image(ImageKind kind,Bytes b) noexcept{
  if(b.empty()||b.size()>max_module_bytes)return false;
  if(kind==ImageKind::fatbin){
    // Standalone NVIDIA fatbinary header, not the host pointer wrapper.
    if(b.size()<16||le(b,0,4)!=0xba55ed50u||le(b,4,2)!=1)return false;
    auto header=le(b,6,2),payload=le(b,8,8);
    return header==16&&payload>0&&payload==b.size()-header;
  }
  if(kind!=ImageKind::cubin||b.size()<64||le(b,0,4)!=0x464c457fu||
     b[4]!=2||b[5]!=1||b[6]!=1||le(b,18,2)!=190||le(b,20,4)!=1||le(b,52,2)!=64)return false;
  auto phoff=le(b,32,8),shoff=le(b,40,8);
  auto phsize=le(b,54,2),phnum=le(b,56,2),shsize=le(b,58,2),shnum=le(b,60,2),str=le(b,62,2);
  // Reject extended numbering and unsupported layouts, fail closed.
  if(!shnum||shsize!=64||str>=shnum||shoff<64||!table(b,shoff,shnum,shsize))return false;
  if(phnum&&(phsize!=56||phoff<64||!table(b,phoff,phnum,phsize)))return false;
  for(std::uint64_t i=0;i<shnum;++i){
    auto p=static_cast<std::size_t>(shoff+i*shsize);
    if(le(b,p+4,4)!=8&&!range(b,le(b,p+24,8),le(b,p+32,8)))return false;
  }
  for(std::uint64_t i=0;i<phnum;++i){
    auto p=static_cast<std::size_t>(phoff+i*phsize);
    if(!range(b,le(b,p+8,8),le(b,p+32,8)))return false;
  }
  return true;
}
}
