// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
#include <rinfabric/virtual_address.hpp>
#include <cstring>
namespace rinfabric {
// Explicit caller-provided parameter schema; never infer pointers from integer bits.
inline std::optional<std::vector<KernelArg>> marshal_parameters(
    const VirtualAddressSpace& space,std::uint64_t session,
    std::span<const ArgKind> kinds,std::span<void* const> params){
  if(kinds.size()!=params.size()||kinds.size()>max_kernel_args)return {};
  std::vector<KernelArg> result;result.reserve(kinds.size());
  for(std::size_t i=0;i<kinds.size();++i){
    if(!params[i])return {};
    KernelArg a{kinds[i],0,0};
    switch(a.kind){
      case ArgKind::u8:{std::uint8_t v;std::memcpy(&v,params[i],sizeof(v));a.value=v;break;}
      case ArgKind::u16:{std::uint16_t v;std::memcpy(&v,params[i],sizeof(v));a.value=v;break;}
      case ArgKind::u32:{std::uint32_t v;std::memcpy(&v,params[i],sizeof(v));a.value=v;break;}
      case ArgKind::u64:{std::memcpy(&a.value,params[i],sizeof(a.value));break;}
      case ArgKind::buffer:{
        std::uint64_t ptr;std::memcpy(&ptr,params[i],sizeof(ptr));
        auto r=space.resolve(session,ptr,1);if(!r)return {};
        a.value=r->handle;a.offset=r->offset;break;
      }
      default:return {};
    }
    result.push_back(a);
  }
  return result;
}
}
