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

inline std::size_t kernel_arg_width(ArgKind k) noexcept{
  switch(k){case ArgKind::u8:return 1;case ArgKind::u16:return 2;case ArgKind::u32:return 4;case ArgKind::u64:case ArgKind::buffer:return 8;default:return 0;}
}
inline constexpr std::size_t max_packed_bytes=32764;
inline bool valid_parameter_layout(std::span<const ArgKind> kinds,std::span<const ParameterInfo> layout) noexcept{
  if(kinds.size()!=layout.size()||kinds.size()>max_kernel_args)return false;
  std::uint64_t end=0;
  for(std::size_t i=0;i<layout.size();++i){
    auto p=layout[i];
    if(!p.size||p.size!=kernel_arg_width(kinds[i])||p.offset<end||p.offset>max_packed_bytes||p.size>max_packed_bytes-p.offset)return false;
    end=p.offset+p.size;
  }
  return true;
}
// Buffer is read-only; the shared marshaller only reads from parameter storage.
inline std::optional<std::vector<KernelArg>> marshal_packed_parameters(
    const VirtualAddressSpace& space,std::uint64_t session,std::span<const ArgKind> kinds,
    std::span<const ParameterInfo> layout,std::span<const std::uint8_t> bytes){
  if(bytes.size()>max_packed_bytes||!valid_parameter_layout(kinds,layout))return {};
  std::array<void*,max_kernel_args> params{};
  for(std::size_t i=0;i<layout.size();++i){
    auto p=layout[i];
    if(p.offset>bytes.size()||p.size>bytes.size()-p.offset)return {};
    params[i]=const_cast<std::uint8_t*>(bytes.data()+p.offset);
  }
  return marshal_parameters(space,session,kinds,std::span<void* const>(params.data(),kinds.size()));
}
}
