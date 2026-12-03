// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/proxy_launch.hpp>
#include <rinfabric/native_ranges.hpp>
namespace rinfabric {
// Only explicitly classified pointer parameters are accepted as pointers.
// Copy argument storage before native dispatch; no reinterpretation of scalars.
struct NativeArguments {
 std::array<std::array<std::uint8_t,8>,max_kernel_args> storage{};
 bool read(const NativeRanges& ranges,std::uint64_t owner,std::span<const ArgKind> kinds,std::span<void* const> params){
   if(kinds.size()!=params.size()||kinds.size()>max_kernel_args)return false;
   for(std::size_t i=0;i<kinds.size();++i){
     auto width=kernel_arg_width(kinds[i]);if(!width||!params[i])return false;
     std::memcpy(storage[i].data(),params[i],width);
     if(kinds[i]==ArgKind::buffer){
       std::uint64_t address=0;std::memcpy(&address,storage[i].data(),8);
       if(!ranges.contains(owner,address,1))return false;
     }
   }
   return true;
 }
 bool read_packed(const NativeRanges& ranges,std::uint64_t owner,std::span<const ArgKind> kinds,std::span<const ParameterInfo> layout,std::span<const std::uint8_t> bytes){
   if(bytes.size()>max_packed_bytes||!valid_parameter_layout(kinds,layout))return false;
   std::array<void*,max_kernel_args> params{};
   for(std::size_t i=0;i<layout.size();++i){
     const auto p=layout[i];if(p.offset>bytes.size()||p.size>bytes.size()-p.offset)return false;
     params[i]=const_cast<std::uint8_t*>(bytes.data()+p.offset);
   }
   return read(ranges,owner,kinds,{params.data(),kinds.size()});
 }
};
}
