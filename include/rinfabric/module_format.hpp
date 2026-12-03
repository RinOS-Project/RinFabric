// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/module_image.hpp>
#include <string_view>
namespace rinfabric {
enum class ModuleFormat { invalid, ptx, cubin, fatbin };
inline ModuleFormat detect_module_format(std::span<const std::uint8_t> b) noexcept{
  if(b.empty()||b.size()>max_module_bytes)return ModuleFormat::invalid;
  if(b.size()>=4){
    if(b[0]==0x7f&&b[1]=='E'&&b[2]=='L'&&b[3]=='F')
      return valid_module_image(ImageKind::cubin,b)?ModuleFormat::cubin:ModuleFormat::invalid;
    if(b[0]==0x50&&b[1]==0xed&&b[2]==0x55&&b[3]==0xba)
      return valid_module_image(ImageKind::fatbin,b)?ModuleFormat::fatbin:ModuleFormat::invalid;
  }
  // PTX is textual; optional final NUL is handled by the caller.
  for(std::size_t i=0;i<b.size();++i){
    auto c=b[i];
    if(c==0&&i+1==b.size())continue;
    if(c<32&&c!='\n'&&c!='\r'&&c!='\t')return ModuleFormat::invalid;
  }
  auto text=std::string_view(reinterpret_cast<const char*>(b.data()),b.size());
  if(text.find(".version")==std::string_view::npos||text.find(".target")==std::string_view::npos)return ModuleFormat::invalid;
  return ModuleFormat::ptx;
}
}
