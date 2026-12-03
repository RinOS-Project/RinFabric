// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/module_format.hpp>
#include <array>
using namespace rinfabric;
int main(){
  constexpr std::string_view ptx=".version 6.0\n.target sm_50\n";
  if(detect_module_format({reinterpret_cast<const std::uint8_t*>(ptx.data()),ptx.size()})!=ModuleFormat::ptx)return 1;
  std::array<std::uint8_t,17> fat{0x50,0xed,0x55,0xba,1,0,16,0,1};
  if(detect_module_format(fat)!=ModuleFormat::fatbin)return 2;
  fat[8]=2;if(detect_module_format(fat)!=ModuleFormat::invalid)return 3;
  std::array<std::uint8_t,4> elf{0x7f,'E','L','F'};
  if(detect_module_format(elf)!=ModuleFormat::invalid)return 4;
  return 0;
}
