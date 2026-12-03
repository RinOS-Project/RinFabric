// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/module_image.hpp>
#include <vector>
using namespace rinfabric;
int main(){
  std::vector<std::uint8_t> elf(128);
  auto put=[](auto& b,std::size_t p,std::uint64_t v,unsigned n){for(unsigned i=0;i<n;++i)b[p+i]=static_cast<std::uint8_t>(v>>(8*i));};
  put(elf,0,0x464c457f,4);elf[4]=2;elf[5]=1;elf[6]=1;
  put(elf,18,190,2);put(elf,20,1,4);put(elf,40,64,8);
  put(elf,52,64,2);put(elf,58,64,2);put(elf,60,1,2);
  if(!valid_module_image(ImageKind::cubin,elf))return 1;
  put(elf,64+24,127,8);put(elf,64+32,2,8);
  if(valid_module_image(ImageKind::cubin,elf))return 2;
  put(elf,64+32,1,8);if(!valid_module_image(ImageKind::cubin,elf))return 3;
  put(elf,40,~std::uint64_t{0},8);if(valid_module_image(ImageKind::cubin,elf))return 4;
  std::vector<std::uint8_t> fat(32);
  put(fat,0,0xba55ed50,4);put(fat,4,1,2);put(fat,6,16,2);put(fat,8,16,8);
  if(!valid_module_image(ImageKind::fatbin,fat))return 5;
  fat.pop_back();if(valid_module_image(ImageKind::fatbin,fat))return 6;
  if(valid_module_image(static_cast<ImageKind>(99),fat))return 7;
  return 0;
}
