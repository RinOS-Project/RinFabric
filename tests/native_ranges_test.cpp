// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/native_ranges.hpp>
using namespace rinfabric;
int main(){
 VirtualAddressSpace remote;
 if(!remote.configure_reserved_range(0x100000,0x40000))return 1;
 NativeRanges n;
 if(!n.insert(1,0x200000,128,remote)||!n.insert(2,0x200080,128,remote))return 2;
 if(n.insert(2,0x200001,1,remote)||n.insert(2,0x1fffff,2,remote))return 3;
 if(n.insert(1,0xfffff,2,remote)||n.insert(1,0x13ffff,2,remote)||n.insert(1,0x100000,1,remote))return 4;
 if(n.insert(1,~std::uint64_t{0},2,remote)||n.insert(0,1,1,remote)||n.insert(1,1,0,remote))return 5;
 if(!n.contains(1,0x200001,127)||n.contains(1,0x200001,128)||n.contains(2,0x200001,1)||n.contains(1,0x200080,0))return 6;
 if(n.erase(1,0x200001)||n.erase(2,0x200000)||!n.owns_base(1,0x200000))return 7;
 n.invalidate(1);if(n.contains(1,0x200000,1)||!n.contains(2,0x200080,128))return 8;
 if(!n.insert(3,0x200000,128,remote)||!n.erase(3,0x200000))return 9;
 return 0;
}
