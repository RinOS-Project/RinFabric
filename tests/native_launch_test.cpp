// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/native_launch.hpp>
using namespace rinfabric;
int main(){
 VirtualAddressSpace remote;NativeRanges ranges;
 if(!ranges.insert(1,0x100000,64,remote)||!ranges.insert(2,0x200000,64,remote))return 1;
 auto token=remote.insert(3,1,64);if(!token)return 2;
 std::array kinds{ArgKind::buffer,ArgKind::u32};
 std::uint64_t ptr=0x100010;std::uint32_t scalar=42;
 std::array<void*,2> params{&ptr,&scalar};NativeArguments args;
 if(!args.read(ranges,1,kinds,params))return 3;
 std::uint64_t saved=0;std::memcpy(&saved,args.storage[0].data(),8);if(saved!=ptr)return 4;
 ptr=*token;if(args.read(ranges,1,kinds,params))return 5;
 ptr=0x200000;if(args.read(ranges,1,kinds,params))return 6;
 ptr=0x100040;if(args.read(ranges,1,kinds,params))return 7;
 ptr=0x100000;std::array<std::uint8_t,16> packed{};std::memcpy(packed.data(),&ptr,8);std::memcpy(packed.data()+12,&scalar,4);
 std::array<ParameterInfo,2> layout{{{0,8},{12,4}}};
 if(!args.read_packed(ranges,1,kinds,layout,packed)||args.read_packed(ranges,1,kinds,layout,std::span<const std::uint8_t>(packed).first(15)))return 8;
 return 0;
}
