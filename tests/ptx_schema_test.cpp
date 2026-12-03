// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/ptx_schema.hpp>
using namespace rinfabric;
int main(){
 auto a=ptx_entry_schema(".address_size 64\n // .entry f(.param .u64 x)\n.visible .entry f(.param .u64 .ptr .global .align 4 p, .param .u32 n, .param .f64 x) { ret; }","f");
 if(!a||*a!=std::vector<ArgKind>{ArgKind::buffer,ArgKind::u32,ArgKind::u64})return 1;
 if(ptx_entry_schema(".address_size 64 .entry f(.param .u64 p) {}","f"))return 2;
 if(ptx_entry_schema(".address_size 64 .entry f(.param .align 8 .b8 p[16]) {}","f"))return 3;
 if(ptx_entry_schema(".address_size 32 .entry f() {}","f"))return 4;
 if(ptx_entry_schema(".address_size 64 .entry f() {} .entry f() {}","f"))return 5;
 auto empty=ptx_entry_schema(".address_size 64 .entry f() {}","f");if(!empty||!empty->empty())return 6;
 if(ptx_entry_schema(".address_size 64 .entry f(.param .u32 n,) {}","f"))return 7;
 if(ptx_entry_schema(".address_size 64 .entry f() {} /*","f"))return 8;
 if(ptx_entry_schema(".address_size 64 .entry f(.param .u64 .ptr .shared p) {}","f"))return 9;
 return 0;
}
