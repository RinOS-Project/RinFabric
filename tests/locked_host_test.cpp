// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/locked_host.hpp>
#include <limits>
#include <cstring>
int main(){
 using namespace rinfabric;
 auto n=locked_host_extent(1);
 if(!n||locked_host_extent(n)!=n||locked_host_extent(n+1)!=2*n||locked_host_extent(0)||locked_host_extent(std::numeric_limits<std::size_t>::max()))return 1;
 if(allocate_locked_host(0)||free_locked_host(nullptr,n))return 2;
 auto p=allocate_locked_host(n);if(!p)return 77; // CI OS lock quota may be zero
 auto b=static_cast<unsigned char*>(p);
 for(std::size_t i=0;i<n;++i)if(b[i])return 3;
 std::memset(p,0x5a,n);
 if(b[n-1]!=0x5a||!free_locked_host(p,n))return 4;
 return 0;
}
