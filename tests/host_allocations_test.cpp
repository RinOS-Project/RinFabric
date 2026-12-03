// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/host_allocations.hpp>
using namespace rinfabric;
int main(){
 HostAllocations a;
 unsigned char data[64]{};
 if(a.reserve(0,1)||a.reserve(1,0)||a.reserve(1,HostAllocations::max_bytes+1))return 1;
 auto e=a.reserve(1,64);if(!e||a.used()!=64||!a.has_owner(1)||a.find(nullptr))return 2;
 e->pointer=data;
 if(a.find(data)!=e||a.find(data+1)||!a.contains(1,data+1,63)||a.contains(1,data+1,64)||a.contains(2,data,1))return 3;
 auto q=a.reserve(2,HostAllocations::max_bytes-64);if(!q||a.reserve(3,1))return 4;
 a.release(*q);a.release(*e);if(a.used()||a.has_owner(1)||a.find(data))return 5;
 for(std::size_t i=0;i<HostAllocations::max_slots;++i)if(!a.reserve(i+1,1))return 6;
 if(a.reserve(999,1))return 7;
 return 0;
}
