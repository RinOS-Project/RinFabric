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
 if(a.acquire(2,data,1)||a.acquire(1,data+63,2)||a.acquire(1,data,0))return 8;
 auto l=a.acquire(1,data+1,63),m=a.acquire(1,data,64);
 if(!l||!m||e->leases!=2||a.release(*e))return 9;
 auto moved=std::move(l);if(l||!moved||e->leases!=2)return 10;
 m=std::move(moved);if(moved||!m||e->leases!=1||a.release(*e))return 11;
 m.reset();if(e->leases||!a.release(*q)||!a.release(*e))return 12;
 if(a.used()||a.has_owner(1)||a.find(data))return 5;
 // Reused slot is not pinned by a previously released lease.
 auto reused=a.reserve(3,64);if(!reused||reused->leases)return 13;
 reused->pointer=data;
 {auto scope=a.acquire(3,data,64);if(!scope||a.release(*reused))return 14;}
 if(!a.release(*reused))return 15;
 for(std::size_t i=0;i<HostAllocations::max_slots;++i)if(!a.reserve(i+1,1))return 6;
 if(a.reserve(999,1))return 7;
 HostAllocations rounded;
 if(rounded.reserve(1,64,HostAllocations::Kind::os_locked,32))return 16;
 auto page=rounded.reserve(1,64,HostAllocations::Kind::os_locked,4096);
 if(!page||rounded.used()!=4096||page->kind!=HostAllocations::Kind::os_locked)return 17;
 page->pointer=data;
 if(rounded.contains(1,data,65)||!rounded.release(*page)||rounded.used())return 18;
 return 0;
}
