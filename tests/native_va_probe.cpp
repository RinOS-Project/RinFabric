// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/native_va.hpp>
#include <iostream>
int main(){
 auto reservation=rinfabric::NativeVaReservation::reserve(1ull<<30);
 if(!reservation){std::cerr<<"Native CUDA VMM reservation unavailable\n";return 77;}
 rinfabric::VirtualAddressSpace space;
 if(!reservation->configure(space))return 1;
 auto p=space.insert(1,1,4096);
 if(!p||*p!=reservation->base())return 2;
 std::cout<<"Reserved unmapped CUDA VA: "<<reservation->base()<<" bytes="<<reservation->bytes()<<'\n';
 return 0;
}
