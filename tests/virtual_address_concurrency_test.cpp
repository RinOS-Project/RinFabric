// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/virtual_address.hpp>
#include <array>
#include <atomic>
#include <thread>
#include <set>
using namespace rinfabric;
int main(){
 VirtualAddressSpace space;
 constexpr unsigned workers=8,count=128;
 std::array<std::array<std::uint64_t,count>,workers> tokens{};
 std::atomic<bool> ok{true};
 std::array<std::thread,workers> threads;
 for(unsigned w=0;w<workers;++w)threads[w]=std::thread([&,w]{
   for(unsigned i=0;i<count;++i){
     auto ptr=space.insert(w+1,i+1,32);
     if(!ptr){ok=false;return;}
     tokens[w][i]=*ptr;
     auto r=space.resolve(w+1,*ptr+1,31);
     if(!r||r->handle!=i+1||space.resolve(w+2,*ptr,1))ok=false;
   }
 });
 for(auto& t:threads)t.join();
 if(!ok||space.live()!=workers*count)return 1;
 std::set<std::uint64_t> unique;
 for(auto& row:tokens)for(auto p:row)if(!unique.insert(p).second)return 2;
 for(unsigned w=0;w<workers;++w)threads[w]=std::thread([&,w]{
   if(w%2==0)space.invalidate(w+1);
   else for(auto p:tokens[w])if(!space.resolve(w+1,p,32))ok=false;
 });
 for(auto& t:threads)t.join();
 if(!ok||space.live()!=workers/2*count)return 3;
 for(unsigned w=0;w<workers;++w)for(auto p:tokens[w])
   if(space.classify(p)!=(w%2?AddressClass::live:AddressClass::reserved_invalid))return 4;
 for(unsigned w=1;w<workers;w+=2)for(auto p:tokens[w])if(!space.erase(w+1,p))return 5;
 return space.live()?6:0;
}
