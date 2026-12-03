// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/virtual_address.hpp>
#include <limits>
using namespace rinfabric;
int main(){
  VirtualAddressSpace v(2);
  if(v.insert(0,1,4)||v.insert(1,0,4)||v.insert(1,1,0)||v.insert(1,1,std::numeric_limits<std::uint64_t>::max()))return 1;
  auto a=v.insert(1,8,100),b=v.insert(2,8,100);
  if(!a||!b||*a==*b||*a%v.alignment||*b%v.alignment||v.insert(1,9,4))return 2;
  auto x=v.resolve(1,*a+20,80);
  if(!x||x->handle!=8||x->offset!=20||x->size!=100)return 3;
  if(v.resolve(2,*a,1)||v.resolve(1,*a+20,81)||v.resolve(1,*a+100,0)||v.resolve(1,*a,~std::uint64_t{0}))return 4;
  if(v.erase(2,*a)||v.erase(1,*a+1)||!v.erase(1,*a)||v.erase(1,*a))return 5;
  if(v.classify(*a)!=AddressClass::reserved_invalid||v.classify(*b)!=AddressClass::live||v.classify(1)!=AddressClass::outside)return 6;
  auto c=v.insert(1,9,16);if(!c||*c<=*b||v.resolve(1,*a,1))return 7;
  v.invalidate(2);if(v.live()!=1||v.resolve(2,*b,1)||!v.resolve(1,*c,16))return 8;
  VirtualAddressSpace full;
  auto all=full.insert(1,1,full.end-full.begin-full.alignment);
  if(!all||full.insert(1,2,1))return 9;
  return 0;
}
