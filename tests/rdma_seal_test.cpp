// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/rdma.hpp>
#include <array>
#include <algorithm>
using namespace rinfabric;
int main(){
  std::array<std::uint8_t,32> key{};
  std::array<std::uint8_t,40> aad{};
  std::array<std::uint8_t,256> plain{},out{};
  std::array<std::uint8_t,256+rdma_tag_bytes> wire{};
  for(std::size_t i=0;i<plain.size();++i)plain[i]=static_cast<std::uint8_t>(i);
  if(!rdma_seal(key,aad,plain,wire)||!rdma_open(key,aad,wire,out)||out!=plain)return 1;
  if(std::equal(plain.begin(),plain.end(),wire.begin()))return 2;
  wire.back()^=1;
  if(rdma_open(key,aad,wire,out)||std::any_of(out.begin(),out.end(),[](auto x){return x!=0;}))return 3;
  wire.back()^=1;aad[0]=1;
  if(rdma_open(key,aad,wire,out))return 4;
  aad[0]=0;key[0]=1;
  if(rdma_open(key,aad,wire,out))return 5;
  if(rdma_seal(key,aad,plain,std::span<std::uint8_t>(wire).first(wire.size()-1)))return 6;
  if(RdmaRecord::listen("not-an-ip",wire.size())||RdmaRecord::listen("0.0.0.0",wire.size())||
     RdmaRecord::connect("127.0.0.1","127.0.0.1",0,wire.size(),std::chrono::steady_clock::now()))return 7;
  // Legacy calls and persistent invalid endpoints must both fail safely.
  if(RdmaRecord::listen("0.0.0.0",wire.size(),true)||
     RdmaRecord::connect("127.0.0.1","127.0.0.1",0,wire.size(),std::chrono::steady_clock::now(),true))return 8;
  return 0;
}
