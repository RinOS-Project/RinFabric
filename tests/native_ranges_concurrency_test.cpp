// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/native_ranges.hpp>
#include <array>
#include <atomic>
#include <thread>
using namespace rinfabric;
int main(){
 VirtualAddressSpace remote;NativeRanges ranges;
 constexpr unsigned workers=8,count=128;
 std::atomic<bool> ok{true};
 std::array<std::thread,workers> threads;
 auto address=[](unsigned w,unsigned i){return std::uint64_t{0x100000}+std::uint64_t(w*count+i)*256;};
 for(unsigned w=0;w<workers;++w)threads[w]=std::thread([&,w]{
   for(unsigned i=0;i<count;++i){
     auto p=address(w,i);
     if(!ranges.insert(w+1,p,128,remote)||!ranges.contains(w+1,p+1,127)||ranges.contains(w+2,p,1))ok=false;
   }
 });
 for(auto& t:threads)t.join();
 if(!ok)return 1;
 for(unsigned w=0;w<workers;++w)threads[w]=std::thread([&,w]{
   if(w%2==0)ranges.invalidate(w+1);
   else for(unsigned i=0;i<count;++i)if(!ranges.owns_base(w+1,address(w,i)))ok=false;
 });
 for(auto& t:threads)t.join();
 if(!ok)return 2;
 for(unsigned w=0;w<workers;++w)for(unsigned i=0;i<count;++i)
   if(ranges.owns_base(w+1,address(w,i))!=(w%2!=0))return 3;
 return 0;
}
