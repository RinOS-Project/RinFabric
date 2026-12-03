// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/staged_copy.hpp>
using namespace rinfabric;
int main(){
 const auto n=staging_limit*2+17;
 std::vector<std::uint8_t> a(n),b(n);
 for(std::size_t i=0;i<n;++i)a[i]=static_cast<std::uint8_t>(i*17);
 unsigned reads=0,writes=0;
 auto read=[&](std::uint64_t p,std::span<std::uint8_t> data){++reads;if(data.size()>staging_limit)return false;std::copy_n(a.begin()+p,data.size(),data.begin());return true;};
 auto write=[&](std::uint64_t p,std::span<const std::uint8_t> data){++writes;std::copy(data.begin(),data.end(),b.begin()+p);return true;};
 auto result=staged_copy(0,0,n,read,write);
 if(result.status!=StagedStatus::ok||result.completed!=n||a!=b||reads!=3||writes!=3)return 1;
 result=staged_copy(0,0,n,read,[&](auto p,auto data){return p==0&&write(p,data);});
 if(result.status!=StagedStatus::write_failed||result.completed!=staging_limit)return 2;
 result=staged_copy(0,0,n,[&](auto p,auto data){return p==0&&read(p,data);},write);
 if(result.status!=StagedStatus::read_failed||result.completed!=staging_limit)return 3;
 auto before=reads;result=staged_copy(0,~std::uint64_t{0},2,read,write);
 if(result.status!=StagedStatus::invalid||reads!=before)return 4;
 result=staged_copy(0,0,0,read,write);if(result.status!=StagedStatus::ok||reads!=before)return 5;
 return 0;
}
