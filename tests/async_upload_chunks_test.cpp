// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/async_upload_chunks.hpp>
#include <array>
using namespace rinfabric;
int main(){
 std::array<std::uint8_t,23> data{};
 if(async_upload_chunk_limit(24)||async_upload_chunk_limit(40)!=16||async_upload_chunk_limit(2*1024*1024)!=1024*1024)return 1;
 if(async_chunk_count(0,8)||async_chunk_count(8,0)||async_chunk_count(8,8)!=1||async_chunk_count(9,8)!=2||async_chunk_count(64,8)!=8||async_chunk_count(SIZE_MAX,1)!=SIZE_MAX)return 8;
 if(async_download_chunk_limit(4)||async_download_chunk_limit(40)!=36)return 9;
 if(!async_upload_fits(64,8)||async_upload_fits(65,8)||async_upload_fits(0,8)||async_upload_fits(1,0))return 2;
 unsigned calls=0;
 auto completed=submit_upload_chunks(100,data,8,[&](auto offset,auto part){
   if(offset!=100+calls*8||part.data()!=data.data()+calls*8||part.size()!=(calls==2?7u:8u))return false;
   ++calls;return true;
 });
 if(completed!=23||calls!=3)return 3;
 calls=0;completed=submit_upload_chunks(0,data,8,[&](auto,auto){return ++calls<2;});
 if(completed!=8||calls!=2)return 4;
 calls=0;completed=submit_upload_chunks(0,data,8,[&](auto,auto){++calls;return false;});
 if(completed||calls!=1)return 5;
 calls=0;completed=submit_upload_chunks(UINT64_MAX-1,data,8,[&](auto,auto){++calls;return true;});
 if(completed||calls)return 6;
 calls=0;completed=submit_upload_chunks(0,data,2,[&](auto,auto){++calls;return true;});
 if(completed||calls)return 7;
 return 0;
}
