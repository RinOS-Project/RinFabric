// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/async_upload_chunks.hpp>
#include <array>
using namespace rinfabric;
static_assert(parse_async_byte_limit(nullptr,256)==256);
static_assert(parse_async_byte_limit("",256)==256);
static_assert(parse_async_byte_limit("256",256)==256);
static_assert(parse_async_byte_limit("255",256)==255);
static_assert(parse_async_byte_limit("257",256)==0);
static_assert(parse_async_byte_limit("0",256)==0);
static_assert(parse_async_byte_limit("0001",256)==1);
static_assert(parse_async_byte_limit("-1",256)==0);
static_assert(parse_async_byte_limit("+1",256)==0);
static_assert(parse_async_byte_limit("1 ",256)==0);
static_assert(parse_async_byte_limit("1MiB",256)==0);
static_assert(parse_async_byte_limit("999999999999999999999999999999999999",SIZE_MAX)==0);
static_assert(parse_async_byte_limit("268435456",async_stream_upload_max_bytes)==async_stream_upload_max_bytes);
static_assert(parse_async_byte_limit("134217729",async_stream_download_max_bytes)==0);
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
 unsigned waves=0,reservations=0,submitted=0;
 auto credit=[&]()->std::size_t{++waves;return 2;};
 auto reserve=[&](std::size_t n){++reservations;return n==2||n==1;};
 auto send=[&](std::uint64_t at,std::span<const std::uint8_t> part){if(at!=submitted*2||part.size()!=(submitted==11?1u:2u))return false;++submitted;return true;};
 if(!async_stream_upload_fits(2048,2)||async_stream_upload_fits(2049,2))return 10;
 if(!async_stream_download_fits(1024,2)||async_stream_download_fits(1025,2))return 15;
 if(!async_stream_upload_fits(async_stream_upload_max_bytes,1024*1024)||async_stream_upload_fits(async_stream_upload_max_bytes+1,1024*1024))return 16;
 if(!async_stream_download_fits(async_stream_download_max_bytes,1024*1024)||async_stream_download_fits(async_stream_download_max_bytes+1,1024*1024))return 17;
 if(submit_upload_waves(0,data,2,credit,reserve,send)!=23||waves!=6||reservations!=6||submitted!=12)return 11;
 submitted=0;reservations=0;
 if(submit_upload_waves(0,data,2,[](){return 0u;},reserve,send)||reservations||submitted)return 12;
 if(submit_upload_waves(0,data,2,credit,[](auto){return false;},send)||submitted)return 13;
 submitted=0;waves=0;
 if(submit_upload_waves(0,data,2,credit,reserve,[&](auto,auto){return ++submitted<4;})!=6||submitted!=4||waves!=2)return 14;
 std::array<std::uint8_t,2048> large{};
 unsigned large_submitted=0,large_waves=0;
 auto large_completed=submit_upload_waves(4096,large,2,[&](){++large_waves;return 8u;},[](auto n){return n==8;},[&](auto offset,auto part){
   if(offset!=4096+large_submitted*2||part.size()!=2)return false;
   ++large_submitted;return true;
 });
 if(large_completed!=large.size()||large_submitted!=1024||large_waves!=128)return 18;
 return 0;
}
