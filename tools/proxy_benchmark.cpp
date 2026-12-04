// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include "cli_parse.hpp"
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <locale>
#include <vector>
namespace {
using Clock=std::chrono::steady_clock;
bool enabled(const char* key){const auto* value=std::getenv(key);return value&&std::strcmp(value,"1")==0;}
bool check(CUresult r,const char* op){if(r==CUDA_SUCCESS)return true;std::cerr<<op<<" failed: "<<static_cast<int>(r)<<'\n';return false;}
std::uint64_t elapsed(Clock::time_point t){
  return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-t).count());
}
struct Resources {
  CUcontext ctx=nullptr;CUstream stream=nullptr;CUdeviceptr a=0,b=0;void* src=nullptr;void* dst=nullptr;
  // On ambiguous failures, do not free possibly leased storage or replay.
  // The process exits and the session is torn down.
  bool finish(){
    return check(cuStreamDestroy(stream),"stream destroy")&&check(cuMemFree(a),"free a")&&
      check(cuMemFree(b),"free b")&&(!src||check(cuMemFreeHost(src),"free source"))&&
      (!dst||check(cuMemFreeHost(dst),"free destination"))&&check(cuCtxDestroy(ctx),"context destroy");
  }
};
}
int main(int argc,char** argv){
  std::cout.imbue(std::locale::classic());
  if(argc!=7){
    std::cerr<<"Usage: rinfabric-proxy-benchmark GPU_ORDINAL dtod|roundtrip BYTES_PER_COPY COMMANDS REPEATS WARMUPS\n";return 2;
  }
  int ordinal=0;std::size_t bytes=0,count=0,repeats=0,warmups=0;
  const std::string_view mode=argv[2];const bool roundtrip=mode=="roundtrip";
  if((!roundtrip&&mode!="dtod")||!parse_number(argv[1],ordinal)||ordinal<0||
     !parse_number(argv[3],bytes)||!bytes||bytes>16*1024*1024||
     !parse_number(argv[4],count)||!count||count>16||(roundtrip&&count!=1)||
     bytes>64*1024*1024/count||!parse_number(argv[5],repeats)||!repeats||repeats>1000||
     !parse_number(argv[6],warmups)||warmups>100)return 2;
  if(enabled("RINFABRIC_EXPERIMENTAL_HYBRID")){
    std::cerr<<"Benchmark requires remote-only routing\n";return 2;
  }
  if(roundtrip&&!enabled("RINFABRIC_REMOTE_LOCKED_HOST")){
    std::cerr<<"Roundtrip requires RINFABRIC_REMOTE_LOCKED_HOST=1 and sufficient OS lock quota\n";return 2;
  }
  const auto total=bytes*count;Resources r;
  if(!check(cuInit(0),"init")||!check(cuCtxCreate_v2(&r.ctx,0,ordinal),"context create")||
     !check(cuStreamCreate(&r.stream,CU_STREAM_DEFAULT),"stream create")||
     !check(cuMemAlloc(&r.a,total),"allocate a")||!check(cuMemAlloc(&r.b,total),"allocate b"))return 1;
  if(roundtrip&&(!check(cuMemAllocHost(&r.src,total),"allocate locked source")||
                 !check(cuMemAllocHost(&r.dst,total),"allocate locked destination")))return 1;
  std::vector<unsigned char> input(total),output(total),zero(total,0);
  for(std::size_t i=0;i<warmups+repeats;++i){
    for(std::size_t k=0;k<total;++k)input[k]=static_cast<unsigned char>(1+(k*131+k/256+i*17)%255);
    if(!check(cuMemcpyHtoD(r.b,zero.data(),total),"poison destination"))return 1;
    if(roundtrip){
      std::memcpy(r.src,input.data(),total);std::memset(r.dst,0,total);
      if(!check(cuMemcpyHtoD(r.a,zero.data(),total),"poison source"))return 1;
    }else if(!check(cuMemcpyHtoD(r.a,input.data(),total),"upload source"))return 1;
    if(!check(cuCtxSynchronize(),"pre-sample fence"))return 1;
    const auto start=Clock::now();
    if(roundtrip&&!check(cuMemcpyHtoDAsync(r.a,r.src,total,r.stream),"async upload"))return 1;
    for(std::size_t k=0;k<count;++k)
      if(!check(cuMemcpyDtoDAsync(r.b+k*bytes,r.a+k*bytes,bytes,r.stream),"async copy"))return 1;
    if(roundtrip&&!check(cuMemcpyDtoHAsync(r.dst,r.b,total,r.stream),"async download"))return 1;
    const auto submit_ns=elapsed(start);
    if(!check(cuStreamSynchronize(r.stream),"public stream fence"))return 1;
    const auto fenced_ns=elapsed(start);
    if(roundtrip?std::memcmp(r.dst,input.data(),total)!=0:
       (!check(cuMemcpyDtoH(output.data(),r.b,total),"verify readback")||output!=input)){
      std::cerr<<"Transfer verification failed\n";return 1;
    }
    if(i>=warmups){
      std::cout<<"{\"schema\":1,\"benchmark\":\"proxy_"<<mode<<"\",\"sample\":"<<i-warmups
               <<",\"gpu_ordinal\":"<<ordinal<<",\"bytes_per_copy\":"<<bytes<<",\"commands\":"<<count
               <<",\"logical_bytes\":"<<total<<",\"submit_ns\":"<<submit_ns<<",\"fenced_ns\":"<<fenced_ns
               <<",\"verified\":true,\"requested_flags\":{";
      bool first=true;
      for(auto key:{"RINFABRIC_HOST_ASYNC_D2D","RINFABRIC_HOST_ASYNC_H2D","RINFABRIC_HOST_ASYNC_D2H",
                    "RINFABRIC_HOST_ASYNC_BATCH","RINFABRIC_HOST_ASYNC_BATCH_STAGING","RINFABRIC_HOST_ASYNC_BATCH_WAVES",
                    "RINFABRIC_HOST_ASYNC_STREAM_DOWNLOAD","RINFABRIC_HOST_ASYNC_BATCH_COLLECT","RINFABRIC_IDLE_PROGRESS",
                    "RINFABRIC_RPC_QUERY_PIPELINE","RINFABRIC_RPC_READ_PIPELINE","RINFABRIC_RPC_WRITE_PIPELINE"}){
        if(!first)std::cout<<',';first=false;
        std::cout<<'"'<<key<<"\":"<<(enabled(key)?"true":"false");
      }
      std::cout<<"}}\n";
    }
  }
  if(!r.finish())return 1;
  std::cout<<"{\"schema\":1,\"benchmark\":\"proxy_"<<mode<<"\",\"complete\":true,\"samples\":"<<repeats<<"}\n";
  return 0;
}
