// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "cli_parse.hpp"
#include <iostream>
#include <chrono>
#include <locale>
using namespace rinfabric;
using namespace std::chrono_literals;
namespace {
bool ok(const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;}
using Clock=std::chrono::steady_clock;
std::uint64_t elapsed(Clock::time_point t){
  return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-t).count());
}
}
int main(int argc,char** argv){
  std::cout.imbue(std::locale::classic());
  if(argc!=12){
    std::cerr<<"Usage: rinfabric-rpc-benchmark SERVER_IP PORT CA CERT KEY SERVER_DNS GPU_ORDINAL BYTES_PER_COPY COMMANDS REPEATS WARMUPS\n";
    return 2;
  }
  std::uint16_t port=0;std::uint32_t ordinal=0;
  std::size_t bytes=0,count=0,repeats=0,warmups=0;
  if(!parse_number(argv[2],port)||!port||!parse_number(argv[7],ordinal)||
     !parse_number(argv[8],bytes)||!bytes||bytes>8*1024*1024||
     !parse_number(argv[9],count)||count<2||count>submission_batch_limit||
     bytes>64*1024*1024/count||!parse_number(argv[10],repeats)||!repeats||repeats>1000||
     !parse_number(argv[11],warmups)||warmups>100)return 2;
  auto d=Clock::now()+10s;
  auto tcp=connect_tcp(argv[1],port,d);if(tcp.status!=IoStatus::ok)return 1;
  IoStatus status;
  auto tls=TlsStream::authenticate(std::move(tcp.stream),{TlsRole::client,argv[3],argv[4],argv[5],argv[6]},d,status);
  if(!tls)return 1;
  constexpr auto features=feature_memory|feature_legacy_stream|submission_batch_features|feature_submission_batch_v2;
  auto n=negotiate_client(*tls,{1,features,1024*1024},features,d);
  if(n.status!=IoStatus::ok||(n.agreed.features&features)!=features||
     n.agreed.frame_limit<count*56||n.agreed.frame_limit<4+count*submission_result_bytes){
    std::cerr<<"Required batch v2 capabilities/frame not available\n";return 1;
  }
  RemoteMemory remote(std::move(tls),n.agreed);
  d=Clock::now()+60s;
  if(!ok(remote.open(ordinal,d)))return 1;
  const auto total=bytes*count;
  auto a=remote.allocate(total,d),b=remote.allocate(total,d);
  if(!ok(a)||!ok(b))return 1;
  std::vector<std::uint8_t> input(total),output(total),zero(total,0);
  std::array<SubmissionCommand,submission_batch_limit> commands{};
  std::array<SubmissionResult,submission_batch_limit> results{};
  for(std::size_t i=0;i<count;++i)commands[i]=SubmissionCommand::copy(b.handle,i*bytes,a.handle,i*bytes,bytes,0);
  // Alternate the order of the two modes to reduce fixed ordering bias.
  // Each sample has fresh source and poisoned destination, both outside timing.
  for(std::size_t i=0;i<warmups+repeats;++i){
    for(unsigned j=0;j<2;++j){
      const bool batch=(i+j)%2!=0;
      for(std::size_t k=0;k<total;++k)input[k]=static_cast<std::uint8_t>(1+(k*131+k/256+i*17+j*29)%255);
      d=Clock::now()+60s;
      auto up=remote.upload_all(a.handle,0,input,d),clear=remote.upload_all(b.handle,0,zero,d);
      if(up.io!=IoStatus::ok||up.status!=MemoryStatus::ok||up.completed!=total||
         clear.io!=IoStatus::ok||clear.status!=MemoryStatus::ok||clear.completed!=total||
         !ok(remote.context_sync(d)))return 1;
      remote.reset_metrics();d=Clock::now()+60s;
      const auto start=Clock::now();
      if(batch){
        if(!ok(remote.submit_batch(std::span(commands).first(count),std::span(results).first(count),d)))return 1;
        for(auto r:std::span(results).first(count))if(!r.attempted||r.status!=MemoryStatus::ok||!r.receipt)return 1;
      }else for(std::size_t k=0;k<count;++k){
        auto r=remote.copy_async(b.handle,k*bytes,a.handle,k*bytes,bytes,0,d);
        if(!ok(r)||!r.handle)return 1;
      }
      const auto submit_ns=elapsed(start);
      auto submission=remote.metrics();
      if(!ok(remote.context_sync(d)))return 1;
      const auto fenced_ns=elapsed(start);
      auto fenced=remote.metrics();
      if(submission.requests!=(batch?1:count)||fenced.requests!=submission.requests+1)return 1;
      d=Clock::now()+60s;
      auto read=remote.download_all(b.handle,0,output,d);
      if(read.io!=IoStatus::ok||read.status!=MemoryStatus::ok||read.completed!=total||output!=input){
        std::cerr<<"Copy verification failed\n";return 1;
      }
      if(i>=warmups){
        std::cout<<"{\"schema\":1,\"benchmark\":\"remote_dtod\",\"sample\":"<<i-warmups
                 <<",\"mode\":\""<<(batch?"batch_v2":"sequential")<<"\",\"gpu_ordinal\":"<<ordinal
                 <<",\"features\":"<<n.agreed.features<<",\"frame_limit\":"<<n.agreed.frame_limit
                 <<",\"bytes_per_copy\":"<<bytes<<",\"commands\":"<<count<<",\"logical_bytes\":"<<total
                 <<",\"submit_ns\":"<<submit_ns<<",\"fenced_ns\":"<<fenced_ns
                 <<",\"verified\":true,\"submission\":"<<submission.json()<<",\"fenced\":"<<fenced.json()<<"}\n";
      }
    }
  }
  d=Clock::now()+60s;
  if(!ok(remote.free(a.handle,d))||!ok(remote.free(b.handle,d))||!ok(remote.close(d)))return 1;
  // A final marker distinguishes complete runs from partial JSON logs.
  std::cout<<"{\"schema\":1,\"benchmark\":\"remote_dtod\",\"complete\":true,\"samples\":"<<2*repeats<<"}\n";
  return 0;
}
