// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/peer_pipeline.hpp>
#include <vector>
#include <stdexcept>
using namespace rinfabric;
int main(){
  const auto n=peer_pipeline_chunk*3+17;
  std::vector<std::uint8_t> staging(peer_pipeline_workspace),input(n),output;
  for(std::size_t i=0;i<n;++i)input[i]=static_cast<std::uint8_t>(i%251);
  for(unsigned scenario=0;scenario<5;++scenario){
    bool pending=false,bad=false;std::size_t offset=0;
    unsigned submissions=0,fences=0,consumes=0;
    std::span<std::uint8_t> target;
    output.clear();
    auto submit=[&](std::size_t off,std::span<std::uint8_t> bytes){
      if(pending)bad=true;
      ++submissions;offset=off;target=bytes;pending=true;
      return scenario==3&&submissions==2?MemoryStatus::driver_error:MemoryStatus::ok;
    };
    auto fence=[&]{
      if(!pending)bad=true;
      ++fences;
      if(scenario==4&&fences==2)return MemoryStatus::driver_error;
      std::copy_n(input.begin()+offset,target.size(),target.begin());
      pending=false;return MemoryStatus::ok;
    };
    auto consume=[&](std::span<const std::uint8_t> bytes){
      ++consumes;
      // A later DMA must already be queued during each nonfinal send.
      if(consumes<4&&(!pending||bytes.data()==target.data()))bad=true;
      if(scenario==1&&consumes==1)return false;
      if(scenario==2&&consumes==1)throw std::runtime_error("sink");
      output.insert(output.end(),bytes.begin(),bytes.end());return true;
    };
    auto rc=peer_download_pingpong(staging,n,submit,fence,consume);
    if(bad)return 1;
    if(!scenario&&(rc!=MemoryStatus::ok||pending||output!=input||submissions!=4||fences!=4||consumes!=4))return 2;
    if((scenario==1||scenario==2)&&(rc!=MemoryStatus::driver_error||pending||submissions!=2||fences!=2||consumes!=1))return 3;
    if(scenario==3&&(rc!=MemoryStatus::driver_error||submissions!=2||consumes!=0))return 4;
    if(scenario==4&&(rc!=MemoryStatus::driver_error||submissions!=2||consumes!=1))return 5;
  }
  if(peer_download_pingpong(staging,peer_pipeline_chunk,[](auto,auto){return MemoryStatus::driver_error;},[]{return MemoryStatus::driver_error;},[](auto){return false;})!=MemoryStatus::unavailable)return 6;
  return 0;
}
