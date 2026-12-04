// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/collective.hpp>
#include <bit>
#include <limits>
namespace rinfabric {
namespace {
bool valid_views(std::span<const TensorView> views)noexcept{
  if(views.empty()||views.size()>collective_rank_limit)return false;
  for(std::size_t i=0;i<views.size();++i){
    const auto& v=views[i];
    if(!v.session||!v.handle||!v.bytes||v.bytes!=views.front().bytes||
       v.bytes>std::numeric_limits<std::uint64_t>::max()-v.offset)return false;
    for(std::size_t j=0;j<i;++j)if(views[j].session==v.session)return false;
  }
  return true;
}
bool overlap(const TensorView& a,const TensorView& b)noexcept{
  return a.session==b.session&&a.handle==b.handle&&
    (a.offset<=b.offset?b.offset-a.offset<a.bytes:a.offset-b.offset<b.bytes);
}
bool identical(const TensorView& a,const TensorView& b)noexcept{
  return a.session==b.session&&a.handle==b.handle&&a.offset==b.offset&&a.bytes==b.bytes;
}
bool paired(std::span<const TensorView> in,std::span<const TensorView> out,bool inplace)noexcept{
  if(!valid_views(in)||!valid_views(out)||in.size()!=out.size())return false;
  for(std::size_t i=0;i<in.size();++i)
    if(in[i].session!=out[i].session||(overlap(in[i],out[i])&&(!inplace||!identical(in[i],out[i]))))return false;
  return true;
}
struct Execution {
  CollectiveResult result{};
  std::size_t ranks;
  TcpDeadline deadline;
  bool begin(CollectivePhase p,std::size_t rank)noexcept{
    result.phase=p;result.failed_rank=rank;
    if(std::chrono::steady_clock::now()>=deadline){
      result.io=IoStatus::timeout;result.status=MemoryStatus::driver_error;return false;
    }
    return true;
  }
  void prefix()noexcept{
    result.common_prefix=*std::min_element(result.written.begin(),result.written.begin()+ranks);
  }
  bool read(const TensorView& v,std::size_t rank,std::uint64_t offset,std::span<std::uint8_t> data){
    if(!begin(CollectivePhase::read,rank))return false;
    auto r=v.session->download_all(v.handle,v.offset+offset,data,deadline);
    result.io=r.io;result.status=r.status;
    if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.completed==data.size())return true;
    if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){result.io=IoStatus::invalid_frame;result.status=MemoryStatus::driver_error;}
    return false;
  }
  bool write(const TensorView& v,std::size_t rank,std::uint64_t offset,std::span<const std::uint8_t> data){
    if(!begin(CollectivePhase::write,rank))return false;
    auto r=v.session->upload_all(v.handle,v.offset+offset,data,deadline);
    result.io=r.io;result.status=r.status;
    if(r.completed>data.size()){result.io=IoStatus::invalid_frame;result.status=MemoryStatus::driver_error;result.write_uncertain=true;return false;}
    result.written[rank]+=r.completed;prefix();
    if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.completed==data.size())return true;
    // Treat the unacknowledged suffix conservatively, even if the status
    // is a definite rejection: the collective is not a transaction.
    result.write_uncertain=true;
    if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){result.io=IoStatus::invalid_frame;result.status=MemoryStatus::driver_error;}
    return false;
  }
  CollectiveResult complete()noexcept{
    prefix();result.io=IoStatus::ok;result.status=MemoryStatus::ok;
    result.phase=CollectivePhase::complete;result.failed_rank=collective_rank_limit;return result;
  }
  CollectiveResult exception()noexcept{
    result.write_uncertain=result.write_uncertain||result.phase==CollectivePhase::write;
    result.io=IoStatus::error;result.status=MemoryStatus::driver_error;return result;
  }
};
static_assert(sizeof(float)==4&&std::numeric_limits<float>::is_iec559);
float load_f32(std::span<const std::uint8_t> b,std::size_t i)noexcept{
  std::uint32_t bits=0;for(unsigned j=0;j<4;++j)bits|=std::uint32_t(b[i+j])<<(8*j);
  return std::bit_cast<float>(bits);
}
void store_f32(std::span<std::uint8_t> b,std::size_t i,float value)noexcept{
  auto bits=std::bit_cast<std::uint32_t>(value);
  for(unsigned j=0;j<4;++j)b[i+j]=static_cast<std::uint8_t>(bits>>(8*j));
}
}
CollectiveResult Collective::broadcast(std::span<const TensorView> ranks,std::size_t root,TcpDeadline d)const{
  if(!chunk_||chunk_>collective_chunk_limit||!valid_views(ranks)||root>=ranks.size())return {};
  Execution exec{{},ranks.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    std::vector<std::uint8_t> buffer(static_cast<std::size_t>(std::min<std::uint64_t>(chunk_,ranks[root].bytes)));
    for(std::uint64_t at=0;at<ranks[root].bytes;){
      const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(),ranks[root].bytes-at));
      auto part=std::span(buffer).first(n);
      if(!exec.read(ranks[root],root,at,part))return exec.result;
      // Root already holds the source bytes; no redundant HtoD.
      exec.result.written[root]+=n;exec.prefix();
      for(std::size_t i=0;i<ranks.size();++i)
        if(i!=root&&!exec.write(ranks[i],i,at,part))return exec.result;
      at+=n;
    }
    return exec.complete();
  }catch(...){return exec.exception();}
}
CollectiveResult Collective::allgather(std::span<const TensorView> in,std::span<const TensorView> out,TcpDeadline d)const{
  if(!chunk_||chunk_>collective_chunk_limit||!paired(in,out,false)||
     in.front().bytes>std::numeric_limits<std::uint64_t>::max()/in.size()||
     out.front().bytes!=in.front().bytes*in.size())return {};
  Execution exec{{},in.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    const auto shard=in.front().bytes;
    std::vector<std::uint8_t> buffer(static_cast<std::size_t>(std::min<std::uint64_t>(chunk_,shard)));
    for(std::size_t root=0;root<in.size();++root)
      for(std::uint64_t at=0;at<shard;){
        auto n=static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(),shard-at));
        auto part=std::span(buffer).first(n);
        if(!exec.read(in[root],root,at,part))return exec.result;
        for(std::size_t i=0;i<out.size();++i)
          if(!exec.write(out[i],i,root*shard+at,part))return exec.result;
        at+=n;
      }
    return exec.complete();
  }catch(...){return exec.exception();}
}
CollectiveResult Collective::allreduce_sum_f32(std::span<const TensorView> in,std::span<const TensorView> out,TcpDeadline d)const{
  if(chunk_<4||chunk_>collective_chunk_limit||!paired(in,out,true)||in.front().bytes!=out.front().bytes||in.front().bytes%4)return {};
  for(std::size_t i=0;i<in.size();++i)if(in[i].offset%4||out[i].offset%4)return {};
  Execution exec{{},in.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    const auto chunk=static_cast<std::size_t>(std::min<std::uint64_t>(chunk_-chunk_%4,in.front().bytes));
    std::vector<std::uint8_t> accumulator(chunk),scratch(chunk);
    for(std::uint64_t at=0;at<in.front().bytes;){
      auto n=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,in.front().bytes-at));
      auto sum=std::span(accumulator).first(n),part=std::span(scratch).first(n);
      if(!exec.read(in[0],0,at,sum))return exec.result;
      // Read every rank's original chunk before any in-place write.
      for(std::size_t i=1;i<in.size();++i){
        if(!exec.read(in[i],i,at,part))return exec.result;
        for(std::size_t j=0;j<n;j+=4)store_f32(sum,j,load_f32(sum,j)+load_f32(part,j));
      }
      for(std::size_t i=0;i<out.size();++i)
        if(!exec.write(out[i],i,at,sum))return exec.result;
      at+=n;
    }
    return exec.complete();
  }catch(...){return exec.exception();}
}
}
