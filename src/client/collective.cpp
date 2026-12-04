// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/collective.hpp>
#include <bit>
#include <limits>
#include <condition_variable>
#include <mutex>
#include <thread>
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
// Reusable workers for one operation, at most three extra threads.
// One active call per session. A wave joins completely before the next
// starts; the owner can migrate between waves, never overlap.
class RankTeam {
  std::mutex mutex_;
  std::condition_variable cv_;
  std::vector<std::thread> workers_;
  std::function<void(std::size_t)> task_;
  std::size_t generation_=0,count_=0,pending_=0;
  bool stop_=false;
  void worker(std::size_t lane)noexcept{
    std::size_t seen=0;
    for(;;){
      std::unique_lock lock(mutex_);
      cv_.wait(lock,[&]{return stop_||generation_!=seen;});
      if(stop_)return;
      seen=generation_;const bool active=lane<count_;
      lock.unlock();
      if(active)task_(lane); // submitted functions are noexcept
      lock.lock();--pending_;cv_.notify_all();
    }
  }
  void stop()noexcept{
    {std::lock_guard lock(mutex_);stop_=true;}
    cv_.notify_all();
    for(auto& t:workers_)if(t.joinable())t.join();
  }
public:
  explicit RankTeam(std::size_t width){
    try{
      workers_.reserve(width-1);
      for(std::size_t i=1;i<width;++i)workers_.emplace_back([this,i]{worker(i);});
    }catch(...){stop();throw;}
  }
  ~RankTeam(){stop();}
  std::size_t width()const noexcept{return workers_.size()+1;}
  template<class F>void run(std::size_t count,F&& fn){
    // Allocate callback before starting any task; no partially admitted
    // wave if allocation fails.
    {std::lock_guard lock(mutex_);task_=std::forward<F>(fn);count_=count;pending_=workers_.size();++generation_;}
    cv_.notify_all();
    if(count)task_(0);
    std::unique_lock lock(mutex_);cv_.wait(lock,[&]{return !pending_;});task_={};
  }
};
bool valid_parallel(std::size_t n)noexcept{return n&&n<=collective_parallel_limit;}
std::uint64_t rank_bit(std::size_t i)noexcept{return std::uint64_t{1}<<i;}
struct Attempt {
  TransferResult transfer{};
  bool started=false;
};
template<class F>Attempt attempt(TcpDeadline d,F&& f)noexcept{
  if(std::chrono::steady_clock::now()>=d)return {{IoStatus::timeout,MemoryStatus::driver_error,0},false};
  try{return {f(),true};}catch(...){return {{IoStatus::error,MemoryStatus::driver_error,0},true};}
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
    if(!begin(CollectivePhase::read,rank)){result.failed_ranks|=rank_bit(rank);return false;}
    auto r=attempt(deadline,[&]{return v.session->download_all(v.handle,v.offset+offset,data,deadline);}).transfer;
    result.io=r.io;result.status=r.status;
    if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.completed==data.size())return true;
    result.failed_ranks|=rank_bit(rank);
    if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){result.io=IoStatus::invalid_frame;result.status=MemoryStatus::driver_error;}
    return false;
  }
  bool finish_wave(std::span<const Attempt> attempts,std::span<const std::size_t> indices,
      std::size_t bytes,bool writing)noexcept{
    bool ok=true;
    for(std::size_t j=0;j<indices.size();++j){
      auto i=indices[j];const auto& a=attempts[j];auto r=a.transfer;
      if(writing&&r.completed<=bytes)result.written[i]+=r.completed;
      if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.completed==bytes)continue;
      if(ok){result.failed_rank=i;result.io=r.io;result.status=r.status;
        if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){result.io=IoStatus::invalid_frame;result.status=MemoryStatus::driver_error;}}
      ok=false;result.failed_ranks|=rank_bit(i);
      if(writing&&a.started){result.write_uncertain=true;result.uncertain_ranks|=rank_bit(i);}
    }
    if(writing)prefix();
    return ok;
  }
  bool fanout(RankTeam& team,std::span<const TensorView> views,std::uint64_t offset,
      std::span<const std::uint8_t> data,std::size_t skip=collective_rank_limit){
    result.phase=CollectivePhase::write;
    std::array<std::size_t,collective_parallel_limit> indices{};
    std::array<Attempt,collective_parallel_limit> attempts{};
    for(std::size_t at=0;at<views.size();){
      std::size_t n=0;
      while(at<views.size()&&n<team.width()){if(at!=skip)indices[n++]=at;++at;}
      if(!n)continue;
      team.run(n,[&](std::size_t j)noexcept{
        const auto& v=views[indices[j]];
        attempts[j]=attempt(deadline,[&]{return v.session->upload_all(v.handle,v.offset+offset,data,deadline);});
      });
      if(!finish_wave(std::span(attempts).first(n),std::span(indices).first(n),data.size(),true))return false;
    }
    return true;
  }
  bool read_wave(RankTeam& team,std::span<const TensorView> views,std::size_t first,std::size_t n,
      std::uint64_t offset,std::span<std::uint8_t> scratch,std::size_t stride,std::size_t bytes){
    result.phase=CollectivePhase::read;
    std::array<std::size_t,collective_parallel_limit> indices{};
    std::array<Attempt,collective_parallel_limit> attempts{};
    for(std::size_t j=0;j<n;++j)indices[j]=first+j;
    team.run(n,[&](std::size_t j)noexcept{
      const auto& v=views[first+j];
      attempts[j]=attempt(deadline,[&]{return v.session->download_all(v.handle,v.offset+offset,scratch.subspan(j*stride,bytes),deadline);});
    });
    return finish_wave(std::span(attempts).first(n),std::span(indices).first(n),bytes,false);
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
  if(!chunk_||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!valid_views(ranks)||root>=ranks.size())return {};
  Execution exec{{},ranks.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    RankTeam team(std::min(parallel_,ranks.size()));
    std::vector<std::uint8_t> buffer(static_cast<std::size_t>(std::min<std::uint64_t>(chunk_,ranks[root].bytes)));
    for(std::uint64_t at=0;at<ranks[root].bytes;){
      const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(),ranks[root].bytes-at));
      auto part=std::span(buffer).first(n);
      if(!exec.read(ranks[root],root,at,part))return exec.result;
      // Root already holds the source bytes; no redundant HtoD.
      exec.result.written[root]+=n;exec.prefix();
      if(!exec.fanout(team,ranks,at,part,root))return exec.result;
      at+=n;
    }
    return exec.complete();
  }catch(...){return exec.exception();}
}
CollectiveResult Collective::allgather(std::span<const TensorView> in,std::span<const TensorView> out,TcpDeadline d)const{
  if(!chunk_||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!paired(in,out,false)||
     in.front().bytes>std::numeric_limits<std::uint64_t>::max()/in.size()||
     out.front().bytes!=in.front().bytes*in.size())return {};
  Execution exec{{},in.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    RankTeam team(std::min(parallel_,in.size()));
    const auto shard=in.front().bytes;
    std::vector<std::uint8_t> buffer(static_cast<std::size_t>(std::min<std::uint64_t>(chunk_,shard)));
    for(std::size_t root=0;root<in.size();++root)
      for(std::uint64_t at=0;at<shard;){
        auto n=static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(),shard-at));
        auto part=std::span(buffer).first(n);
        if(!exec.read(in[root],root,at,part))return exec.result;
        if(!exec.fanout(team,out,root*shard+at,part))return exec.result;
        at+=n;
      }
    return exec.complete();
  }catch(...){return exec.exception();}
}
CollectiveResult Collective::allreduce_sum_f32(std::span<const TensorView> in,std::span<const TensorView> out,TcpDeadline d)const{
  if(chunk_<4||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!paired(in,out,true)||in.front().bytes!=out.front().bytes||in.front().bytes%4)return {};
  for(std::size_t i=0;i<in.size();++i)if(in[i].offset%4||out[i].offset%4)return {};
  Execution exec{{},in.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    const auto chunk=static_cast<std::size_t>(std::min<std::uint64_t>(chunk_-chunk_%4,in.front().bytes));
    RankTeam team(std::min(parallel_,in.size()));
    std::vector<std::uint8_t> accumulator(chunk),scratch(chunk*team.width());
    for(std::uint64_t at=0;at<in.front().bytes;){
      auto n=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,in.front().bytes-at));
      auto sum=std::span(accumulator).first(n);
      // Parallel reads, deterministic reduction order, no in-place
      // writes until every rank's original chunk has arrived.
      for(std::size_t first=0;first<in.size();){
        auto count=std::min(team.width(),in.size()-first);
        if(!exec.read_wave(team,in,first,count,at,scratch,chunk,n))return exec.result;
        for(std::size_t i=0;i<count;++i){
          auto part=std::span(scratch).subspan(i*chunk,n);
          if(first+i==0)std::copy(part.begin(),part.end(),sum.begin());
          else for(std::size_t j=0;j<n;j+=4)store_f32(sum,j,load_f32(sum,j)+load_f32(part,j));
        }
        first+=count;
      }
      if(!exec.fanout(team,out,at,sum))return exec.result;
      at+=n;
    }
    return exec.complete();
  }catch(...){return exec.exception();}
}
GraphGroupResult Collective::run_graphs(std::span<const RankGraph> graphs,TcpDeadline d)const{
  GraphGroupResult result{};
  if(!valid_parallel(parallel_)||graphs.empty()||graphs.size()>collective_rank_limit)return result;
  // Client-side preflight of every rank before any graph is submitted.
  // Remote resource/admission checks are still rank-local.
  for(std::size_t i=0;i<graphs.size();++i){
    const auto& g=graphs[i];auto status=g.session?g.session->validate_graph(g.commands,g.after):MemoryStatus::invalid;
    for(std::size_t j=0;j<i;++j)if(g.session==graphs[j].session)status=MemoryStatus::invalid;
    if(status!=MemoryStatus::ok){
      result.status=status;result.failed_rank=i;result.failed_ranks=rank_bit(i);
      result.ranks[i].status=status;return result;
    }
  }
  try{
    RankTeam team(std::min(parallel_,graphs.size()));
    for(std::size_t first=0;first<graphs.size();){
      const auto count=std::min(team.width(),graphs.size()-first);
      team.run(count,[&](std::size_t j)noexcept{
        const auto i=first+j;auto& out=result.ranks[i];const auto& g=graphs[i];
        if(std::chrono::steady_clock::now()>=d){out.io=IoStatus::timeout;out.status=MemoryStatus::driver_error;return;}
        out.attempted=true;
        try{
          auto reply=g.session->submit_graph(g.commands,g.after,std::span(out.nodes).first(g.commands.size()),d);
          out.io=reply.io;out.status=reply.status;
          if(out.io!=IoStatus::ok||out.status!=MemoryStatus::ok)return;
          out.acknowledged=true;
          // Even a known partial failure is reported with its node
          // results; do not fence unknown/failed graphs automatically.
          for(std::size_t k=0;k<g.commands.size();++k)if(!out.nodes[k].attempted||out.nodes[k].status!=MemoryStatus::ok){
            out.status=out.nodes[k].attempted?out.nodes[k].status:MemoryStatus::driver_error;return;
          }
          std::array<std::uint64_t,copy_graph_limit> streams{};std::size_t used=0;
          for(const auto& cmd:g.commands){
            auto stream=graph_stream(cmd);
            if(std::find(streams.begin(),streams.begin()+used,stream)!=streams.begin()+used)continue;
            streams[used++]=stream;
            auto fence=g.session->stream_sync(stream,d);
            out.io=fence.io;out.status=fence.status;
            if(out.io!=IoStatus::ok||out.status!=MemoryStatus::ok)return;
          }
          out.fenced=true;
        }catch(...){out.io=IoStatus::error;out.status=MemoryStatus::driver_error;}
      });
      for(std::size_t i=first;i<first+count;++i)if(!result.ranks[i].fenced){
        if(!result.failed_ranks){result.failed_rank=i;result.io=result.ranks[i].io;result.status=result.ranks[i].status;}
        result.failed_ranks|=rank_bit(i);
      }
      if(result.failed_ranks)return result;
      first+=count;
    }
    result.status=MemoryStatus::ok;return result;
  }catch(...){result.io=IoStatus::error;result.status=MemoryStatus::driver_error;return result;}
}
CollectiveResult Collective::allreduce_after_graphs(std::span<const RankGraph> graphs,std::span<const TensorView> in,
    std::span<const TensorView> out,GraphGroupResult& graph_result,TcpDeadline d)const{
  graph_result={};
  if(chunk_<4||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!paired(in,out,true)||
     in.front().bytes!=out.front().bytes||in.front().bytes%4||graphs.size()!=in.size())return {};
  for(std::size_t i=0;i<in.size();++i)
    if(in[i].offset%4||out[i].offset%4||graphs[i].session!=in[i].session)return {};
  graph_result=run_graphs(graphs,d);
  if(graph_result.io!=IoStatus::ok||graph_result.status!=MemoryStatus::ok){
    CollectiveResult result{};result.phase=CollectivePhase::graph;result.io=graph_result.io;result.status=graph_result.status;
    result.failed_rank=graph_result.failed_rank;result.failed_ranks=graph_result.failed_ranks;return result;
  }
  return allreduce_sum_f32(in,out,d);
}
}
