// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/collective.hpp>
#include <rinfabric/optimization_policy.hpp>
#include <bit>
#include <limits>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <cmath>
#include <utility>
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
    auto r=attempt(deadline,[&]{return v.session->collective_download_all(v.handle,v.offset+offset,data,deadline);}).transfer;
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
        attempts[j]=attempt(deadline,[&]{return v.session->collective_upload_all(v.handle,v.offset+offset,data,deadline);});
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
      attempts[j]=attempt(deadline,[&]{return v.session->collective_download_all(v.handle,v.offset+offset,scratch.subspan(j*stride,bytes),deadline);});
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
// GPU reduction uses two quota-accounted temporary allocations on rank
// zero. No user output is touched until an entire chunk is reduced.
// A definite unsupported probe or quota refusal before output permits
// the host reference path; never replay after an ambiguous failure.
std::optional<CollectiveResult> gpu_reduce(std::span<const TensorView> in,std::span<const TensorView> out,
    std::size_t chunk,std::size_t parallel,TcpDeadline d){
  auto& root=*in[0].session;
  if(in.size()<2||in[0].bytes<64*1024||!root.supports_reduce_f32()||
     !optimization_enabled("RINFABRIC_COLLECTIVE_GPU_REDUCE"))return {};
  Execution exec{{},in.size(),d};exec.result.phase=CollectivePhase::prepare;exec.result.reduction=ReductionPath::gpu;
  std::uint64_t acc=0,tmp=0;
  auto fail=[&](CollectivePhase phase,std::size_t rank,IoStatus io,MemoryStatus status,bool uncertain=false){
    exec.result.phase=phase;exec.result.failed_rank=rank;exec.result.failed_ranks|=rank_bit(rank);
    exec.result.io=io;exec.result.status=status;
    if(uncertain){exec.result.write_uncertain=true;exec.result.uncertain_ranks|=rank_bit(rank);}
  };
  auto ok=[](const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
  auto cleanup=[&]()noexcept{
    bool clean=true;
    for(auto id:{acc,tmp})if(id){
      try{auto r=root.collective_release(id,d);if(!ok(r))clean=false;}catch(...){clean=false;}
    }
    acc=tmp=0;
    if(!clean&&exec.result.failed_ranks==0)fail(CollectivePhase::cleanup,0,IoStatus::error,MemoryStatus::driver_error);
    return clean;
  };
  try{
    if(std::chrono::steady_clock::now()>=d){fail(CollectivePhase::prepare,0,IoStatus::timeout,MemoryStatus::driver_error);return exec.result;}
    auto probe=root.prepare_reduce_f32(d);
    if(probe.io==IoStatus::ok&&probe.status==MemoryStatus::unavailable)return {};
    if(!ok(probe)){fail(CollectivePhase::prepare,0,probe.io,probe.status);return exec.result;}
    RankTeam team(std::min(parallel,in.size()));
    std::vector<std::uint8_t> scratch(chunk*team.width());
    auto a=root.collective_acquire(chunk,d);
    if(ok(a)&&a.handle)acc=a.handle;
    else{
      if(a.io==IoStatus::ok&&a.status==MemoryStatus::limit)return {};
      fail(CollectivePhase::prepare,0,a.io,ok(a)?MemoryStatus::driver_error:a.status);return exec.result;
    }
    auto b=root.collective_acquire(chunk,d);
    if(ok(b)&&b.handle)tmp=b.handle;
    else{
      const bool fallback=b.io==IoStatus::ok&&b.status==MemoryStatus::limit;
      if(!fallback)fail(CollectivePhase::prepare,0,b.io,ok(b)?MemoryStatus::driver_error:b.status);
      if(cleanup()&&fallback)return {};
      return exec.result;
    }
    bool success=true;
    for(std::uint64_t at=0;at<in[0].bytes&&success;){
      auto n=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,in[0].bytes-at));
      // Rank zero's input stays on GPU. Other ranks are read in bounded
      // parallel waves, then accumulated in fixed rank order.
      auto copy=root.collective_copy(acc,0,in[0].handle,in[0].offset+at,n,d);
      if(!ok(copy)){fail(CollectivePhase::reduce,0,copy.io,copy.status);break;}
      for(std::size_t first=1;first<in.size();){
        auto count=std::min(team.width(),in.size()-first);
        if(!exec.read_wave(team,in,first,count,at,scratch,chunk,n)){success=false;break;}
        for(std::size_t j=0;j<count;++j){
          auto part=std::span(scratch).subspan(j*chunk,n);
          auto upload=root.collective_upload_all(tmp,0,part,d);
          if(upload.io!=IoStatus::ok||upload.status!=MemoryStatus::ok||upload.completed!=n){
            fail(CollectivePhase::reduce,0,upload.io,upload.status==MemoryStatus::ok?MemoryStatus::driver_error:upload.status);success=false;break;
          }
          auto add=root.collective_add_f32(acc,0,tmp,0,n,d);
          if(!ok(add)){fail(CollectivePhase::reduce,0,add.io,add.status);success=false;break;}
        }
        if(!success)break;
        first+=count;
      }
      if(!success)break;
      auto sum=std::span(scratch).first(n);
      if(!exec.read(TensorView{&root,acc,0,n},0,0,sum))break;
      // Keep rank zero output on-device; send the one downloaded result
      // to the other ranks only. No redundant root host upload.
      auto write=root.collective_copy(out[0].handle,out[0].offset+at,acc,0,n,d);
      if(!ok(write)){fail(CollectivePhase::write,0,write.io,write.status,true);break;}
      exec.result.written[0]+=n;exec.prefix();
      if(!exec.fanout(team,out,at,sum,0))break;
      at+=n;
    }
    const bool complete=exec.result.common_prefix==in[0].bytes&&!exec.result.failed_ranks;
    const bool clean=cleanup();
    if(complete&&clean)return exec.complete();
    return exec.result;
  }catch(...){
    fail(exec.result.phase,0,IoStatus::error,MemoryStatus::driver_error,exec.result.phase==CollectivePhase::write);
    cleanup();return exec.result;
  }
}
// All rank RPCs in a phase join before any session is reused. Internal
// scratch traffic does not count as user output publication.
template<class F>bool rank_phase(RankTeam& team,Execution& exec,std::size_t ranks,CollectivePhase phase,F&& fn){
  exec.result.phase=phase;
  for(std::size_t first=0;first<ranks;){
    auto n=std::min(team.width(),ranks-first);
    std::array<Attempt,collective_parallel_limit> results{};
    team.run(n,[&](std::size_t j)noexcept{
      results[j]=attempt(exec.deadline,[&]{return fn(first+j);});
    });
    bool ok=true;
    for(std::size_t j=0;j<n;++j){
      auto i=first+j;const auto& r=results[j].transfer;
      if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)continue;
      if(ok){exec.result.failed_rank=i;exec.result.io=r.io;exec.result.status=r.status;}
      ok=false;exec.result.failed_ranks|=rank_bit(i);
      if(phase==CollectivePhase::write&&results[j].started){
        exec.result.write_uncertain=true;exec.result.uncertain_ranks|=rank_bit(i);
      }
    }
    if(!ok)return false;
    first+=n;
  }
  return true;
}
TransferResult rpc_result(const MemoryReply& r)noexcept{return {r.io,r.status,0};}
// One lazily created compute stream per rank for the whole collective.
// Each rank's lane exclusively owns its slot. Coordinator reads the
// slots only after joining workers. All user-visible outputs remain
// synchronous: finish private work before dependent endpoint use or output publication.
class ReductionStreams {
  struct Slot {std::uint64_t stream=0,submitted=0;bool pending=false,disabled=false;};
  std::array<Slot,collective_rank_limit> slots_{};
  std::span<const TensorView> ranks_;
  TcpDeadline deadline_;
public:
  ReductionStreams(std::span<const TensorView> ranks,TcpDeadline d):ranks_(ranks),deadline_(d){}
  TransferResult submit(std::size_t i,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t n){
    auto& s=slots_[i];auto& remote=*ranks_[i].session;
    if(s.pending)return {IoStatus::error,MemoryStatus::driver_error,0};
    if(!s.disabled&&remote.supports_reduce_f32_async()){
      if(!s.stream){
        auto r=remote.stream_create(deadline_);
        if(r.io!=IoStatus::ok)return rpc_result(r);
        if(r.status==MemoryStatus::ok){
          if(!r.handle)return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
          s.stream=r.handle;
        }else if(r.status==MemoryStatus::unavailable||r.status==MemoryStatus::limit)s.disabled=true;
        else return rpc_result(r);
      }
      if(!s.disabled){
        // Mark pending before the RPC; an exception/lost reply is not
        // evidence that no kernel was launched.
        s.pending=true;
        auto r=remote.reduce_add_f32_async(dst,doff,src,soff,n,s.stream,deadline_);
        if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.handle){++s.submitted;return rpc_result(r);}
        if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
        if(r.io==IoStatus::ok&&(r.status==MemoryStatus::unavailable||r.status==MemoryStatus::limit||r.status==MemoryStatus::invalid))s.pending=false;
        // Only an explicit unsupported rejection permits synchronous
        // fallback. No retry on uncertain work or other refusals.
        if(r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable)s.disabled=true;
        else return rpc_result(r);
      }
    }
    return rpc_result(remote.collective_add_f32(dst,doff,src,soff,n,deadline_));
  }
  TransferResult finish(std::size_t i){
    auto& s=slots_[i];if(!s.pending)return {IoStatus::ok,MemoryStatus::ok,0};
    auto r=ranks_[i].session->stream_sync(s.stream,deadline_);
    if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)s.pending=false;
    return rpc_result(r);
  }
  bool finish_round(RankTeam& team,Execution& exec){
    return rank_phase(team,exec,ranks_.size(),CollectivePhase::reduce,[&](std::size_t i){return finish(i);});
  }
  bool close(std::size_t i)noexcept{
    try{
      auto r=finish(i);if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return false;
      auto& s=slots_[i];if(!s.stream)return true;
      auto closed=ranks_[i].session->stream_destroy(s.stream,deadline_);
      if(closed.io!=IoStatus::ok||closed.status!=MemoryStatus::ok)return false;
      s.stream=0;return true;
    }catch(...){return false;}
  }
  std::uint64_t submitted()const noexcept{
    std::uint64_t total=0;for(const auto& s:slots_)total+=s.submitted;return total;
  }
};
TransferResult exact_transfer(TransferResult r,std::size_t bytes)noexcept{
  if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.completed!=bytes)
    return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
  return r;
}
bool scatter_views(std::span<const TensorView> in,std::span<const TensorView> out)noexcept{
  if(!valid_views(in)||!valid_views(out)||in.size()!=out.size()||out[0].bytes%4||
     out[0].bytes>std::numeric_limits<std::uint64_t>::max()/in.size()||
     in[0].bytes!=out[0].bytes*in.size())return false;
  for(std::size_t i=0;i<in.size();++i){
    if(in[i].session!=out[i].session||in[i].offset%4||out[i].offset%4)return false;
    if(overlap(in[i],out[i])&&
       (out[i].offset!=in[i].offset+i*out[i].bytes||out[i].handle!=in[i].handle))return false;
  }
  return true;
}
bool full_views(std::span<const TensorView> in,std::span<const TensorView> out)noexcept{
  if(!paired(in,out,true)||in[0].bytes!=out[0].bytes||in[0].bytes%4)return false;
  for(std::size_t i=0;i<in.size();++i)if(in[i].offset%4||out[i].offset%4)return false;
  return true;
}
struct DirectTopology {
  std::array<PeerDirectory,collective_rank_limit> nodes{};
  std::array<std::uint64_t,collective_rank_limit> locality{},checked_channels{};
  bool same_group(std::size_t a,std::size_t b)const noexcept{
    return a!=b&&locality[a]&&locality[a]==locality[b]&&linked(a,b)&&
      (locality[a]&peer_bit(nodes[a].id))&&(locality[a]&peer_bit(nodes[b].id));
  }
  std::array<PeerLinkTable,collective_rank_limit> samples{};
  bool linked(std::size_t a,std::size_t b)const noexcept{
    const auto x=nodes[a],y=nodes[b];
    return x.id&&y.id&&x.id!=y.id&&(x.allowed&peer_bit(y.id))&&(y.allowed&peer_bit(x.id));
  }
  bool any()const noexcept{
    for(std::size_t i=0;i<nodes.size();++i)for(std::size_t j=0;j<i;++j)if(linked(i,j))return true;return false;
  }
};
bool discover_direct(std::span<const TensorView> in,DirectTopology& topology,Execution& exec,bool measure=false){
  if(!optimization_enabled("RINFABRIC_COLLECTIVE_PEER"))return true;
  std::uint64_t seen=0;
  for(std::size_t i=0;i<in.size();++i)if(in[i].session->supports_peer_directory()){
    auto r=in[i].session->peer_directory(topology.nodes[i],exec.deadline);
    auto bit=peer_bit(topology.nodes[i].id);
    if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||(bit&seen)){
      exec.result.failed_rank=i;exec.result.failed_ranks=rank_bit(i);exec.result.io=r.io;
      exec.result.status=r.status==MemoryStatus::ok?MemoryStatus::invalid:r.status;return false;
    }
    seen|=bit;
    if(bit&&in[i].session->supports_peer_locality()){
      auto r=in[i].session->peer_locality(topology.locality[i],exec.deadline);
      auto mask=topology.locality[i];
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||(mask&&(!(mask&bit)||(mask&~(bit|topology.nodes[i].allowed))))){
        exec.result.failed_rank=i;exec.result.failed_ranks=rank_bit(i);exec.result.io=r.io;
        exec.result.status=r.status==MemoryStatus::ok?MemoryStatus::invalid:r.status;return false;
      }
    }
    if(measure&&bit&&in[i].session->supports_peer_link_samples()){
      auto r=in[i].session->peer_link_samples(topology.samples[i],exec.deadline);
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){exec.result.failed_rank=i;exec.result.failed_ranks=rank_bit(i);exec.result.io=r.io;exec.result.status=r.status;return false;}
    }
  }
  return true;
}
bool reuse_edge(const TensorView& src,const TensorView& dst,PeerDirectory from,PeerDirectory to)noexcept{
  return from.id&&to.id&&src.session->supports_peer_reuse()&&dst.session->supports_peer_reuse()&&
    optimization_enabled("RINFABRIC_COLLECTIVE_PEER_REUSE");
}
// Probe before the first rendezvous on this directed edge in an
// operation. Both endpoints join before proceeding. There is no GPU
// payload or pending ticket during probe/reset. A control RPC failure
// is not recoverable; only acknowledged channel absence is recoverable.
bool check_channel(RankTeam& team,TensorView src,TensorView dst,PeerDirectory from,PeerDirectory to,
                   Execution& exec,std::size_t source_rank,std::size_t destination_rank){
  if(!src.session->supports_peer_recovery()||!dst.session->supports_peer_recovery()||
     !optimization_enabled("RINFABRIC_COLLECTIVE_PEER_RECOVERY"))return true;
  std::array<Attempt,2> probes{};
  team.run(2,[&](std::size_t i)noexcept{
    probes[i]=attempt(exec.deadline,[&]{return rpc_result(i?src.session->peer_channel_probe(to.id,true,exec.deadline):
      dst.session->peer_channel_probe(from.id,false,exec.deadline));});
  });
  ++exec.result.peer_channel_probes;
  auto fail=[&](std::size_t rank,IoStatus io,MemoryStatus status){
    if(!exec.result.failed_ranks){exec.result.failed_rank=rank;exec.result.io=io;exec.result.status=status;}
    exec.result.failed_ranks|=rank_bit(rank);
  };
  bool good=true;
  for(std::size_t i=0;i<2;++i){
    const auto& p=probes[i].transfer;
    if(p.io!=IoStatus::ok||(p.status!=MemoryStatus::ok&&p.status!=MemoryStatus::unavailable)){
      fail(i?source_rank:destination_rank,p.io,p.status);good=false;
    }
  }
  if(!good)return false;
  if(probes[0].transfer.status==MemoryStatus::ok&&probes[1].transfer.status==MemoryStatus::ok)return true;
  // At least one end has no usable channel. Confirm both caches empty
  // before a fresh rendezvous; leave unrelated channels intact.
  for(std::size_t i=0;i<2;++i){
    auto p=attempt(exec.deadline,[&]{return rpc_result(i?src.session->peer_channel_reset(to.id,true,exec.deadline):
      dst.session->peer_channel_reset(from.id,false,exec.deadline));}).transfer;
    if(p.io!=IoStatus::ok||p.status!=MemoryStatus::ok){fail(i?source_rank:destination_rank,p.io,p.status);good=false;}
  }
  if(good)++exec.result.peer_channel_resets;
  return good;
}
struct DirectEdge {std::size_t source=0,destination=0;TensorView src{},dst{};};
// Each wave is a matching over control sessions. Two lanes per edge;
// public edges prepare as a group, private edges admit per pair.
// All in-flight results join before advancing the wave.
// Multi-chunk edges retain their matching until completed.
// Optional receiver continuation runs only after the entire edge has
// been acknowledged by the receiver, in that receiver's exclusive lane.
// It touches private collective scratch only; a sender failure still
// prevents publication. Join every lane before reporting any error.
using EdgeContinuation=std::function<TransferResult(const DirectEdge&)>;
using EdgeReceive=std::function<TransferResult(const DirectEdge&)>;
using EdgeReady=std::function<TransferResult(std::size_t)>;
bool direct_edges(RankTeam& team,std::span<const DirectEdge> edges,DirectTopology& topology,Execution& exec,
                  const EdgeContinuation& complete_receive={},const EdgeReceive& receive={},const EdgeReady& ready={}){
  constexpr auto max_edges=collective_parallel_limit/2;
  std::uint64_t done=0;
  const auto all=edges.size()==64?~std::uint64_t{0}:(std::uint64_t{1}<<edges.size())-1;
  auto fail=[&](std::size_t rank,IoStatus io,MemoryStatus status){
    if(!exec.result.failed_ranks){exec.result.failed_rank=rank;exec.result.io=io;exec.result.status=status;}
    exec.result.failed_ranks|=rank_bit(rank);
  };
  while(done!=all){
    std::array<std::size_t,max_edges> selected{};
    std::array<std::uint64_t,max_edges> offset{};
    std::size_t count=0;std::uint64_t occupied=0;
    for(std::size_t k=0;k<edges.size()&&count<team.width()/2;++k){
      if(done&rank_bit(k))continue;
      const auto& e=edges[k];auto endpoints=rank_bit(e.source)|rank_bit(e.destination);
      if(occupied&endpoints)continue;
      occupied|=endpoints;selected[count++]=k;
    }
    if(!count){fail(0,IoStatus::error,MemoryStatus::driver_error);return false;}
    // Channel recovery remains a joined preflight: it uses the
    // coordinator's RankTeam and cannot be nested in endpoint lanes.
    // Otherwise private-scratch edges can admit independently.
    bool channel_preflight=false;
    for(std::size_t j=0;j<count;++j){
      const auto& e=edges[selected[j]];
      const auto bit=rank_bit(e.destination);
      channel_preflight=channel_preflight||
        (!(topology.checked_channels[e.source]&bit)&&!topology.same_group(e.source,e.destination)&&
         reuse_edge(e.src,e.dst,topology.nodes[e.source],topology.nodes[e.destination]));
    }
    if(ready&&channel_preflight){
      std::array<Attempt,max_edges*2> readiness{};
      team.run(count*2,[&](std::size_t lane)noexcept{
        const auto& e=edges[selected[lane/2]];
        readiness[lane]=attempt(exec.deadline,[&]{return ready(lane%2?e.source:e.destination);});
      });
      bool all_ready=true;
      for(std::size_t lane=0;lane<count*2;++lane){
        const auto& r=readiness[lane].transfer;
        if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)continue;
        const auto& e=edges[selected[lane/2]];
        fail(lane%2?e.source:e.destination,r.io,r.status);all_ready=false;
      }
      if(!all_ready)return false;
    }
    for(std::size_t j=0;j<count;++j){
      const auto& e=edges[selected[j]];
      auto bit=rank_bit(e.destination);
      if(!(topology.checked_channels[e.source]&bit)&&!topology.same_group(e.source,e.destination)&&
         reuse_edge(e.src,e.dst,topology.nodes[e.source],topology.nodes[e.destination])){
        if(!check_channel(team,e.src,e.dst,topology.nodes[e.source],topology.nodes[e.destination],exec,e.source,e.destination))return false;
        topology.checked_channels[e.source]|=bit;
      }
    }
    for(;;){
      std::array<PeerTicket,max_edges> tickets{};
      std::array<std::uint64_t,max_edges> sizes{};
      std::array<bool,max_edges> reuse{},prepared{};
      std::array<Attempt,max_edges*2> results{};
      std::array<Attempt,max_edges> continuations{},preparations{};
      std::array<Attempt,max_edges*2> readiness{};
      // Two endpoint lanes share only this per-edge admission gate.
      // No task is detached and all state outlives the joined wave.
      struct AdmissionGate {
        std::mutex mutex;
        std::condition_variable cv;
        unsigned arrived=0;
        bool prepared=false,decided=false;
      };
      std::array<AdmissionGate,max_edges> gates{};
      const bool private_admission=static_cast<bool>(ready);
      bool any=false;
      for(std::size_t j=0;j<count;++j){
        const auto& e=edges[selected[j]];
        sizes[j]=std::min<std::uint64_t>(peer_transfer_limit,e.src.bytes-offset[j]);
        if(sizes[j]){any=true;reuse[j]=reuse_edge(e.src,e.dst,topology.nodes[e.source],topology.nodes[e.destination]);}
      }
      if(!any)break;
      auto cancel=[&]()noexcept{
        for(std::size_t j=0;j<count;++j)if(prepared[j]){
          try{edges[selected[j]].dst.session->peer_cancel(exec.deadline);}catch(...){}
        }
      };
      try{
        auto prepare=[&](std::size_t j){
          const auto& e=edges[selected[j]];
          return rpc_result(e.dst.session->peer_prepare(e.dst.handle,e.dst.offset+offset[j],sizes[j],tickets[j],exec.deadline,topology.nodes[e.source].id,reuse[j],e.src.session->supports_peer_ipc_consent(),e.src.session->supports_peer_rdma(),e.src.session->supports_peer_rdma_reuse(),e.src.session->supports_peer_gdr(),e.src.session->supports_peer_gdr_reuse(),e.src.session->supports_peer_gdr_aead(),e.src.session->supports_peer_rdma_fragments()));
        };
        auto good=[](const TransferResult& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;};
        // Public-output edges retain the original all-prepare-before-
        // payload boundary. Only callers with private scratch and an
        // explicit readiness callback may use independent admission.
        if(!private_admission)for(std::size_t j=0;j<count;++j)if(sizes[j]){
          const auto& e=edges[selected[j]];
          auto prep=prepare(j);
          if(!good(prep)){fail(e.destination,prep.io,prep.status);cancel();return false;}
          prepared[j]=true;
        }
        team.run(count*2,[&](std::size_t lane)noexcept{
          auto j=lane/2;if(!sizes[j])return;
          const auto& e=edges[selected[j]];
          if(private_admission){
            const bool sender=lane%2;
            auto& gate=gates[j];
            readiness[lane]=!channel_preflight&&!offset[j]
              ?attempt(exec.deadline,[&]{return ready(sender?e.source:e.destination);})
              :Attempt{{IoStatus::ok,MemoryStatus::ok,0},false};
            std::unique_lock lock(gate.mutex);
            ++gate.arrived;gate.cv.notify_all();
            if(sender){
              // Source never submits before the destination positively
              // acknowledges its ticket and both dependencies pass.
              gate.cv.wait(lock,[&]{return gate.decided;});
              if(!gate.prepared)return;
            }else{
              gate.cv.wait(lock,[&]{return gate.arrived==2;});
              const bool endpoints=good(readiness[2*j].transfer)&&good(readiness[2*j+1].transfer);
              lock.unlock();
              if(endpoints){
                preparations[j]=attempt(exec.deadline,[&]{return prepare(j);});
                prepared[j]=good(preparations[j].transfer);
              }
              lock.lock();
              gate.prepared=prepared[j];gate.decided=true;gate.cv.notify_all();
              if(!gate.prepared)return;
            }
            lock.unlock();
          }
          results[lane]=attempt(exec.deadline,[&]{
            if(!(lane%2)&&receive)return receive(e);
            return rpc_result(lane%2?
              e.src.session->peer_send(e.src.handle,e.src.offset+offset[j],sizes[j],tickets[j],exec.deadline,topology.nodes[e.destination].id,reuse[j]):
              e.dst.session->peer_receive(exec.deadline));
          });
          // No global receive barrier: a completed receiver can reduce
          // while another disjoint pair is still transferring. The
          // sender remains independent; neither lane borrows its session.
          if(!(lane%2)&&complete_receive&&offset[j]+sizes[j]==e.src.bytes&&
             results[lane].transfer.io==IoStatus::ok&&results[lane].transfer.status==MemoryStatus::ok){
            continuations[j]=attempt(exec.deadline,[&]{return complete_receive(e);});
          }
        });
      }catch(...){cancel();throw;}
      bool ok=true;
      for(std::size_t j=0;j<count;++j)if(sizes[j]){
        const auto& e=edges[selected[j]];
        if(private_admission){
          bool endpoints=true;
          for(std::size_t lane=0;lane<2;++lane){
            const auto& r=readiness[2*j+lane].transfer;
            if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)continue;
            fail(lane?e.source:e.destination,r.io,r.status);endpoints=false;ok=false;
          }
          if(!endpoints)continue;
          const auto& prep=preparations[j].transfer;
          if(prep.io!=IoStatus::ok||prep.status!=MemoryStatus::ok){
            fail(e.destination,prep.io,prep.status);ok=false;continue;
          }
        }
        if(results[2*j].started)prepared[j]=false;
        bool edge_ok=true;
        for(std::size_t lane=0;lane<2;++lane){
          const auto& r=results[2*j+lane].transfer;
          if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){fail(lane?e.source:e.destination,r.io,r.status);edge_ok=false;ok=false;}
        }
        if(edge_ok){exec.result.direct_bytes+=sizes[j];offset[j]+=sizes[j];}
        if(complete_receive&&results[2*j].transfer.io==IoStatus::ok&&results[2*j].transfer.status==MemoryStatus::ok&&
           offset[j]+(edge_ok?0:sizes[j])==e.src.bytes){
          const auto& post=continuations[j].transfer;
          if(continuations[j].started)++exec.result.pipelined_reductions;
          if(post.io!=IoStatus::ok||post.status!=MemoryStatus::ok){fail(e.destination,post.io,post.status);ok=false;}
        }
      }
      cancel();
      if(!ok)return false;
    }
    for(std::size_t j=0;j<count;++j)done|=rank_bit(selected[j]);
  }
  return true;
}
// A breadth-first distribution schedule with disjoint edges per wave.
// If no reached rank links to the remaining component, seed exactly
// one new rank via the original root's host relay. Never replay a wave.
struct DistributionStep {
  std::array<std::size_t,collective_rank_limit> source{},destination{};
  std::size_t count=0;
  bool relay=false;
};
struct DistributionPlan {
  std::array<DistributionStep,collective_rank_limit-1> steps{};
  std::size_t count=0;
};
DistributionPlan plan_distribution(const DirectTopology& topology,std::size_t ranks,std::size_t root)noexcept{
  DistributionPlan plan{};
  const auto all=ranks==64?~std::uint64_t{0}:(std::uint64_t{1}<<ranks)-1;
  auto reached=rank_bit(root);
  while(reached!=all){
    auto& wave=plan.steps[plan.count++];
    std::uint64_t occupied=0,new_ranks=0;
    // Prefer local links, then other authenticated direct links.
    for(bool local:{true,false})
      for(std::size_t i=0;i<ranks;++i)if((reached&rank_bit(i))&&!(occupied&rank_bit(i)))
        for(std::size_t j=0;j<ranks;++j)if(!((reached|occupied)&rank_bit(j))&&topology.linked(i,j)&&
            (!local||topology.same_group(i,j))){
          wave.source[wave.count]=i;wave.destination[wave.count++]=j;
          occupied|=rank_bit(i)|rank_bit(j);new_ranks|=rank_bit(j);break;
        }
    if(!wave.count){
      for(std::size_t j=0;j<ranks;++j)if(!(reached&rank_bit(j))){
        wave.source[0]=root;wave.destination[0]=j;wave.count=1;wave.relay=true;new_ranks=rank_bit(j);break;
      }
    }
    reached|=new_ranks;
  }
  return plan;
}
// Views contain the target chunk's logical shard on each rank. Root
// bytes have already been acknowledged (or are the original broadcast
// source). Advance prefix only for positively joined waves. Failed
// direct waves conservatively mark every destination uncertain.
bool distribute_tile(RankTeam& team,const DistributionPlan& plan,std::span<const TensorView> views,
    std::size_t root,std::uint64_t at,std::size_t bytes,std::span<std::uint8_t> host,
    DirectTopology& topology,Execution& exec){
  bool host_ready=false;
  for(std::size_t w=0;w<plan.count;++w){
    const auto& wave=plan.steps[w];
    if(wave.relay){
      auto i=wave.destination[0];
      auto part=host.first(bytes);
      if(!host_ready){if(!exec.read(views[root],root,at,part))return false;host_ready=true;}
      exec.result.phase=CollectivePhase::write;
      std::array indices{i};
      std::array attempts{attempt(exec.deadline,[&]{return views[i].session->collective_upload_all(views[i].handle,views[i].offset+at,part,exec.deadline);})};
      if(!exec.finish_wave(attempts,indices,bytes,true))return false;
      continue;
    }
    std::array<DirectEdge,collective_rank_limit> edges{};
    std::uint64_t destinations=0;
    for(std::size_t j=0;j<wave.count;++j){
      auto from=wave.source[j],to=wave.destination[j];
      auto src=views[from],dst=views[to];src.offset+=at;dst.offset+=at;src.bytes=dst.bytes=bytes;
      edges[j]={from,to,src,dst};destinations|=rank_bit(to);
    }
    exec.result.phase=CollectivePhase::write;
    if(!direct_edges(team,std::span(edges).first(wave.count),topology,exec)){
      exec.result.write_uncertain=true;exec.result.uncertain_ranks|=destinations;return false;
    }
    for(std::size_t j=0;j<wave.count;++j)exec.result.written[wave.destination[j]]+=bytes;
    exec.prefix();
  }
  return true;
}
// Disjoint pair rounds: local reductions first, then group leaders.
// Reverse the same rounds for distribution. All rank indices are original
// view indices. Only mutually confirmed clique members may share a group.
struct TreeStep {std::size_t parent=0,child=0,round=0;};
struct TreeSchedule {
  std::array<TreeStep,collective_rank_limit-1> steps{};
  std::size_t count=0,rounds=0,groups=0,intergroup=0;
  bool hierarchical=false;
};
TreeSchedule make_tree_schedule(std::size_t n,const std::array<std::size_t,collective_rank_limit>& order,const DirectTopology* topology)noexcept{
  TreeSchedule result{};
  if(!n||n>collective_rank_limit)return result;
  std::array<std::array<std::size_t,collective_rank_limit>,collective_rank_limit> groups{};
  std::array<std::size_t,collective_rank_limit> sizes{},leaders{};
  for(std::size_t pos=0;pos<n;++pos){
    auto rank=order[pos];std::size_t group=0;
    for(;group<result.groups;++group){
      bool same=topology!=nullptr;
      for(std::size_t j=0;same&&j<sizes[group];++j)same=topology->same_group(rank,groups[group][j]);
      if(same)break;
    }
    if(group==result.groups)++result.groups;
    groups[group][sizes[group]++]=rank;
  }
  result.hierarchical=result.groups>1&&result.groups<n;
  if(!result.hierarchical){
    for(std::size_t stride=1;stride<n;stride*=2,++result.rounds)
      for(std::size_t j=0;j+stride<n;j+=2*stride)result.steps[result.count++]={order[j],order[j+stride],result.rounds};
    result.intergroup=result.groups==1?0:result.count;
    return result;
  }
  // Prefer a group member with reciprocal direct reachability to the
  // most other groups. Count groups, not individual GPU connections.
  // Preserve observed-cost order as tie breaker.
  for(std::size_t g=0;g<result.groups;++g){
    auto reach=[&](std::size_t rank){
      std::size_t count=0;
      for(std::size_t other=0;other<result.groups;++other)if(other!=g){
        for(std::size_t j=0;j<sizes[other];++j)if(topology->linked(rank,groups[other][j])){++count;break;}
      }
      return count;
    };
    std::size_t best=0;
    for(std::size_t j=1;j<sizes[g];++j)if(reach(groups[g][j])>reach(groups[g][best]))best=j;
    std::swap(groups[g][0],groups[g][best]);
  }
  for(std::size_t stride=1;stride<n;stride*=2){
    const auto before=result.count;
    for(std::size_t g=0;g<result.groups;++g)
      for(std::size_t j=0;j+stride<sizes[g];j+=2*stride)result.steps[result.count++]={groups[g][j],groups[g][j+stride],result.rounds};
    if(result.count!=before)++result.rounds;
  }
  for(std::size_t g=0;g<result.groups;++g)leaders[g]=groups[g][0];
  for(std::size_t stride=1;stride<result.groups;stride*=2,++result.rounds)
    for(std::size_t j=0;j+stride<result.groups;j+=2*stride){
      result.steps[result.count++]={leaders[j],leaders[j+stride],result.rounds};++result.intergroup;
    }
  return result;
}
inline constexpr std::size_t ring_host_budget=8*1024*1024;
// Metrics include framing, GPU work and transport. Use them only as
// coarse service-cost hints, never as measured peer-to-peer bandwidth.
CollectivePlan plan_reduction(std::span<const TensorView> in,std::size_t chunk,std::size_t parallel,const DirectTopology* topology=nullptr)noexcept{
  CollectivePlan p{};
  if(!valid_views(in)||chunk<4||chunk>collective_chunk_limit||!valid_parallel(parallel))return p;
  p.ranks=in.size();
  const auto n=in.size(),width=std::min(parallel,n);
  double service=0,slowest=0;
  bool all_gpu=true;
  for(std::size_t i=0;i<n;++i){
    p.tree_order[i]=p.ring_order[i]=i;
    auto m=in[i].session->metrics();
    auto& link=p.links[i];
    if(m.requests>=8&&m.total_ns&&m.io_errors==0){
      link.samples=m.requests;
      link.service_ns=std::clamp(static_cast<double>(m.total_ns)/m.requests,1000.0,1000000000.0);
      const double bytes=static_cast<double>(m.tx_bytes)+static_cast<double>(m.rx_bytes);
      if(bytes>=64*1024)link.bytes_per_ns=std::clamp(bytes/m.total_ns,0.000125,25.0);
    }
    service=std::max(service,link.service_ns);
    slowest=std::max(slowest,1.0/link.bytes_per_ns);
    all_gpu=all_gpu&&in[i].session->supports_reduce_f32();
  }
  auto score=[&](std::size_t i){const auto& l=p.links[i];return l.service_ns+static_cast<double>(std::min<std::uint64_t>(chunk,in[0].bytes))/l.bytes_per_ns;};
  // Stable insertion sort, no allocation in noexcept planner. Fast
  // sessions become internal nodes; rank identity and output stay fixed.
  for(std::size_t i=1;i<n;++i){
    auto v=p.tree_order[i];std::size_t j=i;
    while(j&&score(v)<score(p.tree_order[j-1])){p.tree_order[j]=p.tree_order[j-1];--j;}
    p.tree_order[j]=v;
  }
  for(std::size_t stride=1;stride<n;stride*=2)++p.levels;
  if(n>=2&&in[0].bytes>=64*1024&&in[0].session->supports_reduce_f32())p.preferred=ReductionPath::gpu;
  if(n<3||!all_gpu||in[0].bytes<64*1024)return p;
  const double bytes=static_cast<double>(in[0].bytes);
  const auto tile=std::min(chunk,(ring_host_budget/n)/4*4);
  const double tree_tiles=std::ceil(bytes/tile),ring_tiles=std::ceil(bytes/(tile*n));
  // Estimate a critical path in host-relayed RPC phases. Tree moves full
  // tiles per edge but fewer rounds; ring rotates smaller shards. Wave
  // counts approximate concurrency and do not model physical topology.
  double tree_waves=0;
  for(std::size_t stride=1;stride<n;stride*=2){
    const auto pairs=(n+stride-1)/(2*stride);
    tree_waves+=std::ceil(static_cast<double>(pairs)/width);
  }
  const double ring_waves=std::ceil(static_cast<double>(n)/width);
  p.tree_estimated_ns=tree_tiles*tree_waves*7*service+4*bytes*tree_waves*slowest;
  p.ring_estimated_ns=ring_tiles*ring_waves*(n-1)*7*service+
      4*bytes*ring_waves*(n-1)/n*slowest;
  if(topology&&topology->any()){
    auto edge_cost=[&](std::size_t from,std::size_t to,double bytes){
      const auto& a=p.links[from];const auto& b=p.links[to];
      const double relay=a.service_ns+b.service_ns+bytes*(1/a.bytes_per_ns+1/b.bytes_per_ns);
      if(!topology->linked(from,to))return relay;
      const auto& s=topology->samples[from][topology->nodes[to].id-1];
      if(s.samples>=2&&s.bytes>=4096&&s.payload_ns){
        const auto latency=std::clamp(double(s.admission_ns)/s.samples,1000.0,1e10);
        const auto rate=std::clamp(double(s.bytes)/s.payload_ns,0.000125,25.0);
        return latency+bytes/rate+a.service_ns+b.service_ns;
      }
      // Unknown direct costs are not assumed to have zero latency.
      return relay+std::max(a.service_ns,b.service_ns);
    };
    for(std::size_t i=0;i<n;++i)for(std::size_t j=0;j<n;++j)if(topology->linked(i,j)){
      const auto& s=topology->samples[i][topology->nodes[j].id-1];if(s.samples>=2&&s.bytes>=4096)++p.measured_edges;
    }
    // Keep the fastest root; greedily assign remaining positions to
    // minimize bidirectional parent cost. Rank/shard identity is unchanged.
    for(std::size_t i=1;i<n;++i){
      const auto parent=p.tree_order[i-(i&(~i+1))];std::size_t best=i;
      auto cost=[&](std::size_t j){auto child=p.tree_order[j];return edge_cost(child,parent,tile)+edge_cost(parent,child,tile);};
      for(std::size_t j=i+1;j<n;++j)if(cost(j)<cost(best))best=j;
      std::swap(p.tree_order[i],p.tree_order[best]);
    }
    double tree=0,ring=0;
    // Conservative serial per-level sums: matching-wave concurrency is
    // not treated as a guaranteed speedup on shared NICs.
    auto schedule=make_tree_schedule(n,p.tree_order,topology);
    p.local_groups=schedule.groups;p.intergroup_tree_edges=schedule.intergroup;p.hierarchical=schedule.hierarchical;p.levels=schedule.rounds;
    for(std::size_t i=0;i<schedule.count;++i){
      auto a=schedule.steps[i].parent,b=schedule.steps[i].child;
      tree+=edge_cost(a,b,tile)+edge_cost(b,a,tile)+3*service;
      if(topology->linked(a,b))++p.tree_direct_edges;
    }
    // Optimize the directed cycle without changing logical rank IDs.
    // Fixed rank zero; nearest-neighbor candidate, then bounded swaps.
    // Never replace original order with a more expensive estimated cycle.
    auto cycle_cost=[&](const auto& order){
      double cost=0;for(std::size_t i=0;i<n;++i)cost+=edge_cost(order[i],order[(i+1)%n],tile);
      return cost;
    };
    auto candidate=p.ring_order;
    for(std::size_t i=1;i<n;++i){
      std::size_t best=i;
      for(std::size_t j=i+1;j<n;++j)
        if(edge_cost(candidate[i-1],candidate[j],tile)<edge_cost(candidate[i-1],candidate[best],tile))best=j;
      std::swap(candidate[i],candidate[best]);
    }
    p.ring_original_edge_ns=cycle_cost(p.ring_order);
    auto cost=cycle_cost(candidate);
    if(cost<p.ring_original_edge_ns)p.ring_order=candidate;
    cost=cycle_cost(p.ring_order);
    for(unsigned pass=0;pass<2;++pass){
      bool changed=false;
      for(std::size_t i=1;i<n;++i)for(std::size_t j=i+1;j<n;++j){
        std::swap(p.ring_order[i],p.ring_order[j]);auto next=cycle_cost(p.ring_order);
        if(next<cost){cost=next;changed=true;}else std::swap(p.ring_order[i],p.ring_order[j]);
      }
      if(!changed)break;
    }
    p.ring_selected_edge_ns=cost;
    for(std::size_t i=0;i<n;++i){
      auto from=p.ring_order[i],to=p.ring_order[(i+1)%n];ring+=2*edge_cost(from,to,tile)+3*service;
      if(topology->linked(from,to))++p.ring_direct_edges;
    }
    p.tree_estimated_ns=tree*tree_tiles;
    p.ring_estimated_ns=ring*ring_tiles*(n-1);
  }
  if(!p.hierarchical&&in[0].bytes>=256*1024&&p.ring_estimated_ns<=p.tree_estimated_ns)p.preferred=ReductionPath::ring;
  else p.preferred=ReductionPath::tree;
  return p;
}
// One optional private next-stripe accumulator per participating rank.
// Rank lanes exclusively own their slots; only coordinator allocates and
// tears them down after workers join. Never retry an uncertain peer start.
class PeerPrefetch {
  struct Slot {
    std::uint64_t buffer=0,peer_stream=0,event=0,copy_stream=0,submitted=0,prepared=0,offset=0;
    bool enabled=false,unsafe=false;
  };
  std::array<Slot,collective_rank_limit> slots_{};
  std::span<const TensorView> ranks_;
  TcpDeadline deadline_;
  static bool good(const MemoryReply& r){return r.io==IoStatus::ok&&r.status==MemoryStatus::ok;}
public:
  PeerPrefetch(std::span<const TensorView> ranks,TcpDeadline d):ranks_(ranks),deadline_(d){}
  bool reserve(std::size_t i,std::size_t bytes,Execution& exec){
    auto& p=slots_[i];auto& remote=*ranks_[i].session;
    if(!remote.supports_peer_side_work())return true;
    auto acquire=[&](MemoryReply r,std::uint64_t& h){
      if(good(r)&&r.handle){h=r.handle;return true;}
      if(r.io==IoStatus::ok&&(r.status==MemoryStatus::limit||r.status==MemoryStatus::unavailable))return false;
      exec.result.failed_rank=i;exec.result.failed_ranks|=rank_bit(i);exec.result.io=r.io;
      exec.result.status=r.status==MemoryStatus::ok?MemoryStatus::driver_error:r.status;return false;
    };
    p.enabled=acquire(remote.collective_acquire(bytes,deadline_),p.buffer)&&acquire(remote.stream_create(deadline_),p.peer_stream)&&
      acquire(remote.event_create(deadline_),p.event)&&acquire(remote.stream_create(deadline_),p.copy_stream);
    // Do not hold a partially reserved optional slot for the operation.
    if(!p.enabled&&!exec.result.failed_ranks&&!close(i)){
      exec.result.failed_rank=i;exec.result.failed_ranks|=rank_bit(i);exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;
    }
    return !exec.result.failed_ranks;
  }
  TransferResult receive(std::size_t i,std::uint64_t offset,std::uint64_t bytes){
    auto& p=slots_[i];auto& remote=*ranks_[i].session;
    if(!p.enabled||p.prepared||!bytes)return rpc_result(remote.peer_receive(deadline_));
    p.unsafe=true; // set before any possibly submitted RPC
    auto start=remote.peer_receive_ordered(p.peer_stream,p.event,deadline_);
    if(!good(start)||!start.handle){
      if(good(start))return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
      return rpc_result(start);
    }
    p.offset=offset;
    while(p.prepared<bytes){
      auto off=p.prepared,n=std::min<std::uint64_t>(peer_transfer_limit,bytes-off);
      auto side=remote.peer_side_work(start.handle,MemoryOp::copy_async,p.buffer,off,ranks_[i].handle,ranks_[i].offset+offset+off,n,p.copy_stream,deadline_);
      if(good(side)&&side.handle){p.prepared+=n;++p.submitted;continue;}
      if(side.io==IoStatus::ok&&(side.status==MemoryStatus::limit||side.status==MemoryStatus::unavailable||side.status==MemoryStatus::invalid))break;
      return {side.io==IoStatus::ok?IoStatus::error:side.io,MemoryStatus::driver_error,0};
    }
    for(;;){
      auto done=remote.peer_completion(start.handle,deadline_);
      if(done.io!=IoStatus::ok||done.status!=MemoryStatus::not_ready){
        if(good(done))p.unsafe=false;
        return rpc_result(done);
      }
      if(std::chrono::steady_clock::now()>=deadline_)return {IoStatus::timeout,MemoryStatus::driver_error,0};
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
  TransferResult initialize(std::size_t i,std::uint64_t& acc,std::uint64_t offset,std::uint64_t bytes){
    auto& p=slots_[i];auto& remote=*ranks_[i].session;
    if(p.unsafe)return {IoStatus::error,MemoryStatus::driver_error,0};
    if(p.prepared){
      if(p.offset!=offset||p.prepared>bytes)return {IoStatus::invalid_frame,MemoryStatus::driver_error,0};
      auto r=remote.stream_sync(p.copy_stream,deadline_);if(!good(r))return rpc_result(r);
      auto prepared=std::exchange(p.prepared,0);
      if(prepared<bytes){
        r=remote.collective_copy(p.buffer,prepared,ranks_[i].handle,ranks_[i].offset+offset+prepared,bytes-prepared,deadline_);
        if(!good(r))return rpc_result(r);
      }
      std::swap(acc,p.buffer);
      return {IoStatus::ok,MemoryStatus::ok,0};
    }
    if(!bytes)return {IoStatus::ok,MemoryStatus::ok,0};
    return rpc_result(remote.collective_copy(acc,0,ranks_[i].handle,ranks_[i].offset+offset,bytes,deadline_));
  }
  bool safe(std::size_t i)const noexcept{return !slots_[i].unsafe;}
  std::uint64_t submitted()const noexcept{std::uint64_t n=0;for(const auto& p:slots_)n+=p.submitted;return n;}
  bool close(std::size_t i)noexcept{
    auto& p=slots_[i];auto& remote=*ranks_[i].session;
    if(p.unsafe)return false;
    try{
      if(p.prepared){if(!good(remote.stream_sync(p.copy_stream,deadline_)))return false;p.prepared=0;}
      if(p.event){if(!good(remote.event_destroy(p.event,deadline_)))return false;p.event=0;}
      for(auto* h:{&p.peer_stream,&p.copy_stream})if(*h){if(!good(remote.stream_destroy(*h,deadline_)))return false;*h=0;}
      if(p.buffer){if(!good(remote.collective_release(p.buffer,deadline_)))return false;p.buffer=0;}
      p.enabled=false;return true;
    }catch(...){return false;}
  }
};
// Each rank owns its allocation namespace. Reserve scratch concurrently
// in bounded rank waves, then inspect every result before deciding whether
// a quota refusal permits fallback. Successful siblings remain tracked.
enum class ScratchAdmission {ready,quota,failure};
ScratchAdmission reserve_reduction_scratch(RankTeam& team,Execution& exec,std::span<const TensorView> in,
    std::size_t bytes,std::span<const bool> second,std::array<std::uint64_t,collective_rank_limit>& acc,
    std::array<std::uint64_t,collective_rank_limit>& tmp){
  for(std::size_t at=0;at<in.size();at+=team.width()){
    const auto count=std::min(team.width(),in.size()-at);
    std::array<TransferResult,collective_parallel_limit> results{};
    team.run(count,[&](std::size_t lane)noexcept{
      const auto i=at+lane;
      results[lane]=attempt(exec.deadline,[&]()->TransferResult{
        for(auto* slot:{&acc[i],&tmp[i]}){
          if(slot==&tmp[i]&&!second[i])continue;
          if(std::chrono::steady_clock::now()>=exec.deadline)return {IoStatus::timeout,MemoryStatus::driver_error,0};
          auto r=in[i].session->collective_acquire(bytes,exec.deadline);
          if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok&&r.handle){*slot=r.handle;continue;}
          return {r.io,r.status==MemoryStatus::ok?MemoryStatus::driver_error:r.status,0};
        }
        return {IoStatus::ok,MemoryStatus::ok,0};
      }).transfer;
    });
    bool quota=false;
    for(std::size_t lane=0;lane<count;++lane){
      const auto& r=results[lane];const auto i=at+lane;
      if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)continue;
      if(r.io==IoStatus::ok&&r.status==MemoryStatus::limit){quota=true;continue;}
      if(!exec.result.failed_ranks){exec.result.io=r.io;exec.result.status=r.status;exec.result.failed_rank=i;}
      exec.result.failed_ranks|=rank_bit(i);
    }
    // A sibling error takes priority over a definite quota refusal.
    if(exec.result.failed_ranks)return ScratchAdmission::failure;
    if(quota)return ScratchAdmission::quota;
  }
  return ScratchAdmission::ready;
}
std::optional<CollectiveResult> tree_reduce(std::span<const TensorView> in,std::span<const TensorView> out,
    std::size_t chunk,std::size_t parallel,const CollectivePlan& plan,TcpDeadline deadline){
  const auto ranks=in.size();
  if(ranks<2||plan.ranks!=ranks||!std::all_of(in.begin(),in.end(),[](const auto& v){return v.session->supports_reduce_f32();}))return {};
  chunk=static_cast<std::size_t>(std::min<std::uint64_t>(std::min(chunk,(ring_host_budget/ranks)/4*4),in[0].bytes));
  Execution exec{{},ranks,deadline};exec.result.reduction=ReductionPath::tree;
  exec.result.phase=CollectivePhase::prepare;
  std::array<std::uint64_t,collective_rank_limit> acc{},tmp{};
  ReductionStreams reductions(in,deadline);
  PeerPrefetch prefetch(in,deadline);
  auto cleanup=[&]()noexcept{
    bool clean=true;
    exec.result.async_reductions=reductions.submitted();
    exec.result.peer_prefetches=prefetch.submitted();
    for(std::size_t i=0;i<ranks;++i){
      if(!prefetch.safe(i)||!reductions.close(i)||!prefetch.close(i)){
        clean=false;
        if(!exec.result.failed_ranks){exec.result.phase=CollectivePhase::cleanup;exec.result.failed_rank=i;exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;}
        exec.result.failed_ranks|=rank_bit(i);continue;
      }
      for(auto id:{acc[i],tmp[i]})if(id){
      bool freed=false;
      try{auto r=in[i].session->collective_release(id,deadline);freed=r.io==IoStatus::ok&&r.status==MemoryStatus::ok;}catch(...){}
      if(!freed){
        clean=false;
        if(!exec.result.failed_ranks){exec.result.phase=CollectivePhase::cleanup;exec.result.failed_rank=i;exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;}
        exec.result.failed_ranks|=rank_bit(i);
      }
      }
    }
    return clean;
  };
  try{
    RankTeam team(std::min(parallel,ranks));
    std::vector<std::uint8_t> host(chunk*ranks);
    bool unsupported=false;
    for(std::size_t i=0;i<ranks;++i){
      auto r=attempt(deadline,[&]{return rpc_result(in[i].session->prepare_reduce_f32(deadline));}).transfer;
      if(r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable){unsupported=true;continue;}
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){
        exec.result.io=r.io;exec.result.status=r.status;exec.result.failed_rank=i;exec.result.failed_ranks=rank_bit(i);return exec.result;
      }
    }
    if(unsupported)return {};
    DirectTopology topology{};if(!discover_direct(in,topology,exec))return exec.result;
    std::unique_ptr<RankTeam> edge_team;
    if(topology.any())edge_team=std::make_unique<RankTeam>(std::max<std::size_t>(2,team.width()));
    auto schedule=make_tree_schedule(ranks,plan.tree_order,&topology);
    exec.result.hierarchical=schedule.hierarchical;exec.result.local_groups=schedule.groups;exec.result.intergroup_tree_edges=schedule.intergroup;
    // Only internal receivers need a second scratch allocation.
    std::array<bool,collective_rank_limit> internal{};
    for(std::size_t j=0;j<schedule.count;++j)internal[schedule.steps[j].parent]=true;
    const auto admission=reserve_reduction_scratch(team,exec,in,chunk,internal,acc,tmp);
    if(admission!=ScratchAdmission::ready){
      if(cleanup()&&admission==ScratchAdmission::quota)return {};
      return exec.result;
    }
    if(in[0].bytes>chunk&&edge_team){
      for(std::size_t i=0;i<ranks;++i){
        bool incoming=false;
        for(std::size_t j=0;j<schedule.count;++j){auto a=schedule.steps[j].parent,b=schedule.steps[j].child;incoming=incoming||(a==i&&topology.linked(b,a))||(b==i&&topology.linked(a,b));}
        if(incoming&&!prefetch.reserve(i,chunk,exec)){cleanup();return exec.result;}
      }
    }
    for(std::uint64_t at=0;at<in[0].bytes;){
      auto n=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,in[0].bytes-at));
      if(!rank_phase(team,exec,ranks,CollectivePhase::reduce,[&](std::size_t i){
        return prefetch.initialize(i,acc[i],at,n);
      }))break;
      auto level=[&](std::size_t round,bool reducing){
        std::array<std::size_t,collective_rank_limit> from{};
        from.fill(collective_rank_limit);
        std::array<DirectEdge,collective_rank_limit> edges{};std::size_t edge_count=0;
        for(std::size_t j=0;j<schedule.count;++j){
          const auto& step=schedule.steps[j];if(step.round!=round)continue;
          auto parent=step.parent,child=step.child;
          auto sender=reducing?child:parent,receiver=reducing?parent:child;
          from[receiver]=sender;
          if(topology.linked(sender,receiver)){
            edges[edge_count++]={sender,receiver,{in[sender].session,acc[sender],0,n},{in[receiver].session,reducing?tmp[receiver]:acc[receiver],0,n}};
          }
        }
        // A tree round is a matching. A receiver-local continuation can
        // consume its private tmp immediately after positive receive
        // completion, even while other lanes are still in peer RPCs.
        EdgeContinuation continuation;
        if(reducing)continuation=[&](const DirectEdge& e){
          auto i=e.destination;
          return reductions.submit(i,acc[i],0,tmp[i],0,n);
        };
        exec.result.phase=CollectivePhase::reduce;
        EdgeReceive receive;
        if(at+n<in[0].bytes)receive=[&](const DirectEdge& e){
          const auto next=at+n;
          return prefetch.receive(e.destination,next,std::min<std::uint64_t>(chunk,in[0].bytes-next));
        };
        if(edge_count&&!direct_edges(*edge_team,std::span(edges).first(edge_count),topology,exec,continuation,receive,
          [&](std::size_t rank){return reductions.finish(rank);}))return false;
        // Relay pairs are likewise disjoint: one lane owns BOTH sessions
        // for download -> upload -> reduce. Eliminate read-all and
        // upload-all barriers without adding workers or device scratch.
        // Failure attribution distinguishes the two endpoints.
        std::array<std::size_t,collective_rank_limit> failed_at{};
        std::array<Attempt,collective_rank_limit> relay{};
        std::array<std::size_t,collective_rank_limit> receivers{};
        std::size_t count=0;
        for(std::size_t i=0;i<ranks;++i)
          if(from[i]!=collective_rank_limit&&!topology.linked(from[i],i))receivers[count++]=i;
        for(std::size_t first=0;first<count;){
          auto width=std::min(team.width(),count-first);
          team.run(width,[&](std::size_t lane)noexcept{
            const auto i=receivers[first+lane],sender=from[i];
            failed_at[i]=sender;
            relay[i]=attempt(deadline,[&]{
              auto r=reductions.finish(sender);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
              auto data=std::span(host).subspan(sender*chunk,n);
              r=exact_transfer(in[sender].session->collective_download_all(acc[sender],0,data,deadline),n);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
              failed_at[i]=i;
              r=reductions.finish(i);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
              auto& remote=*in[i].session;
              r=exact_transfer(remote.collective_upload_all(reducing?tmp[i]:acc[i],0,data,deadline),n);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||!reducing)return r;
              return reductions.submit(i,acc[i],0,tmp[i],0,n);
            });
          });
          bool ok=true;
          for(std::size_t lane=0;lane<width;++lane){
            auto i=receivers[first+lane];const auto& r=relay[i].transfer;
            if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)continue;
            if(ok){exec.result.failed_rank=failed_at[i];exec.result.io=r.io;exec.result.status=r.status;}
            exec.result.failed_ranks|=rank_bit(failed_at[i]);ok=false;
          }
          if(!ok)return false;
          first+=width;
        }
        // Private pending reductions survive the round boundary.
        // Only a subsequent edge consuming/reusing that rank waits.
        return true;
      };
      bool ok=true;
      for(std::size_t round=0;round<schedule.rounds;++round)if(!level(round,true)){ok=false;break;}
      if(!ok)break;
      // Reverse the exact same tree, including unpaired ranks. Each
      // receiver gets a completed reduction, never a partial subtree.
      for(std::size_t round=schedule.rounds;round>0;--round)if(!level(round-1,false)){ok=false;break;}
      if(!ok)break;
      // All input and private result work completes before publication.
      // Preserve the all-rank failure boundary before any output write.
      if(!reductions.finish_round(team,exec))break;
      ok=rank_phase(team,exec,ranks,CollectivePhase::write,[&](std::size_t i){
        auto r=out[i].session->collective_copy(out[i].handle,out[i].offset+at,acc[i],0,n,deadline);
        if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok)exec.result.written[i]+=n;
        return rpc_result(r);
      });
      exec.prefix();
      if(!ok)break;
      at+=n;
    }
    bool done=exec.result.common_prefix==in[0].bytes&&!exec.result.failed_ranks;
    bool clean=cleanup();
    if(done&&clean)return exec.complete();
    return exec.result;
  }catch(...){
    exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;
    if(exec.result.phase==CollectivePhase::write){
      exec.result.write_uncertain=true;
      exec.result.uncertain_ranks|=ranks==64?~std::uint64_t{0}:(std::uint64_t{1}<<ranks)-1;
    }
    cleanup();return exec.result;
  }
}
std::optional<CollectiveResult> ring_reduce(std::span<const TensorView> in,std::span<const TensorView> out,
    std::size_t chunk,std::size_t parallel,bool scatter,TcpDeadline deadline,const CollectivePlan* selected=nullptr){
  const auto ranks=in.size();
  if(ranks<2||!std::all_of(in.begin(),in.end(),[](const auto& v){return v.session->supports_reduce_f32();}))return {};
  chunk=std::min(chunk,(ring_host_budget/ranks)/4*4);
  const auto total=scatter?out[0].bytes:in[0].bytes;
  chunk=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,total));
  Execution exec{{},ranks,deadline};exec.result.reduction=ReductionPath::ring;
  exec.result.phase=CollectivePhase::prepare;
  std::array<std::uint64_t,collective_rank_limit> acc{},tmp{};
  ReductionStreams reductions(in,deadline);
  PeerPrefetch prefetch(in,deadline);
  auto cleanup=[&]()noexcept{
    bool clean=true;
    exec.result.async_reductions=reductions.submitted();
    exec.result.peer_prefetches=prefetch.submitted();
    for(std::size_t i=0;i<ranks;++i){
      // Drain private GPU work before freeing scratch. If completion
      // is uncertain retain allocations for owner session teardown.
      if(!prefetch.safe(i)||!reductions.close(i)||!prefetch.close(i)){
        clean=false;
        if(!exec.result.failed_ranks){exec.result.phase=CollectivePhase::cleanup;exec.result.failed_rank=i;exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;}
        exec.result.failed_ranks|=rank_bit(i);continue;
      }
      for(auto id:{acc[i],tmp[i]})if(id){
      bool freed=false;try{auto r=in[i].session->collective_release(id,deadline);freed=r.io==IoStatus::ok&&r.status==MemoryStatus::ok;}catch(...){}
      if(!freed){
        clean=false;
        if(!exec.result.failed_ranks){exec.result.phase=CollectivePhase::cleanup;exec.result.failed_rank=i;
          exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;}
        exec.result.failed_ranks|=rank_bit(i);
      }
      }
    }
    acc={};tmp={};return clean;
  };
  try{
    RankTeam team(std::min(parallel,ranks));
    std::vector<std::uint8_t> host(chunk*ranks);
    // Probe everyone before allocating anything. Only a definite
    // unsupported/limit response permits fallback, never a lost RPC.
    bool unsupported=false;
    for(std::size_t i=0;i<ranks;++i){
      auto r=attempt(deadline,[&]{return rpc_result(in[i].session->prepare_reduce_f32(deadline));}).transfer;
      if(r.io==IoStatus::ok&&r.status==MemoryStatus::unavailable){unsupported=true;continue;}
      if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok){
        exec.result.io=r.io;exec.result.status=r.status;exec.result.failed_rank=i;exec.result.failed_ranks=rank_bit(i);return exec.result;
      }
    }
    if(unsupported)return {};
    std::array<bool,collective_rank_limit> second{};second.fill(true);
    const auto admission=reserve_reduction_scratch(team,exec,in,chunk,second,acc,tmp);
    if(admission!=ScratchAdmission::ready){
      if(cleanup()&&admission==ScratchAdmission::quota)return {};
      return exec.result;
    }
    DirectTopology topology{};if(!discover_direct(in,topology,exec,!selected)){cleanup();return exec.result;}
    auto plan=selected?*selected:plan_reduction(in,chunk,parallel,&topology);
    // Rank numbers stay physical view indices, token values stay logical
    // shard numbers. Ring order only determines predecessor/successor.
    std::array<std::size_t,collective_rank_limit> prev_rank{},next_rank{};
    std::uint64_t seen=0;
    for(std::size_t pos=0;pos<ranks;++pos){
      auto rank=plan.ring_order[pos];
      if(rank>=ranks||(seen&rank_bit(rank))){exec.result.status=MemoryStatus::invalid;cleanup();return exec.result;}
      seen|=rank_bit(rank);
    }
    exec.result.ring_order=plan.ring_order;
    for(std::size_t pos=0;pos<ranks;++pos){
      auto rank=plan.ring_order[pos];
      prev_rank[rank]=plan.ring_order[(pos+ranks-1)%ranks];
      next_rank[rank]=plan.ring_order[(pos+1)%ranks];
    }
    auto rotate=[&](auto& token){auto old=token;for(std::size_t i=0;i<ranks;++i)token[i]=old[prev_rank[i]];};
    std::unique_ptr<RankTeam> edge_team;
    if(topology.any())edge_team=std::make_unique<RankTeam>(std::max<std::size_t>(2,team.width()));
    if(edge_team&&total>(scatter?chunk:chunk*ranks)){
      for(std::size_t i=0;i<ranks;++i)if(topology.linked(prev_rank[i],i)&&!prefetch.reserve(i,chunk,exec)){cleanup();return exec.result;}
    }
    std::array<std::size_t,collective_rank_limit> length{};
    std::array<std::uint64_t,collective_rank_limit> source{},destination{},published{};
    std::array<std::size_t,collective_rank_limit> token{};
    bool success=true;
    for(std::uint64_t at=0;at<total&&success;){
      // A full reduction stripe consists of consecutive shards. For
      // reduce-scatter, each shard is its rank's fixed input segment.
      std::uint64_t stripe=0;
      for(std::size_t i=0;i<ranks;++i){
        if(scatter){
          length[i]=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,total-at));
          source[i]=i*total+at;destination[i]=at;
        }else{
          length[i]=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,total-at-stripe));
          source[i]=destination[i]=at+stripe;stripe+=length[i];
        }
        token[i]=prev_rank[i];
      }
      published={};
      auto refresh=[&]{
        if(scatter)return;
        exec.result.nonprefix_ranks=0;
        for(std::size_t i=0;i<ranks;++i){
          std::uint64_t prefix=at;
          bool gap=false;
          for(std::size_t j=0;j<ranks;++j)if(length[j]){
            if(published[i]&rank_bit(j)){
              if(gap)exec.result.nonprefix_ranks|=rank_bit(i);
              else prefix+=length[j];
            }else gap=true;
          }
          exec.result.written[i]=prefix;
        }
        exec.prefix();
      };
      auto initialize=[&](std::size_t i){
        auto k=token[i];return prefetch.initialize(i,acc[i],source[k],length[k]);
      };
      if(!rank_phase(team,exec,ranks,CollectivePhase::reduce,initialize))break;
      // Keep the outgoing accumulator immutable for the entire step.
      // Each incoming token has a distinct private destination, tmp.
      // The original rank-local input is still intact until publication:
      // reduce directly from that range rather than copying it over acc.
      auto exchange=[&](bool reduce){
        auto accumulate=[&](std::size_t i){
          const auto k=token[prev_rank[i]],n=length[k];
          return reductions.submit(i,tmp[i],0,in[i].handle,in[i].offset+source[k],n);
        };
        std::array<DirectEdge,collective_rank_limit> edges{};
        std::size_t count=0;
        std::uint64_t relay_pending=0;
        for(std::size_t i=0;i<ranks;++i){
          auto prev=prev_rank[i],n=length[token[prev]];
          if(!n)continue;
          if(topology.linked(prev,i))
            edges[count++]={prev,i,{in[prev].session,acc[prev],0,n},{in[i].session,tmp[i],0,n}};
          else relay_pending|=rank_bit(i);
        }
        EdgeContinuation continuation;
        if(reduce)continuation=[&](const DirectEdge& edge){return accumulate(edge.destination);};
        exec.result.phase=CollectivePhase::reduce;
        EdgeReceive receive;
        const auto next_at=at+(scatter?length[0]:stripe);
        if(next_at<total)receive=[&](const DirectEdge& edge){
          const auto i=edge.destination,k=prev_rank[i]; // next stripe resets token
          const auto remain=total-next_at;
          const auto delta=scatter?std::uint64_t{0}:std::min<std::uint64_t>(remain,k*chunk);
          const auto next_source=scatter?k*total+next_at:next_at+delta;
          const auto next_bytes=std::min<std::uint64_t>(chunk,remain-delta);
          return prefetch.receive(i,next_source,next_bytes);
        };
        if(count&&!direct_edges(*edge_team,std::span(edges).first(count),topology,exec,continuation,receive,
          [&](std::size_t rank){return reductions.finish(rank);}))return false;
        // Relay pairs may share endpoints around the cycle. Choose a
        // matching, so a lane exclusively owns both sessions for its
        // download, upload and optional local addition. Outgoing acc
        // is never modified by any of these continuations.
        while(relay_pending){
          std::array<std::size_t,collective_parallel_limit> receivers{},failed_at{};
          std::array<Attempt,collective_parallel_limit> results{};
          std::array<bool,collective_parallel_limit> reduced{};
          std::size_t width=0;std::uint64_t occupied=0;
          for(std::size_t i=0;i<ranks&&width<team.width();++i){
            if(!(relay_pending&rank_bit(i)))continue;
            auto endpoints=rank_bit(i)|rank_bit(prev_rank[i]);
            if(occupied&endpoints)continue;
            occupied|=endpoints;receivers[width++]=i;
          }
          if(!width){exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;return false;}
          team.run(width,[&](std::size_t lane)noexcept{
            const auto i=receivers[lane],prev=prev_rank[i],n=length[token[prev]];
            failed_at[lane]=prev;
            results[lane]=attempt(deadline,[&]{
              auto r=reductions.finish(prev);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
              auto data=std::span(host).subspan(prev*chunk,n);
              r=exact_transfer(in[prev].session->collective_download_all(acc[prev],0,data,deadline),n);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
              failed_at[lane]=i;
              r=reductions.finish(i);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok)return r;
              r=exact_transfer(in[i].session->collective_upload_all(tmp[i],0,data,deadline),n);
              if(r.io!=IoStatus::ok||r.status!=MemoryStatus::ok||!reduce)return r;
              reduced[lane]=true;return accumulate(i);
            });
          });
          bool ok=true;
          for(std::size_t lane=0;lane<width;++lane){
            if(reduced[lane])++exec.result.pipelined_reductions;
            const auto& r=results[lane].transfer;
            if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){relay_pending&=~rank_bit(receivers[lane]);continue;}
            if(ok){exec.result.failed_rank=failed_at[lane];exec.result.io=r.io;exec.result.status=r.status;}
            exec.result.failed_ranks|=rank_bit(failed_at[lane]);ok=false;
          }
          if(!ok)return false;
        }
        // All peer RPCs have joined. Swap host-side roles only; the
        // next participating edge positively fences its endpoints
        // before consuming the new accumulator or reusing scratch.
        std::swap(acc,tmp);rotate(token);
        return true;
      };
      for(std::size_t step=1;step<ranks;++step)if(!exchange(true)){success=false;break;}
      if(!success)break;
      // All original input in this stripe has been consumed before the
      // first output write, including exact in-place aliases.
      // A failure on any private compute stream must precede publication.
      if(!reductions.finish_round(team,exec)){success=false;break;}
      auto publish=[&]{
        auto ok=rank_phase(team,exec,ranks,CollectivePhase::write,[&](std::size_t i){
          auto k=token[i],n=length[k];if(!n)return TransferResult{IoStatus::ok,MemoryStatus::ok,0};
          auto r=out[i].session->collective_copy(out[i].handle,out[i].offset+destination[k],acc[i],0,n,deadline);
          if(r.io==IoStatus::ok&&r.status==MemoryStatus::ok){
            if(scatter)exec.result.written[i]+=n;else published[i]|=rank_bit(k);
          }
          return rpc_result(r);
        });
        if(scatter)exec.prefix();else refresh();
        return ok;
      };
      if(!publish())break;
      if(!scatter){
        for(std::size_t step=1;step<ranks;++step){
          if(!exchange(false)||!publish()){success=false;break;}
        }
        if(!success)break;
      }
      at+=scatter?length[0]:stripe;
    }
    const bool done=exec.result.common_prefix==total&&!exec.result.failed_ranks;
    const bool clean=cleanup();
    if(done&&clean)return exec.complete();
    return exec.result;
  }catch(...){
    exec.result.io=IoStatus::error;exec.result.status=MemoryStatus::driver_error;
    if(exec.result.phase==CollectivePhase::write){
      exec.result.write_uncertain=true;
      exec.result.uncertain_ranks|=ranks==64?~std::uint64_t{0}:(std::uint64_t{1}<<ranks)-1;
    }
    cleanup();return exec.result;
  }
}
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
CollectiveResult Collective::copy_between(TensorView src,TensorView dst,TcpDeadline d)const{
  if(!src.session||!dst.session||src.session==dst.session||!src.handle||!dst.handle||!src.bytes||
     src.bytes!=dst.bytes||src.bytes>std::numeric_limits<std::uint64_t>::max()-src.offset||
     dst.bytes>std::numeric_limits<std::uint64_t>::max()-dst.offset||!chunk_||chunk_>collective_chunk_limit)return {};
  Execution exec{{},1,d};exec.result.phase=CollectivePhase::prepare;
  bool direct=src.session->supports_peer_transfer()&&dst.session->supports_peer_transfer()&&
    optimization_enabled("RINFABRIC_COLLECTIVE_PEER");
  PeerDirectory from{},to{};bool local=false;
  try{
    if(direct&&(src.session->supports_peer_directory()||dst.session->supports_peer_directory())){
      std::array views{src,dst};DirectTopology topology{};
      if(!discover_direct(views,topology,exec)){exec.result.failed_rank=0;exec.result.failed_ranks=1;return exec.result;}
      from=topology.nodes[0];to=topology.nodes[1];
      direct=topology.linked(0,1);local=topology.same_group(0,1);
    }
    const auto tile=static_cast<std::size_t>(std::min<std::uint64_t>(std::min(chunk_,peer_transfer_limit),src.bytes));
    const bool reuse=direct&&reuse_edge(src,dst,from,to);
    RankTeam team(direct?2:1);
    if(reuse&&!local&&!check_channel(team,src,dst,from,to,exec,0,0))return exec.result;
    std::vector<std::uint8_t> relay;
    if(!direct)relay.resize(tile);
    for(std::uint64_t at=0;at<src.bytes;){
      const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(tile,src.bytes-at));
      if(!direct){
        auto part=std::span(relay).first(n);
        if(!exec.read(src,0,at,part))return exec.result;
        exec.result.phase=CollectivePhase::write;
        std::array indices{std::size_t{0}};
        std::array attempts{attempt(d,[&]{return dst.session->collective_upload_all(dst.handle,dst.offset+at,part,d);})};
        if(!exec.finish_wave(attempts,indices,n,true))return exec.result;
      }else{
        exec.result.phase=CollectivePhase::prepare;
        PeerTicket ticket{};
        auto prep=dst.session->peer_prepare(dst.handle,dst.offset+at,n,ticket,d,from.id,reuse,src.session->supports_peer_ipc_consent(),src.session->supports_peer_rdma(),src.session->supports_peer_rdma_reuse(),src.session->supports_peer_gdr(),src.session->supports_peer_gdr_reuse(),src.session->supports_peer_gdr_aead(),src.session->supports_peer_rdma_fragments());
        if(prep.io!=IoStatus::ok||prep.status!=MemoryStatus::ok){
          exec.result.io=prep.io;exec.result.status=prep.status;exec.result.failed_rank=0;exec.result.failed_ranks=1;return exec.result;
        }
        std::array<Attempt,2> result{};
        exec.result.phase=CollectivePhase::write;
        try{
          team.run(2,[&](std::size_t i)noexcept{
            result[i]=attempt(d,[&]{return rpc_result(i==0?dst.session->peer_receive(d):src.session->peer_send(src.handle,src.offset+at,n,ticket,d,to.id,reuse));});
          });
        }catch(...){
          try{dst.session->peer_cancel(d);}catch(...){}
          throw;
        }
        if(!result[0].started)try{dst.session->peer_cancel(d);}catch(...){}
        auto& receive=result[0].transfer;auto& send=result[1].transfer;
        if(receive.io==IoStatus::ok&&receive.status==MemoryStatus::ok){
          exec.result.written[0]+=n;exec.prefix();
        }
        if(receive.io!=IoStatus::ok||receive.status!=MemoryStatus::ok||send.io!=IoStatus::ok||send.status!=MemoryStatus::ok){
          auto bad=receive.io!=IoStatus::ok||receive.status!=MemoryStatus::ok?receive:send;
          exec.result.io=bad.io;exec.result.status=bad.status;exec.result.failed_rank=0;exec.result.failed_ranks=1;
          exec.result.write_uncertain=receive.io!=IoStatus::ok||receive.status!=MemoryStatus::ok;
          if(exec.result.write_uncertain)exec.result.uncertain_ranks=1;
          return exec.result;
        }
        exec.result.direct_bytes+=n;
      }
      at+=n;
    }
    return exec.complete();
  }catch(...){return exec.exception();}
}
CollectiveResult Collective::broadcast(std::span<const TensorView> ranks,std::size_t root,TcpDeadline d)const{
  if(!chunk_||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!valid_views(ranks)||root>=ranks.size())return {};
  Execution exec{{},ranks.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    DirectTopology topology{};if(!discover_direct(ranks,topology,exec))return exec.result;
    if(topology.any()){
      RankTeam edge_team(std::max<std::size_t>(2,std::min(parallel_,ranks.size())));
      auto plan=plan_distribution(topology,ranks.size(),root);
      const auto tile=std::min<std::uint64_t>(std::min(chunk_,peer_transfer_limit),ranks[root].bytes);
      std::vector<std::uint8_t> relay;
      for(std::size_t w=0;w<plan.count;++w)if(plan.steps[w].relay){relay.resize(tile);break;}
      for(std::uint64_t at=0;at<ranks[root].bytes;){
        const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(tile,ranks[root].bytes-at));
        exec.result.written[root]+=n;exec.prefix();
        if(!distribute_tile(edge_team,plan,ranks,root,at,n,relay,topology,exec))return exec.result;
        at+=n;
      }
      return exec.complete();
    }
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
    const auto shard=in.front().bytes;
    DirectTopology topology{};if(!discover_direct(in,topology,exec))return exec.result;
    if(topology.any()){
      RankTeam edge_team(std::max<std::size_t>(2,std::min(parallel_,in.size())));
      const auto tile=std::min<std::uint64_t>(std::min(chunk_,peer_transfer_limit),shard);
      std::vector<std::uint8_t> relay;
      for(std::size_t root=0;root<in.size();++root){
        auto plan=plan_distribution(topology,in.size(),root);
        for(std::size_t w=0;w<plan.count;++w)if(plan.steps[w].relay&&relay.empty()){relay.resize(tile);break;}
        std::array<TensorView,collective_rank_limit> views{};
        for(std::size_t i=0;i<in.size();++i){views[i]=out[i];views[i].offset+=root*shard;views[i].bytes=shard;}
        for(std::uint64_t at=0;at<shard;){
          const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(tile,shard-at));
          exec.result.phase=CollectivePhase::write;
          auto copied=attempt(d,[&]{auto r=in[root].session->collective_copy(views[root].handle,views[root].offset+at,in[root].handle,in[root].offset+at,n,d);return TransferResult{r.io,r.status,r.io==IoStatus::ok&&r.status==MemoryStatus::ok?n:0};});
          std::array indices{root};std::array attempts{copied};
          if(!exec.finish_wave(attempts,indices,n,true))return exec.result;
          if(!distribute_tile(edge_team,plan,std::span(views).first(in.size()),root,at,n,relay,topology,exec))return exec.result;
          at+=n;
        }
      }
      return exec.complete();
    }
    RankTeam team(std::min(parallel_,in.size()));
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
    if(optimization_enabled("RINFABRIC_COLLECTIVE_GPU_REDUCE")){
      auto plan=plan_reduction(in,chunk,parallel_);
      if(in.size()>=3&&in[0].bytes>=64*1024&&optimization_enabled("RINFABRIC_COLLECTIVE_PEER")){
        DirectTopology topology{};if(!discover_direct(in,topology,exec,true))return exec.result;
        plan=plan_reduction(in,chunk,parallel_,&topology);
      }
      const bool ring=optimization_enabled("RINFABRIC_COLLECTIVE_RING")&&in.size()>=3&&in[0].bytes>=256*1024;
      const bool tree=optimization_enabled("RINFABRIC_COLLECTIVE_TREE")&&in.size()>=3&&in[0].bytes>=64*1024;
      if(plan.preferred==ReductionPath::ring||plan.preferred==ReductionPath::tree){
        if(plan.preferred==ReductionPath::ring&&ring){
          if(auto r=ring_reduce(in,out,chunk,parallel_,false,d,&plan))return *r;
        }else if(tree){
          if(auto r=tree_reduce(in,out,chunk,parallel_,plan,d))return *r;
        }else if(ring){
          if(auto r=ring_reduce(in,out,chunk,parallel_,false,d,&plan))return *r;
        }
        // A null result means only pre-output unavailability or cleaned
        // quota refusal. Avoid probing another all-rank route repeatedly.
      }
    }
    if(auto result=gpu_reduce(in,out,chunk,parallel_,d))return *result;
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
CollectivePlan Collective::plan_allreduce(std::span<const TensorView> in)const noexcept{
  return plan_reduction(in,chunk_-chunk_%4,parallel_);
}
MemoryReply Collective::plan_allreduce_observed(std::span<const TensorView> in,CollectivePlan& plan,TcpDeadline d)const{
  plan={};
  if(!valid_views(in)||chunk_<4||chunk_>collective_chunk_limit||!valid_parallel(parallel_))return {IoStatus::ok,MemoryStatus::invalid};
  Execution exec{{},in.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    DirectTopology topology{};if(!discover_direct(in,topology,exec,true))return {exec.result.io,exec.result.status};
    plan=plan_reduction(in,chunk_-chunk_%4,parallel_,&topology);return {IoStatus::ok,MemoryStatus::ok};
  }catch(...){return {IoStatus::error,MemoryStatus::driver_error};}
}
CollectiveResult Collective::allreduce_tree_sum_f32(std::span<const TensorView> in,std::span<const TensorView> out,TcpDeadline d)const{
  if(chunk_<4||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!full_views(in,out))return {};
  CollectivePlan plan{};auto observed=plan_allreduce_observed(in,plan,d);
  if(observed.io!=IoStatus::ok||observed.status!=MemoryStatus::ok){CollectiveResult result{};result.io=observed.io;result.status=observed.status;result.phase=CollectivePhase::prepare;return result;}
  if(auto r=tree_reduce(in,out,chunk_-chunk_%4,parallel_,plan,d))return *r;
  CollectiveResult result{};result.status=MemoryStatus::unavailable;result.phase=CollectivePhase::prepare;return result;
}
CollectiveResult Collective::allreduce_ring_sum_f32(std::span<const TensorView> in,std::span<const TensorView> out,TcpDeadline d)const{
  if(chunk_<4||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!full_views(in,out))return {};
  if(auto r=ring_reduce(in,out,chunk_-chunk_%4,parallel_,false,d))return *r;
  CollectiveResult result{};result.status=MemoryStatus::unavailable;result.phase=CollectivePhase::prepare;return result;
}
CollectiveResult Collective::reduce_scatter_sum_f32(std::span<const TensorView> in,std::span<const TensorView> out,TcpDeadline d)const{
  if(chunk_<4||chunk_>collective_chunk_limit||!valid_parallel(parallel_)||!scatter_views(in,out))return {};
  const auto chunk=static_cast<std::size_t>(std::min<std::uint64_t>(chunk_-chunk_%4,out[0].bytes));
  if(optimization_enabled("RINFABRIC_COLLECTIVE_GPU_REDUCE")&&optimization_enabled("RINFABRIC_COLLECTIVE_RING"))
    if(auto r=ring_reduce(in,out,chunk,parallel_,true,d))return *r;
  Execution exec{{},in.size(),d};exec.result.phase=CollectivePhase::prepare;
  try{
    RankTeam team(std::min(parallel_,in.size()));
    std::vector<std::uint8_t> sum(chunk),scratch(chunk*team.width());
    // Distinct rank output shards do not overlap any later input
    // shard, including the supported exact shard-local alias.
    for(std::size_t k=0;k<in.size();++k)
      for(std::uint64_t at=0;at<out[k].bytes;){
        auto n=static_cast<std::size_t>(std::min<std::uint64_t>(chunk,out[k].bytes-at));
        auto data=std::span(sum).first(n);
        for(std::size_t first=0;first<in.size();){
          auto count=std::min(team.width(),in.size()-first);
          if(!exec.read_wave(team,in,first,count,k*out[k].bytes+at,scratch,chunk,n))return exec.result;
          for(std::size_t j=0;j<count;++j){
            auto part=std::span(scratch).subspan(j*chunk,n);
            if(first+j==0)std::copy(part.begin(),part.end(),data.begin());
            else for(std::size_t i=0;i<n;i+=4)store_f32(data,i,load_f32(data,i)+load_f32(part,i));
          }
          first+=count;
        }
        exec.result.phase=CollectivePhase::write;
        std::array indices{k};
        std::array attempts{attempt(d,[&]{return out[k].session->collective_upload_all(out[k].handle,out[k].offset+at,data,d);})};
        if(!exec.finish_wave(attempts,indices,n,true))return exec.result;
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
