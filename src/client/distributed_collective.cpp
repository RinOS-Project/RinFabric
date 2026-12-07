// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/distributed_collective.hpp>
#include <rinfabric/tile_prefetch.hpp>
#include <rinfabric/fp8.hpp>
#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <charconv>
#include <bit>
#include <cmath>
#include <limits>
#include <vector>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <future>
namespace rinfabric {
namespace {
using Bytes=std::span<std::uint8_t>;
using ConstBytes=std::span<const std::uint8_t>;
// V11 adds arbitrary bounded grouped peer message graphs.
// Receipt -> permission to write -> applied -> global confirmation.
constexpr std::string_view join_tag="RFJOIN11",joined_tag="RFJACK11",round_tag="RFRND011",receipt_tag="RFRECV11",commit_tag="RFCOMM11",ready_tag="RFRDY011",applied_tag="RFAPPL11",confirmed_tag="RFCONF11";
constexpr std::string_view window_joined_tag="RFJACK12",peer_window_joined_tag="RFJACK13",cycle_window_joined_tag="RFJACK14",batch_window_joined_tag="RFJACK15",adaptive_tile_joined_tag="RFJACK16",adaptive_batch_joined_tag="RFJACK17",direct_joined_tag="RFJACK18",reuse_joined_tag="RFJACK19",window_ready_tag="RFRDY012";
constexpr std::string_view float_topology_joined_tag="RFJACK47";
constexpr std::string_view integer_topology_joined_tag="RFJACK46";
constexpr std::string_view integer_average_joined_tag="RFJACK45";
constexpr std::string_view integer_reduce_joined_tag="RFJACK44";
constexpr std::string_view narrow_arithmetic_joined_tag="RFJACK43";
constexpr std::string_view arithmetic_joined_tag="RFJACK42";
constexpr std::string_view narrow_extrema_joined_tag="RFJACK41";
constexpr std::string_view extrema_joined_tag="RFJACK40";
constexpr std::string_view fp64_reduce_joined_tag="RFJACK39";
constexpr std::string_view fp8_partial_joined_tag="RFJACK37";
constexpr std::string_view fp8_direct_joined_tag="RFJACK36";
constexpr std::string_view fp8_reduce_joined_tag="RFJACK35";
constexpr std::string_view narrow_partial_joined_tag="RFJACK34";
constexpr std::string_view narrow_direct_joined_tag="RFJACK33";
constexpr std::string_view narrow_reduce_joined_tag="RFJACK32";
constexpr std::string_view topology_joined_tag="RFJACK31";
constexpr std::string_view tree_joined_tag="RFJACK30",tree_ready_tag="RFTREY30";
constexpr std::string_view ring_joined_tag="RFJACK29",ring_ready_tag="RFRNGY29";
constexpr std::string_view allreduce_joined_tag="RFJACK28",allreduce_ready_tag="RFARDY28",allreduce_commit_tag="RFACMT28";
constexpr std::string_view gather_joined_tag="RFJACK27",gather_ready_tag="RFARDY27";
bool gather_request(DistributedRequest req){return req.op==1&&req.reduction==DistributedReduction::sum&&distributed_width(req.type,req.op);}
constexpr std::string_view scatter_parallel_joined_tag="RFJACK26",scatter_parallel_ready_tag="RFSRDY26";
constexpr std::string_view scatter_joined_tag="RFJACK25",scatter_probe_tag="RFSPRO25",scatter_ready_tag="RFSRDY25",scatter_send_tag="RFSSND25",scatter_recv_tag="RFSRCV25",scatter_local_tag="RFSLOC25";
bool scatter_request(DistributedRequest req){return req.op==3&&req.reduction==DistributedReduction::sum&&(req.type==DistributedType::f32||req.type==DistributedType::legacy);}
constexpr std::string_view gpu_reduce_joined_tag="RFJACK24",gpu_reduce_ready_tag="RFGRDY24";
bool narrow_scatter_request(DistributedRequest req){return req.op==3&&req.reduction==DistributedReduction::sum&&(req.type==DistributedType::f16||req.type==DistributedType::bf16);}
bool narrow_reduce_request(DistributedRequest req){return req.op==2&&req.reduction==DistributedReduction::sum&&(req.type==DistributedType::f16||req.type==DistributedType::bf16);}
bool fp8_reduce_request(DistributedRequest req){return req.op==2&&req.reduction==DistributedReduction::sum&&(req.type==DistributedType::e4m3||req.type==DistributedType::e5m2);}
bool fp8_scatter_request(DistributedRequest req){return req.op==3&&req.reduction==DistributedReduction::sum&&(req.type==DistributedType::e4m3||req.type==DistributedType::e5m2);}
bool fp8_storage(DistributedType type){return type==DistributedType::e4m3||type==DistributedType::e5m2;}
bool narrow_extrema_request(DistributedRequest req,unsigned op){return req.op==op&&(req.reduction==DistributedReduction::max||req.reduction==DistributedReduction::min)&&(req.type==DistributedType::f16||req.type==DistributedType::bf16||fp8_storage(req.type));}
bool narrow_arithmetic_request(DistributedRequest req,unsigned op){return req.op==op&&(req.reduction==DistributedReduction::prod||req.reduction==DistributedReduction::avg)&&(req.type==DistributedType::f16||req.type==DistributedType::bf16||fp8_storage(req.type));}
bool integer_average_request(DistributedRequest req,unsigned op){return req.op==op&&req.reduction==DistributedReduction::avg&&static_cast<unsigned>(req.type)>=1&&static_cast<unsigned>(req.type)<=6;}
std::size_t integer_average_tile(DistributedRequest req){return 128u*1024u*distributed_width(req.type,req.op);}
bool integer_reduce_request(DistributedRequest req,unsigned op){return req.op==op&&static_cast<unsigned>(req.reduction)<=3&&static_cast<unsigned>(req.type)>=1&&static_cast<unsigned>(req.type)<=6;}
bool arithmetic_request(DistributedRequest req,unsigned op){return req.op==op&&(req.reduction==DistributedReduction::prod||req.reduction==DistributedReduction::avg)&&(req.type==DistributedType::f32||req.type==DistributedType::f64||req.type==DistributedType::legacy);}
bool extrema_request(DistributedRequest req,unsigned op){return req.op==op&&(req.reduction==DistributedReduction::max||req.reduction==DistributedReduction::min)&&(req.type==DistributedType::f32||req.type==DistributedType::f64||req.type==DistributedType::legacy);}
bool native_float_topology_request(DistributedRequest req){return extrema_request(req,2)||arithmetic_request(req,2);}
bool narrow_float_topology_request(DistributedRequest req){return narrow_extrema_request(req,2)||narrow_arithmetic_request(req,2);}

bool fp64_sum_request(DistributedRequest req,unsigned op){return req.op==op&&req.reduction==DistributedReduction::sum&&req.type==DistributedType::f64;}
bool gpu_reduce_request(DistributedRequest req){return req.op==2&&req.reduction==DistributedReduction::sum&&(req.type==DistributedType::f32||req.type==DistributedType::legacy);}
constexpr std::string_view cycle_stage_joined_tag="RFJACK23",cycle_stage_tag="RFCSTG23",cycle_staged_tag="RFCACK23";
constexpr std::string_view direct_cycle_joined_tag="RFJACK21",cycle_probe_tag="RFCPRO21",cycle_ready_tag="RFCRDY21",cycle_reuse_tag="RFCRUS21",cycle_send_tag="RFCSND21",cycle_recv_tag="RFCRCV21";
constexpr std::string_view direct_batch_joined_tag="RFJACK20",batch_direct_tag="RFBDIR20",direct_decline_tag="RFBDNO20";
constexpr std::string_view direct_probe_tag="RFDPRO18",direct_ready_tag="RFDRDY18";
constexpr std::string_view reuse_reset_tag="RFDRST19",reuse_go_tag="RFDGO019",reuse_ack_tag="RFDACK19";
constexpr std::string_view half_ready_tag="RFRDHS16",half_window_ready_tag="RFRDHW16";
std::string_view tensor_ready(bool window,bool half){return half?(window?half_window_ready_tag:half_ready_tag):(window?window_ready_tag:ready_tag);}
constexpr std::string_view batch_tile_tag="RFBTILE1",batch_end_tag="RFBEND01";
constexpr std::uint32_t batch_op=9;
constexpr std::uint32_t close_op=4;
constexpr std::string_view bootstrap_tag="RFBOOT01";
void put(Bytes b,std::size_t off,std::uint64_t v,unsigned n){
  for(unsigned i=0;i<n;++i)b[off+i]=static_cast<std::uint8_t>(v>>(8*(n-1-i)));
}
std::uint64_t get(ConstBytes b,std::size_t off,unsigned n){
  std::uint64_t v=0;for(unsigned i=0;i<n;++i)v=(v<<8)|b[off+i];return v;
}
void tag(Bytes b,std::string_view t){std::copy(t.begin(),t.end(),b.begin());}
bool tagged(ConstBytes b,std::string_view t){return b.size()>=t.size()&&std::equal(t.begin(),t.end(),b.begin());}
bool nonzero(const DistributedTicket& t){return std::any_of(t.begin(),t.end(),[](auto b){return b!=0;});}
bool parse_ipv4(std::string_view address,std::array<std::uint8_t,4>& bytes){
  for(std::size_t i=0;i<4;++i){
    const auto split=address.find('.');
    if((i==3)!=(split==std::string_view::npos))return false;
    const auto part=address.substr(0,split);
    if(part.empty()||part.size()>3||(part.size()>1&&part.front()=='0'))return false;
    unsigned v=0;auto [end,ec]=std::from_chars(part.data(),part.data()+part.size(),v);
    if(ec!=std::errc{}||end!=part.data()+part.size()||v>255)return false;
    bytes[i]=static_cast<std::uint8_t>(v);
    if(i<3)address.remove_prefix(split+1);
  }
  return bytes[0]!=0&&bytes[0]<224;
}
bool valid_bootstrap(const DistributedBootstrapId& id)noexcept{
  return tagged(id,bootstrap_tag)&&get(id,8,2)&&id[10]!=0&&id[10]<224&&
    !id[14]&&!id[15]&&
    std::any_of(id.begin()+16,id.begin()+48,[](auto b){return b!=0;})&&
    std::all_of(id.begin()+48,id.end(),[](auto b){return b==0;});
}
bool derive_ticket(const DistributedBootstrapId& id,std::size_t rank,std::size_t ranks,DistributedTicket& out){
  if(!valid_bootstrap(id)||!ranks||ranks>collective_rank_limit||rank>=ranks)return false;
  // Domain-separated HMAC binds the endpoint, group secret, rank and
  // world size. ID holders are trusted peers, not mutually isolated.
  std::array<std::uint8_t,32> message{};
  tag(message,"RFRANK01");
  std::copy_n(id.begin()+8,8,message.begin()+8);
  put(message,16,rank,8);put(message,24,ranks,8);
  unsigned count=0;
  return HMAC(EVP_sha256(),id.data()+16,32,message.data(),message.size(),out.data(),&count)&&
    count==out.size()&&nonzero(out);
}
std::array<std::uint8_t,16> marker(std::string_view t,std::uint64_t seq){
  std::array<std::uint8_t,16> b{};tag(b,t);put(b,8,seq,8);return b;
}
IoStatus expect(TlsStream& s,std::string_view t,std::uint64_t seq){
  std::array<std::uint8_t,16> b{};auto io=s.read_exact(b);
  return io!=IoStatus::ok?io:b==marker(t,seq)?IoStatus::ok:IoStatus::invalid_frame;
}
struct Shape {std::uint64_t input=0,output=0;std::size_t tile=0;};
std::optional<Shape> shape(DistributedRequest req,std::size_t ranks,std::size_t rank){
  if(req.op==distributed_split_control_op){
    if(!ranks||ranks>collective_rank_limit||rank>=ranks||req.root||req.source||req.type!=DistributedType::u8||req.reduction!=DistributedReduction::sum||!valid_split_control(req.bytes))return {};
    return Shape{req.bytes,req.bytes*ranks,static_cast<std::size_t>(req.bytes)};
  }
  const bool peer=distributed_peer_op(req.op);
  if(!ranks||ranks>collective_rank_limit||rank>=ranks||!req.bytes||req.root>=ranks||
     (peer?req.root==rank:(req.op&&req.root))||
     (req.op==distributed_cycle_op?(req.source>=ranks||req.source==rank||req.source==req.root):req.source!=0)||
     !distributed_request_supported(req.type,req.op,req.reduction))return {};
  const auto element=distributed_width(req.type,req.op);
  if(req.bytes%element)return {};
  if((req.op==1||req.op==3)&&req.bytes>std::numeric_limits<std::uint64_t>::max()/ranks)return {};
  const auto factor=req.op==distributed_cycle_op?ranks:req.op==distributed_exchange_op?std::size_t{2}:
    peer||req.op==0?std::size_t{1}:req.op==3?ranks*ranks:ranks;
  auto tile=distributed_round_budget/factor;
  tile-=tile%element;
  return Shape{req.op==distributed_recv_op?0:req.op==0?(rank==req.root?req.bytes:0):req.op==3?req.bytes*ranks:req.bytes,
    req.op==distributed_send_op?0:req.op==1?req.bytes*ranks:req.bytes,tile};
}
std::array<std::uint8_t,24> tile_marker(std::string_view t,std::uint64_t seq,std::uint64_t offset){
  std::array<std::uint8_t,24> b{};tag(b,t);put(b,8,seq,8);put(b,16,offset,8);return b;
}
IoStatus expect_tile(TlsStream& s,std::string_view t,std::uint64_t seq,std::uint64_t offset){
  std::array<std::uint8_t,24> b{};auto io=s.read_exact(b);
  return io!=IoStatus::ok?io:b==tile_marker(t,seq,offset)?IoStatus::ok:IoStatus::invalid_frame;
}
std::array<std::uint8_t,48> request_wire(DistributedRequest req,std::uint64_t seq){
  std::array<std::uint8_t,48> b{};tag(b,round_tag);put(b,8,seq,8);
  put(b,16,req.op,4);put(b,20,req.root,4);put(b,24,req.bytes,8);
  put(b,32,static_cast<std::uint32_t>(req.type),4);
  put(b,36,static_cast<std::uint32_t>(req.reduction),4);
  put(b,40,req.source,4);return b;
}
bool valid_message(DistributedPeerMessage m,std::size_t rank,std::size_t ranks){
  const auto width=distributed_width(m.type,distributed_send_op);
  return m.peer<ranks&&m.peer!=rank&&m.type!=DistributedType::legacy&&width&&m.bytes&&m.bytes%width==0;
}
std::array<std::uint8_t,24> message_wire(DistributedPeerMessage m,bool half=false){
  std::array<std::uint8_t,24> b{};
  put(b,0,m.send?1:0,4);put(b,4,m.peer,4);put(b,8,static_cast<std::uint32_t>(m.type),4);
  put(b,12,half?1:0,4);put(b,16,m.bytes,8);return b;
}
std::array<std::uint8_t,40> batch_command(std::string_view kind,std::uint64_t seq,
    std::size_t index=0,std::uint64_t offset=0,std::uint64_t bytes=0,bool half=false){
  std::array<std::uint8_t,40> b{};tag(b,kind);put(b,8,seq,8);put(b,16,index,4);
  put(b,20,half?1:0,4);put(b,24,offset,8);put(b,32,bytes,8);return b;
}
// Anti-diagonals preserve ascending source order at every destination
// and ascending destination order at every source. Reciprocal edges
// are separated by orientation, leaving pairwise-disjoint rank owners
// within each bounded wave (including a possible local contribution).
struct ScatterEdge {std::size_t src=0,dst=0;};
struct ScatterWave {std::array<ScatterEdge,distributed_scatter_parallelism> edges{};std::size_t used=0;};
std::vector<ScatterWave> scatter_schedule(std::size_t ranks,bool parallel){
  std::vector<ScatterWave> waves;
  if(!parallel){
    for(std::size_t src=0;src<ranks;++src)for(std::size_t dst=0;dst<ranks;++dst){
      ScatterWave w;w.edges[0]={src,dst};w.used=1;waves.push_back(w);
    }
    return waves;
  }
  for(std::size_t diagonal=0;diagonal<2*ranks-1;++diagonal)for(unsigned direction=0;direction<2;++direction){
    ScatterWave w;
    for(std::size_t src=0;src<ranks&&src<=diagonal;++src){
      const auto dst=diagonal-src;
      if(dst>=ranks||((src>dst)?1u:0u)!=direction)continue;
      w.edges[w.used++]={src,dst};
      if(w.used==w.edges.size()){waves.push_back(w);w.used=0;}
    }
    if(w.used)waves.push_back(w);
  }
  return waves;
}
// A contiguous stripe of at most ranks * 1 MiB. Split in FP32
// elements, permitting empty owners on the final short stripe.
struct ReduceStripe {
  std::uint64_t base,remaining,chunk;
  ReduceStripe(std::uint64_t off,std::uint64_t bytes,std::size_t ranks,std::size_t width=4,std::size_t cap=distributed_gpu_reduce_tile)
    :base(off),remaining(bytes-off),chunk(std::min<std::uint64_t>(cap,
       ((remaining/width)/ranks+bool((remaining/width)%ranks))*width)){}
  std::uint64_t offset(std::size_t rank)const{return base+std::min(remaining,chunk*rank);}
  std::size_t count(std::size_t rank)const{return static_cast<std::size_t>(std::min(chunk,remaining-std::min(remaining,chunk*rank)));}
  std::uint64_t size(std::size_t ranks)const{return std::min(remaining,chunk*ranks);}
};
// Each directed ring edge is visited once per step. Colour by
// parity, isolate an odd wrap edge; no two active RPCs share a rank.
std::vector<ScatterWave> ring_schedule(std::size_t ranks){
  std::vector<ScatterWave> waves;
  const auto paired=ranks-ranks%2;
  for(std::size_t colour=0;colour<2;++colour){
    ScatterWave w;
    for(std::size_t src=colour;src<paired;src+=2){
      w.edges[w.used++]={src,(src+1)%ranks};
      if(w.used==w.edges.size()){waves.push_back(w);w.used=0;}
    }
    if(w.used)waves.push_back(w);
  }
  if(paired!=ranks){ScatterWave w;w.edges[0]={ranks-1,0};w.used=1;waves.push_back(w);}
  return waves;
}
// Binomial reduction tree and its reverse broadcast. Each level
// consists of disjoint edges and is split into bounded RPC waves.
std::vector<ScatterWave> tree_schedule(std::size_t ranks,bool distribution){
  std::vector<ScatterWave> waves;
  for(std::size_t stride=1;stride<ranks;stride*=2){
    ScatterWave w;
    for(std::size_t dst=0;dst+stride<ranks;dst+=2*stride){
      w.edges[w.used++]={dst+stride,dst};
      if(w.used==w.edges.size()){waves.push_back(w);w.used=0;}
    }
    if(w.used)waves.push_back(w);
  }
  if(distribution){
    std::reverse(waves.begin(),waves.end());
    for(auto& w:waves)for(std::size_t k=0;k<w.used;++k)std::swap(w.edges[k].src,w.edges[k].dst);
  }
  return waves;
}
// Both coordinator and clients derive the same schedule from the
// authenticated directory table. No rank IDs or tensor offsets change.
template<class Dirs> bool topology_link(const Dirs& dirs,std::size_t a,std::size_t b){
  return a!=b&&(get(dirs[a],8,8)&peer_bit(get(dirs[b],0,8)))&&
    (get(dirs[b],8,8)&peer_bit(get(dirs[a],0,8)));
}
struct RingOrder {
  std::vector<std::size_t> ranks,position;
  bool valid=false;
  std::size_t owner(std::size_t src,std::size_t step,bool distribution)const{
    return ranks[(position[src]+ranks.size()-step-(distribution?0:1))%ranks.size()];
  }
};
template<class Dirs> RingOrder topology_ring(const Dirs& dirs,std::size_t n,bool adaptive){
  RingOrder order;order.ranks.resize(n);order.position.resize(n);
  for(std::size_t i=0;i<n;++i)order.ranks[i]=order.position[i]=i;
  auto valid=[&]{for(std::size_t i=0;i<n;++i)if(!topology_link(dirs,order.ranks[i],order.ranks[(i+1)%n]))return false;return true;};
  order.valid=valid();
  if(order.valid||!adaptive)return order;
  // Bounded deterministic search: least remaining degree first, then
  // rank number. Avoid exponential admission work on sparse graphs.
  std::size_t budget=8192;
  std::vector<bool> used(n);used[0]=true;order.ranks[0]=0;
  auto search=[&](auto&& self,std::size_t at)->bool{
    if(!budget)return false;
    --budget;
    if(at==n)return topology_link(dirs,order.ranks[n-1],0);
    std::vector<std::pair<std::size_t,std::size_t>> candidates;
    for(std::size_t i=1;i<n;++i)if(!used[i]&&topology_link(dirs,order.ranks[at-1],i)){
      std::size_t degree=0;
      for(std::size_t j=0;j<n;++j)if((!used[j]||j==0)&&topology_link(dirs,i,j))++degree;
      candidates.emplace_back(degree,i);
    }
    std::sort(candidates.begin(),candidates.end());
    for(const auto& [degree,i]:candidates){
      if(!budget)break;
      if(!degree)continue;
      used[i]=true;order.ranks[at]=i;
      if(self(self,at+1))return true;
      used[i]=false;
    }
    return false;
  };
  order.valid=search(search,1);
  if(order.valid)for(std::size_t i=0;i<n;++i)order.position[order.ranks[i]]=i;
  return order;
}
std::vector<ScatterWave> ordered_ring_schedule(const RingOrder& order){
  auto waves=ring_schedule(order.ranks.size());
  for(auto& w:waves)for(std::size_t k=0;k<w.used;++k){
    w.edges[k].src=order.ranks[w.edges[k].src];w.edges[k].dst=order.ranks[w.edges[k].dst];
  }
  return waves;
}
struct TreePlan {std::vector<ScatterWave> waves;bool valid=false;};
template<class Dirs> TreePlan topology_tree(const Dirs& dirs,std::size_t n,bool adaptive){
  TreePlan plan{tree_schedule(n,false),true};
  for(const auto& w:plan.waves)for(std::size_t k=0;k<w.used;++k)
    if(!topology_link(dirs,w.edges[k].src,w.edges[k].dst))plan.valid=false;
  if(plan.valid||!adaptive)return plan;
  // Root zero, shortest-hop BFS; retain deterministic rank order.
  std::vector<std::size_t> parent(n,n),depth(n),queue{0};parent[0]=0;
  for(std::size_t at=0;at<queue.size();++at){
    const auto src=queue[at];
    for(std::size_t dst=1;dst<n;++dst)if(parent[dst]==n&&topology_link(dirs,src,dst)){
      parent[dst]=src;depth[dst]=depth[src]+1;queue.push_back(dst);
    }
  }
  plan.waves.clear();plan.valid=queue.size()==n;
  if(!plan.valid)return plan;
  // Leaves first. Split siblings into separate waves to preserve
  // exclusive RPC ownership and deterministic accumulation order.
  for(std::size_t level=depth[queue.back()];level>0;--level){
    std::vector<ScatterWave> waves;
    for(std::size_t child=1;child<n;++child)if(depth[child]==level){
      bool placed=false;
      for(auto& w:waves){
        if(w.used==w.edges.size())continue;
        bool conflict=false;
        for(std::size_t k=0;k<w.used;++k)
          if(w.edges[k].dst==parent[child])conflict=true;
        if(!conflict){w.edges[w.used++]={child,parent[child]};placed=true;break;}
      }
      if(!placed){ScatterWave w;w.edges[0]={child,parent[child]};w.used=1;waves.push_back(w);}
    }
    plan.waves.insert(plan.waves.end(),waves.begin(),waves.end());
  }
  return plan;
}
std::vector<ScatterWave> reverse_tree(std::vector<ScatterWave> waves){
  std::reverse(waves.begin(),waves.end());
  for(auto& w:waves)for(std::size_t k=0;k<w.used;++k)std::swap(w.edges[k].src,w.edges[k].dst);
  return waves;
}
float load_f32(ConstBytes b,std::size_t at){
  std::uint32_t bits=0;for(unsigned i=0;i<4;++i)bits|=std::uint32_t(b[at+i])<<(8*i);
  return std::bit_cast<float>(bits);
}
void store_f32(Bytes b,std::size_t at,float v){
  auto bits=std::bit_cast<std::uint32_t>(v);
  for(unsigned i=0;i<4;++i)b[at+i]=static_cast<std::uint8_t>(bits>>(8*i));
}
static_assert(sizeof(float)==4&&std::numeric_limits<float>::is_iec559);
static_assert(sizeof(double)==8&&std::numeric_limits<double>::is_iec559);
double load_f64(ConstBytes b,std::size_t at){
  std::uint64_t bits=0;for(unsigned i=0;i<8;++i)bits|=std::uint64_t(b[at+i])<<(8*i);
  return std::bit_cast<double>(bits);
}
void store_f64(Bytes b,std::size_t at,double v){
  auto bits=std::bit_cast<std::uint64_t>(v);
  for(unsigned i=0;i<8;++i)b[at+i]=static_cast<std::uint8_t>(bits>>(8*i));
}
// Reference floating semantics: rank-ordered arithmetic, MAX/MIN
// ignore a single NaN and explicitly choose signed zero on equal zero.
template<class F> F combine(F a,F b,DistributedReduction op){
  switch(op){
    case DistributedReduction::sum:case DistributedReduction::avg:return a+b;
    case DistributedReduction::prod:return a*b;
    case DistributedReduction::max:
      if(std::isnan(a))return b;
      if(std::isnan(b))return a;
      if(a==F{0}&&b==F{0})return std::signbit(a)&&std::signbit(b)?-F{0}:F{0};
      return a>b?a:b;
    case DistributedReduction::min:
      if(std::isnan(a))return b;
      if(std::isnan(b))return a;
      if(a==F{0}&&b==F{0})return std::signbit(a)||std::signbit(b)?-F{0}:F{0};
      return a<b?a:b;
  }
  return std::numeric_limits<F>::quiet_NaN();
}
bool integer_type(DistributedType type)noexcept{
  switch(type){
    case DistributedType::i8:case DistributedType::u8:
    case DistributedType::i32:case DistributedType::u32:
    case DistributedType::i64:case DistributedType::u64:return true;
    default:return false;
  }
}
bool signed_type(DistributedType type)noexcept{
  return type==DistributedType::i8||type==DistributedType::i32||type==DistributedType::i64;
}
std::uint64_t load_integer(ConstBytes b,std::size_t at,unsigned element){
  std::uint64_t value=0;
  for(unsigned i=0;i<element;++i)value|=std::uint64_t(b[at+i])<<(8*i);
  return value;
}
void store_integer(Bytes b,std::size_t at,unsigned element,std::uint64_t value){
  for(unsigned i=0;i<element;++i)b[at+i]=static_cast<std::uint8_t>(value>>(8*i));
}
// At most 64 rank values: two unsigned limbs suffice for the exact
// magnitude sum. No __int128 dependency (MSVC), signed overflow or
// lossy floating-point conversion. Divide in base 2^32; hi < divisor.
struct WideMagnitude {
  std::uint64_t hi=0,lo=0;
  void add(std::uint64_t v)noexcept{
    auto before=lo;lo+=v;hi+=lo<before;
  }
  bool less(WideMagnitude b)const noexcept{
    return hi<b.hi||(hi==b.hi&&lo<b.lo);
  }
  WideMagnitude minus(WideMagnitude b)const noexcept{
    return {hi-b.hi-(lo<b.lo),lo-b.lo};
  }
  std::uint64_t divide(unsigned divisor)const noexcept{
    const auto upper=(hi<<32)|(lo>>32);
    const auto qhi=upper/divisor;
    const auto lower=((upper%divisor)<<32)|(lo&0xffffffffu);
    return (qhi<<32)|(lower/divisor);
  }
};
std::uint64_t reduce_integer(ConstBytes b,std::size_t at,std::size_t stride,
    std::size_t ranks,DistributedType type,DistributedReduction red){
  const auto element=distributed_width(type,2);
  const auto mask=std::numeric_limits<std::uint64_t>::max()>>(64-8*element);
  const auto sign=signed_type(type)?std::uint64_t{1}<<(8*element-1):0;
  if(red==DistributedReduction::avg){
    WideMagnitude positive{},negative{};
    for(std::size_t i=0;i<ranks;++i){
      auto v=load_integer(b,i*stride+at,element);
      if(v&sign)negative.add((std::uint64_t{0}-v)&mask);
      else positive.add(v);
    }
    const bool neg=positive.less(negative);
    const auto magnitude=(neg?negative.minus(positive):positive.minus(negative)).divide(static_cast<unsigned>(ranks));
    return (neg?std::uint64_t{0}-magnitude:magnitude)&mask;
  }
  auto value=load_integer(b,at,element);
  for(std::size_t i=1;i<ranks;++i){
    const auto v=load_integer(b,i*stride+at,element);
    switch(red){
      case DistributedReduction::sum:value=(value+v)&mask;break;
      case DistributedReduction::prod:value=(value*v)&mask;break;
      // Flipping the sign bit maps two's-complement signed order to
      // unsigned order without implementation-defined signed casts.
      case DistributedReduction::max:if((value^sign)<(v^sign))value=v;break;
      case DistributedReduction::min:if((value^sign)>(v^sign))value=v;break;
      case DistributedReduction::avg:break;
    }
  }
  return value;
}
std::uint16_t load16(ConstBytes b,std::size_t at){
  return static_cast<std::uint16_t>(b[at]|(std::uint16_t(b[at+1])<<8));
}
void store16(Bytes b,std::size_t at,std::uint16_t v){
  b[at]=static_cast<std::uint8_t>(v);b[at+1]=static_cast<std::uint8_t>(v>>8);
}
float decode_half(std::uint16_t h){
  auto sign=std::uint32_t(h&0x8000)<<16;
  auto exp=std::uint32_t(h>>10)&31,frac=std::uint32_t(h&1023);
  if(exp==31)return std::bit_cast<float>(sign|0x7f800000u|(frac?0x400000u:0u));
  if(!exp){
    if(!frac)return std::bit_cast<float>(sign);
    int e=-14;
    while(!(frac&1024)){frac<<=1;--e;}
    return std::bit_cast<float>(sign|(std::uint32_t(e+127)<<23)|((frac&1023)<<13));
  }
  return std::bit_cast<float>(sign|((exp+112)<<23)|(frac<<13));
}
// Integer round-to-nearest ties-to-even independent of host conversion
// instructions. Handle subnormal, overflow, signed zero and quiet NaN.
std::uint32_t round_shift(std::uint32_t v,unsigned shift){
  auto q=v>>shift,mask=(std::uint32_t{1}<<shift)-1,half=std::uint32_t{1}<<(shift-1);
  auto rem=v&mask;return q+(rem>half||(rem==half&&(q&1)));
}
std::uint16_t encode_half(float f){
  auto bits=std::bit_cast<std::uint32_t>(f);
  auto sign=static_cast<std::uint16_t>((bits>>16)&0x8000);
  auto exp=(bits>>23)&255,frac=bits&0x7fffff;
  if(exp==255)return static_cast<std::uint16_t>(sign|(frac?0x7e00:0x7c00));
  if(!exp)return sign;
  int e=int(exp)-127;
  if(e>15)return static_cast<std::uint16_t>(sign|0x7c00);
  if(e<-25)return sign;
  if(e<-14)return static_cast<std::uint16_t>(sign|round_shift(frac|0x800000u,unsigned(-e-1)));
  return static_cast<std::uint16_t>(sign|((std::uint32_t(e+15)<<10)+round_shift(frac,13)));
}
float load_sum(ConstBytes b,std::size_t at,DistributedType type){
  if(type==DistributedType::e4m3||type==DistributedType::e5m2)
    return decode_fp8(b[at],type==DistributedType::e4m3?Fp8Format::e4m3:Fp8Format::e5m2);
  if(type==DistributedType::f16)return decode_half(load16(b,at));
  if(type==DistributedType::bf16)return std::bit_cast<float>(std::uint32_t(load16(b,at))<<16);
  return load_f32(b,at);
}
void store_sum(Bytes b,std::size_t at,float value,DistributedType type){
  if(type==DistributedType::e4m3||type==DistributedType::e5m2){
    b[at]=encode_fp8(value,type==DistributedType::e4m3?Fp8Format::e4m3:Fp8Format::e5m2);return;
  }
  if(type==DistributedType::f16){store16(b,at,encode_half(value));return;}
  if(type==DistributedType::bf16){
    const auto bits=std::bit_cast<std::uint32_t>(value);
    const bool nan=(bits&0x7f800000u)==0x7f800000u&&(bits&0x7fffffu);
    store16(b,at,static_cast<std::uint16_t>(nan?((bits>>16)|0x40u):((bits+0x7fffu+((bits>>16)&1u))>>16)));
    return;
  }
  store_f32(b,at,value);
}
}
std::unique_ptr<DistributedRank> DistributedRank::connect(std::string_view address,std::uint16_t port,
    const TlsConfig& tls,std::size_t rank,std::size_t ranks,const DistributedTicket& ticket,TcpDeadline d,IoStatus& io,
    std::shared_ptr<const IoCancellation> cancel,bool peer_window,bool cycle_window,bool batch_window,bool adaptive_tile,bool adaptive_batch,bool direct_peer,bool direct_reuse,bool direct_batch,bool direct_cycle,bool cycle_stage,bool gpu_reduce,bool direct_scatter,bool scatter_parallel,bool direct_gather,bool direct_allreduce,bool ring_allreduce,bool tree_allreduce,bool topology,bool narrow_reduce,bool narrow_direct,bool narrow_partial,bool fp8_reduce,bool fp8_direct,bool fp8_partial,bool fp64_reduce,bool extrema,bool narrow_extrema,bool arithmetic,bool narrow_arithmetic,bool integer_reduce,bool integer_average,bool integer_topology,bool float_topology){
  io=IoStatus::invalid_frame;
  if(tls.role!=TlsRole::client||!ranks||ranks>collective_rank_limit||rank>=ranks||!nonzero(ticket))return {};
  try{
    if(cancel&&cancel->requested()){io=IoStatus::error;return {};}
    auto tcp=cancel?connect_tcp(address,port,d,[&]{return !cancel->requested();},std::chrono::milliseconds(20)):connect_tcp(address,port,d);
    io=tcp.status;if(io!=IoStatus::ok)return {};
    tcp.stream->set_cancellation(std::move(cancel));
    auto config=tls;config.distributed_window=true;config.distributed_peer_window=peer_window;config.distributed_cycle_window=peer_window&&cycle_window;config.distributed_batch_window=peer_window&&cycle_window&&batch_window;config.distributed_adaptive_tile=config.distributed_batch_window&&adaptive_tile;config.distributed_adaptive_batch=config.distributed_adaptive_tile&&adaptive_batch;config.distributed_direct_peer=config.distributed_adaptive_batch&&direct_peer;config.distributed_direct_reuse=config.distributed_direct_peer&&direct_reuse;config.distributed_direct_batch=config.distributed_direct_reuse&&direct_batch;config.distributed_direct_cycle=config.distributed_direct_batch&&direct_cycle;config.distributed_cycle_stage=config.distributed_direct_cycle&&cycle_stage;config.distributed_gpu_reduce=config.distributed_cycle_stage&&gpu_reduce;config.distributed_direct_scatter=config.distributed_gpu_reduce&&direct_scatter;config.distributed_scatter_parallel=config.distributed_direct_scatter&&scatter_parallel;config.distributed_direct_gather=config.distributed_scatter_parallel&&direct_gather;config.distributed_direct_allreduce=config.distributed_direct_gather&&direct_allreduce;config.distributed_ring_allreduce=config.distributed_direct_allreduce&&ring_allreduce;config.distributed_tree_allreduce=config.distributed_ring_allreduce&&tree_allreduce;config.distributed_topology=config.distributed_tree_allreduce&&topology;config.distributed_narrow_reduce=config.distributed_topology&&narrow_reduce;config.distributed_narrow_direct=config.distributed_narrow_reduce&&narrow_direct;config.distributed_narrow_partial=config.distributed_narrow_direct&&narrow_partial;config.distributed_fp8_reduce=config.distributed_narrow_partial&&fp8_reduce;config.distributed_fp8_direct=config.distributed_fp8_reduce&&fp8_direct;config.distributed_fp8_partial=config.distributed_fp8_direct&&fp8_partial;config.distributed_fp64_reduce=config.distributed_fp8_partial&&fp64_reduce;config.distributed_extrema=config.distributed_fp64_reduce&&extrema;config.distributed_narrow_extrema=config.distributed_extrema&&narrow_extrema;config.distributed_arithmetic=config.distributed_narrow_extrema&&arithmetic;config.distributed_narrow_arithmetic=config.distributed_arithmetic&&narrow_arithmetic;config.distributed_integer_reduce=config.distributed_narrow_arithmetic&&integer_reduce;config.distributed_integer_average=config.distributed_integer_reduce&&integer_average;config.distributed_integer_topology=config.distributed_integer_average&&integer_topology;config.distributed_float_topology=config.distributed_integer_topology&&float_topology;
    auto stream=TlsStream::authenticate(std::move(tcp.stream),config,d,io);if(!stream)return {};
    std::array<std::uint8_t,48> b{};tag(b,join_tag);put(b,8,rank,4);put(b,12,ranks,4);
    std::copy(ticket.begin(),ticket.end(),b.begin()+16);
    io=stream->write_exact(b);OPENSSL_cleanse(b.data()+16,ticket.size());
    if(io!=IoStatus::ok)return {};
    std::array<std::uint8_t,16> joined{};
    io=stream->read_exact(joined);if(io!=IoStatus::ok)return {};
    const bool float_topology_group=stream->distributed_float_topology()&&joined==marker(float_topology_joined_tag,0);
    const bool integer_topology_group=float_topology_group||(stream->distributed_integer_topology()&&joined==marker(integer_topology_joined_tag,0));
    const bool integer_average_group=integer_topology_group||(stream->distributed_integer_average()&&joined==marker(integer_average_joined_tag,0));
    const bool integer_reduce_group=integer_average_group||(stream->distributed_integer_reduce()&&joined==marker(integer_reduce_joined_tag,0));
    const bool narrow_arithmetic_group=integer_reduce_group||(stream->distributed_narrow_arithmetic()&&joined==marker(narrow_arithmetic_joined_tag,0));
    const bool arithmetic_group=narrow_arithmetic_group||(stream->distributed_arithmetic()&&joined==marker(arithmetic_joined_tag,0));
    const bool narrow_extrema_group=arithmetic_group||(stream->distributed_narrow_extrema()&&joined==marker(narrow_extrema_joined_tag,0));
    const bool extrema_group=narrow_extrema_group||(stream->distributed_extrema()&&joined==marker(extrema_joined_tag,0));
    const bool fp64_reduce_group=extrema_group||(stream->distributed_fp64_reduce()&&joined==marker(fp64_reduce_joined_tag,0));
    const bool fp8_partial_group=fp64_reduce_group||(stream->distributed_fp8_partial()&&joined==marker(fp8_partial_joined_tag,0));
    const bool fp8_direct_group=fp8_partial_group||(stream->distributed_fp8_direct()&&joined==marker(fp8_direct_joined_tag,0));
    const bool fp8_reduce_group=fp8_direct_group||(stream->distributed_fp8_reduce()&&joined==marker(fp8_reduce_joined_tag,0));
    const bool narrow_partial_group=fp8_reduce_group||(stream->distributed_narrow_partial()&&joined==marker(narrow_partial_joined_tag,0));
    const bool narrow_direct_group=narrow_partial_group||(stream->distributed_narrow_direct()&&joined==marker(narrow_direct_joined_tag,0));
    const bool narrow_group=narrow_direct_group||(stream->distributed_narrow_reduce()&&joined==marker(narrow_reduce_joined_tag,0));
    const bool topology_group=narrow_group||(stream->distributed_topology()&&joined==marker(topology_joined_tag,0));
    const bool tree_group=topology_group||(stream->distributed_tree_allreduce()&&joined==marker(tree_joined_tag,0));
    const bool ring_group=tree_group||(stream->distributed_ring_allreduce()&&joined==marker(ring_joined_tag,0));
    const bool allreduce_group=ring_group||(stream->distributed_direct_allreduce()&&joined==marker(allreduce_joined_tag,0));
    const bool gather_group=allreduce_group||(stream->distributed_direct_gather()&&joined==marker(gather_joined_tag,0));
    const bool scatter_parallel_group=gather_group||(stream->distributed_scatter_parallel()&&joined==marker(scatter_parallel_joined_tag,0));
    const bool scatter_group=scatter_parallel_group||(stream->distributed_direct_scatter()&&joined==marker(scatter_joined_tag,0));
    const bool gpu_reduce_group=scatter_group||(stream->distributed_gpu_reduce()&&joined==marker(gpu_reduce_joined_tag,0));
    const bool cycle_stage_group=gpu_reduce_group||(stream->distributed_cycle_stage()&&joined==marker(cycle_stage_joined_tag,0));
    const bool direct_cycle_group=cycle_stage_group||(stream->distributed_direct_cycle()&&joined==marker(direct_cycle_joined_tag,0));
    const bool direct_batch_group=direct_cycle_group||(stream->distributed_direct_batch()&&joined==marker(direct_batch_joined_tag,0));
    const bool reuse_group=direct_batch_group||(stream->distributed_direct_reuse()&&joined==marker(reuse_joined_tag,0));
    const bool direct_group=reuse_group||(stream->distributed_direct_peer()&&joined==marker(direct_joined_tag,0));
    const bool adaptive_batch_group=direct_group||(stream->distributed_adaptive_batch()&&joined==marker(adaptive_batch_joined_tag,0));
    const bool adaptive_group=adaptive_batch_group||(stream->distributed_adaptive_tile()&&joined==marker(adaptive_tile_joined_tag,0));
    const bool batch_group=adaptive_group||(stream->distributed_batch_window()&&joined==marker(batch_window_joined_tag,0));
    const bool cycle_group=batch_group||(stream->distributed_cycle_window()&&joined==marker(cycle_window_joined_tag,0));
    const bool peer_group=cycle_group||(stream->distributed_peer_window()&&joined==marker(peer_window_joined_tag,0));
    const bool window=peer_group||(stream->distributed_window()&&joined==marker(window_joined_tag,0));
    if(!window&&joined!=marker(joined_tag,0)){io=IoStatus::invalid_frame;return {};}
    return std::unique_ptr<DistributedRank>(new DistributedRank(std::move(stream),rank,ranks,window,peer_group,cycle_group,batch_group,adaptive_group,adaptive_batch_group,direct_group,reuse_group,direct_batch_group,direct_cycle_group,cycle_stage_group,gpu_reduce_group,scatter_group,scatter_parallel_group,gather_group,allreduce_group,ring_group,tree_group,topology_group,narrow_group,narrow_direct_group,narrow_partial_group,fp8_reduce_group,fp8_direct_group,fp8_partial_group,fp64_reduce_group,extrema_group,narrow_extrema_group,arithmetic_group,narrow_arithmetic_group,integer_reduce_group,integer_average_group,integer_topology_group,float_topology_group));
  }catch(...){io=IoStatus::error;return {};}
}
IoStatus DistributedRank::split_control(ConstBytes input,Bytes output,TcpDeadline d){
  if(!valid_split_control(input.size())||output.size()!=input.size()*ranks_)return IoStatus::invalid_frame;
  return submit({distributed_split_control_op,input.size(),0,DistributedType::u8},input,output,d);
}
IoStatus DistributedRank::submit(DistributedRequest req,ConstBytes input,Bytes output,TcpDeadline d){
  return submit_progress(req,input,output,d).io;
}
DistributedProgress DistributedRank::submit_progress(DistributedRequest req,ConstBytes input,Bytes output,TcpDeadline d){
  auto sh=shape(req,ranks_,rank_);
  if(!stream_)return {IoStatus::closed};
  if(!sh||input.size()!=sh->input||output.size()!=sh->output){
    stream_.reset();return {IoStatus::invalid_frame};
  }
  // Avoid corrupting a future input tile through a partial alias.
  const auto a=reinterpret_cast<std::uintptr_t>(input.data()),b=reinterpret_cast<std::uintptr_t>(output.data());
  const bool overlap=!input.empty()&&!output.empty()&&(a<=b?b-a<input.size():a-b<output.size());
  const auto shard=rank_*req.bytes; // used only for validated gather/scatter
  if(overlap&&(((req.op<=2&&req.op!=1)||req.op==distributed_exchange_op||req.op==distributed_cycle_op)&&a!=b||
      req.op==distributed_split_control_op||
      (req.op==1&&(a<b||a-b!=shard))||
      (req.op==3&&(b<a||b-a!=shard)))){
    stream_.reset();return {IoStatus::invalid_frame};
  }
  try{
    return submit_tiles(req,[&](std::uint64_t off,Bytes dst){
      if(off>input.size()||dst.size()>input.size()-off)return false;
      std::copy_n(input.begin()+static_cast<std::size_t>(off),dst.size(),dst.begin());return true;
    },[&](std::uint64_t off,ConstBytes src){
      if(off>output.size()||src.size()>output.size()-off)return false;
      std::copy(src.begin(),src.end(),output.begin()+static_cast<std::size_t>(off));return true;
    },d);
  }catch(...){stream_.reset();return {IoStatus::error};}
}
DistributedProgress DistributedRank::submit_tiles(DistributedRequest req,const DistributedRead& read,
    const DistributedWrite& write,TcpDeadline d,const DistributedFinish& finish,
    const DistributedPackedRead& packed_read,const DistributedPackedWrite& packed_write,
    const DistributedPrefetchStop& stop_prefetch,bool output_window,const DistributedDirectPeer* direct,const DistributedGpuReduce* gpu_reduce,const DistributedDirectScatter* scatter){
  DistributedProgress result{};
  auto fail=[&](IoStatus io){stream_.reset();result.io=io;return result;};
  if(!stream_)return {IoStatus::closed};
  auto sh=shape(req,ranks_,rank_);
  if(!sh||(sh->input&&!read)||(sh->output&&!write)||sequence_==std::numeric_limits<std::uint64_t>::max())
    return fail(IoStatus::invalid_frame);
  try{
    const auto original_tile=static_cast<std::size_t>(std::min<std::uint64_t>(req.bytes,sh->tile));
    auto tile=original_tile;
    const auto element=distributed_width(req.type,req.op);
    const bool tune=adaptive_tile_group_&&req.op!=distributed_split_control_op&&output_window&&stop_prefetch;
    const bool half_offer=tune&&adaptive_tile_.propose(req.op,req.bytes,original_tile,element);
    const auto started=WindowTiming::Clock::now();
    const auto in_shards=req.op==3?ranks_:sh->input?std::size_t{1}:0;
    const auto out_shards=(req.op==1||req.op==distributed_split_control_op)?ranks_:sh->output?std::size_t{1}:0;
    // The packed read is bounded by the existing per-round shape budget.
    const auto scratch_shards=std::max<std::size_t>({1,out_shards,packed_read?in_shards:0});
    std::vector<std::uint8_t> scratch(tile*scratch_shards);
    bool pipeline=stop_prefetch&&in_shards&&(in_shards==1||packed_read)&&
      tile>=distributed_prefetch_min_tile&&req.bytes>tile;
    std::vector<std::uint8_t> next;
    if(pipeline){
      try{next.resize(scratch.size());}
      catch(const std::bad_alloc&){pipeline=false;}
    }
    auto load=[&](std::uint64_t off,std::size_t n,std::span<std::uint8_t> buf){
      if(in_shards>1)return packed_read(off,req.bytes,n,buf.first(n*in_shards));
      return read(off,buf.first(n));
    };
    // Exactly one worker per eligible phase, not one per tile.
    // Destroy it before either scratch buffer and the load closure.
    std::optional<TilePrefetch<decltype(load),DistributedPrefetchStop>> prefetch;
    bool prefetched=false,scheduled=false;
    stream_->set_deadline(d);
    // Request window mode only if all authenticated joins advertised it.
    // Reserve both scratch buffers before advertising (no fallback after ready).
    const bool peer_pair=req.op==distributed_send_op||req.op==distributed_recv_op||req.op==distributed_exchange_op;
    bool offer=window_group_&&output_window&&stop_prefetch&&(req.op<=3||(peer_pair&&peer_window_group_)||(req.op==distributed_cycle_op&&cycle_window_group_))&&
      req.bytes>tile&&tile>=distributed_prefetch_min_tile&&(in_shards<=1||packed_read);
    if(offer&&out_shards&&!adaptive_window_.offer(req.op,req.bytes,tile))offer=false;
    if(offer&&next.empty()){
      try{next.resize(scratch.size());}catch(const std::bad_alloc&){offer=false;}
    }
    const bool sending=req.op==distributed_send_op;
    const bool stage_offer=cycle_stage_group_&&req.op==distributed_cycle_op&&direct&&!direct->cycle_disjoint&&direct->cycle_stage;
    const bool cycle_offer=direct_cycle_group_&&req.op==distributed_cycle_op&&direct&&(direct->cycle_disjoint||stage_offer)&&
      direct->send&&direct->prepare&&direct->receive;
    const bool direct_offer=direct_peer_group_&&direct&&peer_bit(direct->directory.id)&&direct->directory.allowed&&
      !(direct->routes&~direct_mask)&&(cycle_offer||(sending?bool(direct->send):
        req.op==distributed_recv_op&&direct->prepare&&direct->receive));
    const bool gpu_offer=gpu_reduce_group_&&rank_==0&&ranks_>1&&(gpu_reduce_request(req)||(narrow_reduce_group_&&narrow_reduce_request(req))||(fp8_reduce_group_&&fp8_reduce_request(req))||(fp64_reduce_group_&&fp64_sum_request(req,2))||(extrema_group_&&extrema_request(req,2))||(narrow_extrema_group_&&narrow_extrema_request(req,2))||(arithmetic_group_&&arithmetic_request(req,2))||(narrow_arithmetic_group_&&narrow_arithmetic_request(req,2))||(integer_reduce_group_&&integer_reduce_request(req,2))||(integer_average_group_&&integer_average_request(req,2)))&&gpu_reduce&&
      gpu_reduce->begin&&gpu_reduce->add&&gpu_reduce->read;
    const bool scatter_offer=direct_scatter_group_&&ranks_>1&&(scatter_request(req)||(narrow_direct_group_&&narrow_scatter_request(req))||(fp8_direct_group_&&fp8_scatter_request(req))||(fp64_reduce_group_&&fp64_sum_request(req,3))||(extrema_group_&&extrema_request(req,3))||(narrow_extrema_group_&&narrow_extrema_request(req,3))||(arithmetic_group_&&arithmetic_request(req,3))||(narrow_arithmetic_group_&&narrow_arithmetic_request(req,3))||(integer_reduce_group_&&integer_reduce_request(req,3))||(integer_average_group_&&integer_average_request(req,3)))&&scatter&&
      peer_bit(scatter->directory.id)&&scatter->directory.allowed&&!(scatter->routes&~direct_mask)&&
      scatter->local&&scatter->send&&scatter->prepare&&scatter->receive&&scatter->commit;
    const bool gather_offer=direct_gather_group_&&ranks_>1&&gather_request(req)&&scatter&&
      peer_bit(scatter->directory.id)&&scatter->directory.allowed&&!(scatter->routes&~direct_mask)&&
      scatter->local&&scatter->send&&scatter->gather_prepare&&scatter->receive;
    const bool allreduce_offer=direct_allreduce_group_&&ranks_>1&&(gpu_reduce_request(req)||(narrow_direct_group_&&narrow_reduce_request(req))||(fp8_direct_group_&&fp8_reduce_request(req))||(fp64_reduce_group_&&fp64_sum_request(req,2))||(extrema_group_&&extrema_request(req,2))||(narrow_extrema_group_&&narrow_extrema_request(req,2))||(arithmetic_group_&&arithmetic_request(req,2))||(narrow_arithmetic_group_&&narrow_arithmetic_request(req,2))||(integer_reduce_group_&&integer_reduce_request(req,2))||(integer_average_group_&&integer_average_request(req,2)))&&scatter&&
      peer_bit(scatter->directory.id)&&scatter->directory.allowed&&!(scatter->routes&~direct_mask)&&
      scatter->local&&scatter->send&&scatter->prepare&&scatter->receive&&scatter->commit&&
      scatter->gather_prepare&&scatter->reduced_send&&scatter->gather_receive&&finish;
    const bool partial_offer=((narrow_partial_group_&&narrow_reduce_request(req))||(fp8_partial_group_&&fp8_reduce_request(req))||(integer_topology_group_&&integer_average_request(req,2))||(float_topology_group_&&narrow_float_topology_request(req)))&&allreduce_offer&&scatter->partial_prepare;
    const bool ring_offer=ring_allreduce_group_&&(gpu_reduce_request(req)||(fp64_reduce_group_&&fp64_sum_request(req,2))||(integer_topology_group_&&integer_reduce_request(req,2))||(float_topology_group_&&native_float_topology_request(req))||partial_offer)&&allreduce_offer&&scatter->ring_send&&scatter->ring_receive&&scatter->ring_advance;
    const bool tree_offer=tree_allreduce_group_&&allreduce_offer&&(gpu_reduce_request(req)||(fp64_reduce_group_&&fp64_sum_request(req,2))||(integer_topology_group_&&integer_reduce_request(req,2))||(float_topology_group_&&native_float_topology_request(req))||(partial_offer&&scatter->partial_receive))&&scatter->tree_enabled&&scatter->ring_send;
    auto wire=request_wire(req,sequence_);put(wire,44,(offer?1u:0u)|(half_offer?2u:0u)|(direct_offer?4u:0u)|(direct_offer&&stage_offer?8u:0u)|(gpu_offer?16u:0u)|(scatter_offer?32u:0u)|(gather_offer?64u:0u)|(allreduce_offer?128u:0u)|(ring_offer?256u:0u)|(tree_offer?512u:0u),4);
    auto io=stream_->write_exact(wire);if(io!=IoStatus::ok)return fail(io);
    std::array<std::uint8_t,16> ready{};
    io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
    if(ready==marker(scatter_probe_tag,sequence_)){
      if(!scatter_offer&&!gather_offer&&!allreduce_offer)return fail(IoStatus::invalid_frame);
      std::array<std::uint8_t,24> info{};
      const auto route_mask=scatter_parallel_group_&&scatter->probe&&scatter->reset&&scatter->select_reuse?
        direct_mask:direct_legacy_mask;
      put(info,0,scatter->directory.id,8);put(info,8,scatter->directory.allowed,8);put(info,16,scatter->routes&route_mask,8);
      io=stream_->write_exact(info);if(io!=IoStatus::ok)return fail(io);
      io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
      const bool ring=ready==marker(ring_ready_tag,sequence_);
      const bool tree=ready==marker(tree_ready_tag,sequence_);
      const bool allreduce=tree||ring||ready==marker(allreduce_ready_tag,sequence_);
      const bool gather=ready==marker(gather_ready_tag,sequence_);
      const bool parallel=allreduce||gather||ready==marker(scatter_parallel_ready_tag,sequence_);
      if((tree&&!tree_offer)||(ring&&!ring_offer)||(allreduce&&!allreduce_offer)||(gather&&!gather_offer)||(parallel&&!scatter_parallel_group_)||
         (!allreduce&&!gather&&(parallel||ready==marker(scatter_ready_tag,sequence_))&&!scatter_offer))return fail(IoStatus::invalid_frame);
      if(parallel||ready==marker(scatter_ready_tag,sequence_)){
        std::array<std::array<std::uint8_t,24>,collective_rank_limit> dirs{};
        std::uint64_t ids=0;
        for(std::size_t i=0;i<ranks_;++i){
          io=stream_->read_exact(dirs[i]);if(io!=IoStatus::ok)return fail(io);
          const auto bit=peer_bit(get(dirs[i],0,8));
          if(!bit||(ids&bit)||(get(dirs[i],16,8)&~std::uint64_t(parallel?direct_mask:direct_legacy_mask)))return fail(IoStatus::invalid_frame);
          ids|=bit;
        }
        if(dirs[rank_]!=info)return fail(IoStatus::invalid_frame);

        const auto ring_order=ring?topology_ring(dirs,ranks_,topology_group_):RingOrder{};
        const auto tree_plan=tree?topology_tree(dirs,ranks_,topology_group_):TreePlan{};
        if((ring&&!ring_order.valid)||(tree&&!tree_plan.valid))return fail(IoStatus::invalid_frame);
        if(!ring&&!tree)for(std::size_t i=0;i<ranks_;++i){
          const auto others=ids&~peer_bit(get(dirs[i],0,8));
          if((get(dirs[i],8,8)&others)!=others)return fail(IoStatus::invalid_frame);
        }
        const auto schedule=tree?tree_plan.waves:ring?ordered_ring_schedule(ring_order):scatter_schedule(ranks_,parallel);
        const auto broadcast=tree?reverse_tree(tree_plan.waves):std::vector<ScatterWave>{};
        std::array<bool,2> ring_probed{};
        const bool narrow_partial=(ring||tree)&&(narrow_reduce_request(req)||fp8_reduce_request(req)||integer_average_request(req,2)||narrow_float_topology_request(req));
        const auto phase_cap=integer_average_request(req,req.op)?integer_average_tile(req)/((ring||tree)?2:1):fp8_storage(req.type)?(narrow_partial?distributed_fp8_partial_tile:distributed_fp8_reduce_tile):narrow_partial?distributed_narrow_partial_tile:distributed_gpu_reduce_tile;
        while(result.completed<req.bytes){
          const auto base=result.completed;
          const auto tile_count=static_cast<std::size_t>(std::min<std::uint64_t>(phase_cap,req.bytes-base));
          const ReduceStripe stripe(base,req.bytes,ranks_,distributed_width(req.type,req.op),phase_cap);
          auto phase=[&](bool distribution)->IoStatus{
          if(tree&&!distribution&&!scatter->local(base,tile_count,true))return IoStatus::error;
          if(ring&&!distribution){
            const auto owner=ring_order.owner(rank_,0,false);
            if(stripe.count(owner)&&!scatter->local(stripe.offset(owner),stripe.count(owner),true))return IoStatus::error;
            if(!stripe.count(owner)&&!scatter->ring_advance(0))return IoStatus::error;
          }
          const auto steps=ring?ranks_-1:std::size_t{1};
          for(std::size_t step=0;step<steps;++step){
          // All contributions are visited in rank order. A rank owns
          // exactly one RPC at a time, even for the local contribution.
          for(const auto& wave:(tree&&distribution?broadcast:schedule))for(std::size_t edge=0;edge<wave.used;++edge){
            const auto [src,dst]=wave.edges[edge];
            if(rank_!=src&&rank_!=dst)continue;
            if(allreduce&&distribution&&src==dst)continue;
            const auto owner=ring?ring_order.owner(src,step,distribution):distribution?src:dst;
            const auto off=allreduce&&!tree?stripe.offset(owner):base;
            const auto count=allreduce&&!tree?stripe.count(owner):tile_count;
            if(!count)continue;
            const auto kind=src==dst?scatter_local_tag:rank_==src?scatter_send_tag:scatter_recv_tag;
            const auto index=rank_==src?dst:src;
            std::array<std::uint8_t,40> cmd{};
            io=stream_->read_exact(cmd);if(io!=IoStatus::ok)return io;
            if(cmd!=batch_command(kind,sequence_,index,off,count))return IoStatus::invalid_frame;
            if(src==dst){
              if(distribution)result.write_uncertain=true;
              if(!scatter->local(allreduce?off:dst*req.bytes+off,count,src==0))return IoStatus::error;
            }else{
              const bool outgoing=rank_==src;
              const auto peer=get(dirs[index],0,8);
              const bool reuse=parallel&&(get(dirs[src],16,8)&get(dirs[dst],16,8)&direct_reuse);
              if(reuse){
                if(!scatter->probe||!scatter->reset||!scatter->select_reuse)return IoStatus::invalid_frame;
                // Recover only before the first tile on this directed edge.
                // The two endpoints probe concurrently after the command.
                if(ring?!ring_probed[outgoing?1:0]:!base){
                  const auto state=scatter->probe(peer,outgoing);
                  if(state<0||state>1)return IoStatus::error;
                  const std::array<std::uint8_t,1> probe{static_cast<std::uint8_t>(state)};
                  io=stream_->write_exact(probe);if(io!=IoStatus::ok)return io;
                  std::array<std::uint8_t,16> gate{};
                  io=stream_->read_exact(gate);if(io!=IoStatus::ok)return io;
                  if(gate==marker(reuse_reset_tag,sequence_)){
                    if(!scatter->reset(peer,outgoing))return IoStatus::error;
                    io=stream_->write_exact(marker(reuse_ack_tag,sequence_));if(io!=IoStatus::ok)return io;
                    io=stream_->read_exact(gate);if(io!=IoStatus::ok)return io;
                  }
                  if(gate!=marker(reuse_go_tag,sequence_))return IoStatus::invalid_frame;
                  if(ring)ring_probed[outgoing?1:0]=true;
                }
              }
              if(scatter->select_reuse)scatter->select_reuse(reuse);
              PeerTicket ticket{};std::array<std::uint8_t,34> encoded{};
              struct Clean {PeerTicket& t;std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(t.token.data(),t.token.size());OPENSSL_cleanse(b.data(),b.size());}} clean{ticket,encoded};
              if(rank_==src){
                io=stream_->read_exact(encoded);if(io!=IoStatus::ok)return io;
                ticket.port=static_cast<std::uint16_t>(get(encoded,0,2));std::copy_n(encoded.begin()+2,ticket.token.size(),ticket.token.begin());
                if(!ticket.port)return IoStatus::invalid_frame;
                const bool sent=(ring||tree)&&!distribution?scatter->ring_send(count,get(dirs[dst],0,8),ticket):
                  allreduce&&distribution?scatter->reduced_send(off,count,get(dirs[dst],0,8),ticket):
                  scatter->send(allreduce||distribution?off:dst*req.bytes+off,count,get(dirs[dst],0,8),ticket);
                if(!sent)return IoStatus::error;
              }else{
                const auto routes=static_cast<unsigned>(get(dirs[src],16,8))&(reuse?direct_mask:direct_legacy_mask);
                const bool prepared=distribution?scatter->gather_prepare(allreduce?off:src*req.bytes+off,count,get(dirs[src],0,8),routes,ticket):
                  narrow_partial?scatter->partial_prepare(count,get(dirs[src],0,8),routes,ticket):scatter->prepare(count,get(dirs[src],0,8),routes,ticket);
                if(!prepared||!ticket.port)return IoStatus::error;
                if(distribution)result.write_uncertain=true;
                put(encoded,0,ticket.port,2);std::copy(ticket.token.begin(),ticket.token.end(),encoded.begin()+2);
                io=stream_->write_exact(encoded);if(io!=IoStatus::ok)return io;
                if(!(ring&&!distribution?scatter->ring_receive(off,count):
                     allreduce&&distribution?scatter->gather_receive():narrow_partial&&tree?scatter->partial_receive(count):scatter->receive(count,!tree&&src==0)))return IoStatus::error;
                // Forwarding is allowed only after positive output completion.
                if((ring||tree)&&distribution&&!finish())return IoStatus::error;
              }
            }
            io=stream_->write_exact(batch_command(applied_tag,sequence_,index,off,count));if(io!=IoStatus::ok)return io;
          }
          if(ring&&!distribution){
            const auto owner=ring_order.owner(ring_order.ranks[(ring_order.position[rank_]+ranks_-1)%ranks_],step,false);
            if(!scatter->ring_advance(stripe.count(owner)))return IoStatus::error;
          }
          }
            return IoStatus::ok;
          };
          io=phase(gather);if(io!=IoStatus::ok)return fail(io);
          if(allreduce){
            // No output mutation until every source has been consumed.
            io=expect_tile(*stream_,allreduce_commit_tag,sequence_,base);if(io!=IoStatus::ok)return fail(io);
            const auto own=tree?(rank_==0?tile_count:std::size_t{0}):stripe.count(rank_);
            if(own){
              result.write_uncertain=true;
              if(!scatter->commit(tree?base:stripe.offset(rank_),own)||!finish())return fail(IoStatus::error);
            }
            io=stream_->write_exact(tile_marker(applied_tag,sequence_,base));if(io!=IoStatus::ok)return fail(io);
            io=phase(true);if(io!=IoStatus::ok)return fail(io);
          }
          io=expect_tile(*stream_,commit_tag,sequence_,base);if(io!=IoStatus::ok)return fail(io);
          result.write_uncertain=true;
          if((!allreduce&&!gather&&!scatter->commit(base,tile_count))||(finish&&!finish()))return fail(IoStatus::error);
          io=stream_->write_exact(tile_marker(applied_tag,sequence_,base));if(io!=IoStatus::ok)return fail(io);
          io=expect_tile(*stream_,confirmed_tag,sequence_,base);if(io!=IoStatus::ok)return fail(io);
          result.completed+=allreduce&&!tree?stripe.size(ranks_):tile_count;result.write_uncertain=false;
        }
        ++sequence_;result.io=IoStatus::ok;return result;
      }
      // No ticket or payload was issued; original staged admission follows.
    }
    if(ready==marker(gpu_reduce_ready_tag,sequence_)){
      if(!gpu_reduce_group_||!(gpu_reduce_request(req)||(narrow_reduce_group_&&narrow_reduce_request(req))||(fp8_reduce_group_&&fp8_reduce_request(req))||(fp64_reduce_group_&&fp64_sum_request(req,2))||(extrema_group_&&extrema_request(req,2))||(narrow_extrema_group_&&narrow_extrema_request(req,2))||(arithmetic_group_&&arithmetic_request(req,2))||(narrow_arithmetic_group_&&narrow_arithmetic_request(req,2))||(integer_reduce_group_&&integer_reduce_request(req,2))||(integer_average_group_&&integer_average_request(req,2)))||ranks_<2||(rank_==0&&!gpu_offer))return fail(IoStatus::invalid_frame);
      const auto cap=std::min(original_tile,integer_average_request(req,req.op)?integer_average_tile(req):fp8_storage(req.type)?distributed_fp8_reduce_tile:distributed_gpu_reduce_tile);
      while(result.completed<req.bytes){
        const auto off=result.completed;
        const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(cap,req.bytes-off));
        auto part=std::span(scratch).first(n);
        if(rank_==0){
          // Root input stays on device. Other contributions arrive in
          // rank order; no user output is written during accumulation.
          if(!gpu_reduce->begin(off,n))return fail(IoStatus::error);
          for(std::size_t rank=1;rank<ranks_;++rank){
            io=stream_->read_exact(part);if(io!=IoStatus::ok)return fail(io);
            if(!gpu_reduce->add(part))return fail(IoStatus::error);
          }
          if(!gpu_reduce->read(part))return fail(IoStatus::error);
          io=stream_->write_exact(part);if(io!=IoStatus::ok)return fail(io);
        }else{
          if(!read(off,part))return fail(IoStatus::error);
          io=stream_->write_exact(part);if(io!=IoStatus::ok)return fail(io);
        }
        io=stream_->read_exact(part);if(io!=IoStatus::ok)return fail(io);
        io=stream_->write_exact(tile_marker(receipt_tag,sequence_,off));if(io!=IoStatus::ok)return fail(io);
        io=expect_tile(*stream_,commit_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
        result.write_uncertain=true;
        if(!write(off,part)||(finish&&!finish()))return fail(IoStatus::error);
        io=stream_->write_exact(tile_marker(applied_tag,sequence_,off));if(io!=IoStatus::ok)return fail(io);
        io=expect_tile(*stream_,confirmed_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
        result.completed+=n;result.write_uncertain=false;
      }
      ++sequence_;result.io=IoStatus::ok;return result;
    }
    if(direct_offer&&cycle_offer&&ready==marker(cycle_probe_tag,sequence_)){
      std::array<std::uint8_t,24> info{},outgoing{},incoming{};
      const auto routes=direct->routes&((direct->probe&&direct->reset&&direct->enable_reuse&&
        (direct->routes&direct_reuse))?direct_mask:direct_legacy_mask);
      put(info,0,direct->directory.id,8);put(info,8,direct->directory.allowed,8);put(info,16,routes,8);
      io=stream_->write_exact(info);if(io!=IoStatus::ok)return fail(io);
      io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
      const bool reuse=ready==marker(cycle_reuse_tag,sequence_);
      if(reuse||ready==marker(cycle_ready_tag,sequence_)){
        io=stream_->read_exact(outgoing);if(io!=IoStatus::ok)return fail(io);
        io=stream_->read_exact(incoming);if(io!=IoStatus::ok)return fail(io);
        const auto dst=get(outgoing,0,8),src=get(incoming,0,8);
        auto valid=[&](const auto& peer){
          const auto id=get(peer,0,8);
          return peer_bit(id)&&id!=direct->directory.id&&(direct->directory.allowed&peer_bit(id))&&
            (get(peer,8,8)&peer_bit(direct->directory.id))&&!(get(peer,16,8)&~std::uint64_t(direct_mask));
        };
        if(!valid(outgoing)||!valid(incoming)||dst==src)return fail(IoStatus::invalid_frame);
        if(reuse){
          if(!(routes&get(outgoing,16,8)&get(incoming,16,8)&direct_reuse))return fail(IoStatus::invalid_frame);
          const int send_probe=direct->probe(dst,true),recv_probe=direct->probe(src,false);
          if(send_probe<0||send_probe>1||recv_probe<0||recv_probe>1)return fail(IoStatus::error);
          std::array<std::uint8_t,2> probes{static_cast<std::uint8_t>(send_probe),static_cast<std::uint8_t>(recv_probe)};
          io=stream_->write_exact(probes);if(io!=IoStatus::ok)return fail(io);
          io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
          if(ready==marker(reuse_reset_tag,sequence_)){
            if(!direct->reset(dst,true)||!direct->reset(src,false))return fail(IoStatus::error);
            io=stream_->write_exact(marker(reuse_ack_tag,sequence_));if(io!=IoStatus::ok)return fail(io);
            io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
          }
          if(ready!=marker(reuse_go_tag,sequence_))return fail(IoStatus::invalid_frame);
          direct->enable_reuse();
        }
        // No simultaneous memory RPCs on a rank. Each tile has exactly
        // one send and receive command; only the global fence advances it.
        while(result.completed<req.bytes){
          const auto off=result.completed;
          const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(peer_transfer_limit,req.bytes-off));
          if(stage_offer){
            io=expect_tile(*stream_,cycle_stage_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
            if(!direct->cycle_stage(off,n))return fail(IoStatus::error);
            io=stream_->write_exact(tile_marker(cycle_staged_tag,sequence_,off));if(io!=IoStatus::ok)return fail(io);
          }
          bool sent=false,received=false;
          for(unsigned step=0;step<2;++step){
            std::array<std::uint8_t,24> cmd{};
            io=stream_->read_exact(cmd);if(io!=IoStatus::ok)return fail(io);
            PeerTicket ticket{};std::array<std::uint8_t,34> encoded{};
            struct Clean {PeerTicket& t;std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(t.token.data(),t.token.size());OPENSSL_cleanse(b.data(),b.size());}} clean{ticket,encoded};
            if(!sent&&cmd==tile_marker(cycle_send_tag,sequence_,off)){
              io=stream_->read_exact(encoded);if(io!=IoStatus::ok)return fail(io);
              ticket.port=static_cast<std::uint16_t>(get(encoded,0,2));std::copy_n(encoded.begin()+2,ticket.token.size(),ticket.token.begin());
              if(!ticket.port||!direct->send(off,n,dst,ticket))return fail(IoStatus::error);
              sent=true;
            }else if(!received&&cmd==tile_marker(cycle_recv_tag,sequence_,off)){
              if(!direct->prepare(off,n,src,static_cast<unsigned>(get(incoming,16,8)),ticket)||!ticket.port)return fail(IoStatus::error);
              put(encoded,0,ticket.port,2);std::copy(ticket.token.begin(),ticket.token.end(),encoded.begin()+2);
              result.write_uncertain=true;
              io=stream_->write_exact(encoded);if(io!=IoStatus::ok)return fail(io);
              if(!direct->receive()||(finish&&!finish()))return fail(IoStatus::error);
              received=true;
            }else return fail(IoStatus::invalid_frame);
            io=stream_->write_exact(tile_marker(applied_tag,sequence_,off));if(io!=IoStatus::ok)return fail(io);
          }
          io=expect_tile(*stream_,confirmed_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
          result.completed+=n;result.write_uncertain=false;
        }
        ++sequence_;result.io=IoStatus::ok;return result;
      }
      // Directory disagreement declines before any prepare. The ready
      // record is the original staged-cycle admission, not a retry.
    }
    if(direct_offer&&!cycle_offer&&ready==marker(direct_probe_tag,sequence_)){
      std::array<std::uint8_t,24> info{};
      const auto local_routes=direct->routes&((direct_reuse_group_&&direct->probe&&direct->reset&&direct->enable_reuse&&
        (direct->routes&direct_reuse))?direct_mask:direct_legacy_mask);
      put(info,0,direct->directory.id,8);put(info,8,direct->directory.allowed,8);put(info,16,local_routes,8);
      io=stream_->write_exact(info);if(io!=IoStatus::ok)return fail(io);
      io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
      if(ready==marker(direct_ready_tag,sequence_)){
        io=stream_->read_exact(info);if(io!=IoStatus::ok)return fail(io);
        const auto id=get(info,0,8),allowed=get(info,8,8),routes=get(info,16,8);
        if(!peer_bit(id)||id==direct->directory.id||!(direct->directory.allowed&peer_bit(id))||
           !(allowed&peer_bit(direct->directory.id))||(routes&~std::uint64_t(direct_reuse_group_?direct_mask:direct_legacy_mask)))return fail(IoStatus::invalid_frame);
        if((local_routes&routes&direct_reuse)!=0){
          const auto probe=direct->probe(id,sending);
          if(probe<0||probe>1)return fail(IoStatus::error);
          std::array<std::uint8_t,1> reply{static_cast<std::uint8_t>(probe)};
          io=stream_->write_exact(reply);if(io!=IoStatus::ok)return fail(io);
          io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
          if(ready==marker(reuse_reset_tag,sequence_)){
            if(!direct->reset(id,sending))return fail(IoStatus::error);
            io=stream_->write_exact(marker(reuse_ack_tag,sequence_));if(io!=IoStatus::ok)return fail(io);
            io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
          }
          if(ready!=marker(reuse_go_tag,sequence_))return fail(IoStatus::invalid_frame);
          direct->enable_reuse();
        }
        while(result.completed<req.bytes){
          const auto off=result.completed;
          const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(peer_transfer_limit,req.bytes-off));
          PeerTicket ticket{};std::array<std::uint8_t,34> encoded{};
          struct Clean {PeerTicket& t;std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(t.token.data(),t.token.size());OPENSSL_cleanse(b.data(),b.size());}} clean{ticket,encoded};
          if(sending){
            io=stream_->read_exact(encoded);if(io!=IoStatus::ok)return fail(io);
            ticket.port=static_cast<std::uint16_t>(get(encoded,0,2));std::copy_n(encoded.begin()+2,ticket.token.size(),ticket.token.begin());
            if(!ticket.port||!direct->send(off,n,id,ticket))return fail(IoStatus::error);
          }else{
            if(!direct->prepare(off,n,id,static_cast<unsigned>(routes),ticket)||!ticket.port)return fail(IoStatus::error);
            put(encoded,0,ticket.port,2);std::copy(ticket.token.begin(),ticket.token.end(),encoded.begin()+2);
            io=stream_->write_exact(encoded);if(io!=IoStatus::ok)return fail(io);
            result.write_uncertain=true;
            if(!direct->receive()||(finish&&!finish()))return fail(IoStatus::error);
          }
          io=stream_->write_exact(tile_marker(applied_tag,sequence_,off));if(io!=IoStatus::ok)return fail(io);
          io=expect_tile(*stream_,confirmed_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
          result.completed+=n;result.write_uncertain=false;
        }
        ++sequence_;result.io=IoStatus::ok;return result;
      }
      // Incompatible directories decline before ticket preparation.
    }
    const bool smaller=adaptive_tile_group_&&req.op!=distributed_split_control_op&&
      (ready==marker(half_ready_tag,sequence_)||ready==marker(half_window_ready_tag,sequence_));
    const bool window=offer&&ready==marker(tensor_ready(true,smaller),sequence_);
    if(!window&&ready!=marker(tensor_ready(false,smaller),sequence_))return fail(IoStatus::invalid_frame);
    if(smaller){
      tile=AdaptiveTile::half(original_tile,element);
      if(tile<AdaptiveTile::min_half||req.bytes<=original_tile)return fail(IoStatus::invalid_frame);
    }
    // Original bounded allocations cover either selected geometry.
    if(window){
      WindowTiming timing;
      double write_us=0;
      auto stage=[&](std::uint64_t off,std::size_t n,std::span<std::uint8_t> buf,bool loaded){
        if(in_shards){
          if(!loaded&&!load(off,n,buf))return IoStatus::error;
          auto rc=stream_->write_exact(buf.first(n*in_shards));if(rc!=IoStatus::ok)return rc;
        }
        if(out_shards){
          auto rc=stream_->read_exact(buf.first(n*out_shards));if(rc!=IoStatus::ok)return rc;
          return stream_->write_exact(tile_marker(receipt_tag,sequence_,off));
        }
        return IoStatus::ok;
      };
      auto apply=[&](std::uint64_t off,std::size_t n,std::span<std::uint8_t> buf){
        const auto started=WindowTiming::Clock::now();
        auto staged=buf.first(n*out_shards);
        if(out_shards>1&&packed_write){
          if(!packed_write(off,req.bytes,n,staged))return false;
        }else for(std::size_t i=0;i<out_shards;++i)
          if(!write(i*req.bytes+off,staged.subspan(i*n,n)))return false;
        const bool ok=!out_shards||!finish||finish();
        write_us=WindowTiming::elapsed(started);return ok;
      };
      auto confirm=[&](std::uint64_t off,std::size_t n){
        auto rc=stream_->write_exact(tile_marker(applied_tag,sequence_,off));
        if(rc==IoStatus::ok)rc=expect_tile(*stream_,confirmed_tag,sequence_,off);
        if(rc==IoStatus::ok){result.completed+=n;result.write_uncertain=false;}
        return rc;
      };
      // A single memory owner applies the first tile while the
      // collective owner exchanges the second. A failure joins the
      // worker before any captures or buffers are destroyed.
      std::optional<TilePrefetch<decltype(apply),DistributedPrefetchStop>> writer;
      try{writer.emplace(apply,stop_prefetch);}catch(const std::system_error&){}catch(const std::bad_alloc&){}
      while(result.completed<req.bytes){
        const auto off=result.completed;
        const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-off));
        io=stage(off,n,scratch,false);if(io!=IoStatus::ok)return fail(io);
        io=expect_tile(*stream_,commit_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
        const auto following=off+n;
        const auto length=static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-following));
        if(length&&in_shards&&!load(following,length,next))return fail(IoStatus::error);
        result.write_uncertain=out_shards!=0;
        bool running=false;
        const auto overlap_started=WindowTiming::Clock::now();
        if(length&&writer&&out_shards){
          running=writer->start(off,n,scratch);if(!running)return fail(IoStatus::error);
        }else if(!apply(off,n,scratch))return fail(IoStatus::error);
        double network_us=0;
        if(length){
          const auto network_started=WindowTiming::Clock::now();
          io=stage(following,length,next,true);if(io!=IoStatus::ok)return fail(io);
          network_us=WindowTiming::elapsed(network_started);
        }
        if(running){
          if(!writer->wait())return fail(IoStatus::error);
          timing.add(network_us,write_us,WindowTiming::elapsed(overlap_started));
        }
        io=confirm(off,n);if(io!=IoStatus::ok)return fail(io);
        if(length){
          io=expect_tile(*stream_,commit_tag,sequence_,following);if(io!=IoStatus::ok)return fail(io);
          result.write_uncertain=out_shards!=0;
          if(!apply(following,length,next))return fail(IoStatus::error);
          io=confirm(following,length);if(io!=IoStatus::ok)return fail(io);
        }
      }
      adaptive_window_.observe(req.op,req.bytes,original_tile,timing);
      if(tune)adaptive_tile_.observe(req.op,req.bytes,original_tile,smaller,WindowTiming::elapsed(started));
      ++sequence_;result.io=IoStatus::ok;return result;
    }
    if(pipeline){
      try{prefetch.emplace(load,stop_prefetch);}
      catch(const std::system_error&){pipeline=false;}
      catch(const std::bad_alloc&){pipeline=false;}
    }
    while(result.completed<req.bytes){
      const auto off=result.completed;
      const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-off));
      if(pipeline||prefetched){
        if(!prefetched&&!load(off,n,scratch))return fail(IoStatus::error);
        prefetched=false;
        if(pipeline&&req.bytes-off>n){
          const auto following=off+n;
          const auto length=static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-following));
          scheduled=prefetch->start(following,length,next);
          if(!scheduled)return fail(IoStatus::error);
        }
        io=stream_->write_exact(std::span(scratch).first(n*in_shards));
        if(io!=IoStatus::ok)return fail(io);
      }else if(in_shards>1&&packed_read){
        auto packed=std::span(scratch).first(n*in_shards);
        if(!packed_read(off,req.bytes,n,packed))return fail(IoStatus::error);
        io=stream_->write_exact(packed);if(io!=IoStatus::ok)return fail(io);
      }else for(std::size_t i=0;i<in_shards;++i){
        auto part=std::span(scratch).first(n);
        if(!read(i*req.bytes+off,part))return fail(IoStatus::error);
        io=stream_->write_exact(part);if(io!=IoStatus::ok)return fail(io);
      }
      auto staged=std::span(scratch).first(n*out_shards);
      if(out_shards){
        io=stream_->read_exact(staged);if(io!=IoStatus::ok)return fail(io);
        io=stream_->write_exact(tile_marker(receipt_tag,sequence_,off));if(io!=IoStatus::ok)return fail(io);
      }
      io=expect_tile(*stream_,commit_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
      // The memory TLS connection is single-owner. Join the next
      // read before current GPU writes or completion fencing. No
      // speculative writes, no next tile on the wire before confirm.
      if(scheduled){
        const bool ok=prefetch->wait();scheduled=false;
        if(!ok)return fail(IoStatus::error);
        prefetched=true;
      }
      result.write_uncertain=out_shards!=0;
      if(out_shards>1&&packed_write){
        if(!packed_write(off,req.bytes,n,staged))return fail(IoStatus::error);
      }else for(std::size_t i=0;i<out_shards;++i)
        if(!write(i*req.bytes+off,staged.subspan(i*n,n)))return fail(IoStatus::error);
      if(out_shards&&finish&&!finish())return fail(IoStatus::error);
      // Never advance the visible prefix or start the next tile until
      // every rank has positively completed its local write.
      io=stream_->write_exact(tile_marker(applied_tag,sequence_,off));if(io!=IoStatus::ok)return fail(io);
      io=expect_tile(*stream_,confirmed_tag,sequence_,off);if(io!=IoStatus::ok)return fail(io);
      result.write_uncertain=false;
      result.completed+=n;
      if(prefetched)scratch.swap(next);
    }
    if(tune)adaptive_tile_.observe(req.op,req.bytes,original_tile,smaller,WindowTiming::elapsed(started));
    ++sequence_;result.io=IoStatus::ok;return result;
  }catch(...){return fail(IoStatus::error);}
}
DistributedProgress DistributedRank::submit_peer_batch(std::span<const DistributedPeerMessage> messages,
    const DistributedBatchRead& read,const DistributedBatchWrite& write,TcpDeadline d,const DistributedFinish& finish,
    const DistributedPrefetchStop& stop_writer,std::span<const DistributedDirectPeer> directs){
  DistributedProgress result{};
  auto fail=[&](IoStatus io){stream_.reset();result.io=io;return result;};
  if(!stream_)return {IoStatus::closed};
  if(messages.empty()||messages.size()>distributed_batch_limit||sequence_==std::numeric_limits<std::uint64_t>::max())
    return fail(IoStatus::invalid_frame);
  std::uint64_t total=0,largest_receive=0;std::size_t capacity=0;
  for(auto m:messages){
    if(!valid_message(m,rank_,ranks_)||(m.send?!read:!write)||m.bytes>std::numeric_limits<std::uint64_t>::max()-total)
      return fail(IoStatus::invalid_frame);
    total+=m.bytes;capacity=std::max(capacity,static_cast<std::size_t>(std::min<std::uint64_t>(m.bytes,distributed_round_budget)));
    if(!m.send)largest_receive=std::max(largest_receive,m.bytes);
  }
  try{
    std::array<std::uint64_t,distributed_batch_limit> offsets{};
    std::array<bool,distributed_batch_limit> half_offer{},half_used{},direct_attempted{},direct_used{};
    std::array<WindowTiming::Clock::time_point,distributed_batch_limit> first_tile{};
    std::array<double,distributed_batch_limit> elapsed{};
    const bool tune=adaptive_batch_group_&&stop_writer;
    for(std::size_t j=0;j<messages.size();++j){
      const auto m=messages[j];auto& h=adaptive_batch_[j];
      if(m.send||!tune){h.valid=false;continue;}
      if(!h.valid||h.peer!=m.peer||h.type!=m.type){h={};h.peer=m.peer;h.type=m.type;h.valid=true;}
      half_offer[j]=h.policy.propose(0,m.bytes,distributed_batch_tile_budget,distributed_width(m.type,distributed_send_op));
    }
    std::vector<std::uint8_t> scratch(capacity),next;
    bool offer=batch_window_group_&&stop_writer;
    if(offer&&largest_receive>distributed_batch_tile_budget&&
       !adaptive_window_.offer(batch_op,largest_receive,distributed_batch_tile_budget))offer=false;
    if(offer){try{next.resize(std::min(capacity,distributed_batch_tile_budget));}catch(const std::bad_alloc&){offer=false;}}
    stream_->set_deadline(d);
    bool direct_offer=direct_batch_group_&&directs.size()==messages.size();
    if(direct_offer)for(std::size_t j=0;j<messages.size();++j){
      const auto& entry=directs[j];
      if(!peer_bit(entry.directory.id)||!entry.directory.allowed||(entry.routes&~direct_mask)||
         (messages[j].send?!entry.send:(!entry.prepare||!entry.receive))){direct_offer=false;break;}
    }
    auto header=request_wire({batch_op,messages.size(),0},sequence_);
    put(header,44,(offer?1u:0u)|(direct_offer?4u:0u),4);
    auto io=stream_->write_exact(header);
    if(io!=IoStatus::ok)return fail(io);
    for(std::size_t j=0;j<messages.size();++j){io=stream_->write_exact(message_wire(messages[j],half_offer[j]));if(io!=IoStatus::ok)return fail(io);}
    std::array<std::uint8_t,16> ready{};
    io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
    const bool window=offer&&ready==marker(window_ready_tag,sequence_);
    if(!window&&ready!=marker(ready_tag,sequence_))return fail(IoStatus::invalid_frame);
    std::size_t write_index=0;
    WindowTiming timing;
    double write_us=0;
    auto apply=[&](std::uint64_t off,std::size_t n,std::span<std::uint8_t> b){
      const auto started=WindowTiming::Clock::now();
      const bool ok=write(write_index,off,b.first(n))&&(!finish||finish());
      write_us=WindowTiming::elapsed(started);return ok;
    };
    std::optional<TilePrefetch<decltype(apply),DistributedPrefetchStop>> writer;
    if(window&&std::any_of(messages.begin(),messages.end(),[](auto m){return !m.send&&m.bytes>distributed_batch_tile_budget;})){
      try{writer.emplace(apply,stop_writer);}catch(const std::system_error&){}catch(const std::bad_alloc&){}
    }
    for(;;){
      std::array<std::uint8_t,40> cmd{};io=stream_->read_exact(cmd);if(io!=IoStatus::ok)return fail(io);
      if(tagged(cmd,batch_end_tag)){
        if(cmd!=batch_command(batch_end_tag,sequence_)||result.completed!=total)return fail(IoStatus::invalid_frame);
        adaptive_window_.observe(batch_op,largest_receive,distributed_batch_tile_budget,timing);
        // Train only after component-wide success, using per-message
        // elapsed time saved when its last confirmation arrived.
        if(tune)for(std::size_t j=0;j<messages.size();++j)
          if(!messages[j].send&&!direct_used[j])adaptive_batch_[j].policy.observe(0,messages[j].bytes,distributed_batch_tile_budget,half_used[j],elapsed[j]);
        ++sequence_;result.io=IoStatus::ok;return result;
      }
      const auto index=get(cmd,16,4),off=get(cmd,24,8),count=get(cmd,32,8);
      const auto flags=get(cmd,20,4);
      if(tagged(cmd,batch_direct_tag)){
        if(!direct_offer||index>=messages.size()||direct_attempted[index]||offsets[index]||
           cmd!=batch_command(batch_direct_tag,sequence_,index,0,messages[index].bytes))
          return fail(IoStatus::invalid_frame);
        direct_attempted[index]=true;
        const auto* direct=&directs[index];
        const bool sending=messages[index].send;
        std::array<std::uint8_t,24> info{};
        const auto local_routes=direct->routes&((direct_reuse_group_&&direct->probe&&direct->reset&&direct->enable_reuse&&
          (direct->routes&direct_reuse))?direct_mask:direct_legacy_mask);
        put(info,0,direct->directory.id,8);put(info,8,direct->directory.allowed,8);put(info,16,local_routes,8);
        io=stream_->write_exact(info);if(io!=IoStatus::ok)return fail(io);
        io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
        if(ready==marker(direct_ready_tag,sequence_)){
          io=stream_->read_exact(info);if(io!=IoStatus::ok)return fail(io);
          const auto id=get(info,0,8),allowed=get(info,8,8),routes=get(info,16,8);
          if(!peer_bit(id)||id==direct->directory.id||!(direct->directory.allowed&peer_bit(id))||
             !(allowed&peer_bit(direct->directory.id))||(routes&~std::uint64_t(direct_reuse_group_?direct_mask:direct_legacy_mask)))return fail(IoStatus::invalid_frame);
          if((local_routes&routes&direct_reuse)!=0){
            const auto probe=direct->probe(id,sending);
            if(probe<0||probe>1)return fail(IoStatus::error);
            std::array<std::uint8_t,1> reply{static_cast<std::uint8_t>(probe)};
            io=stream_->write_exact(reply);if(io!=IoStatus::ok)return fail(io);
            io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
            if(ready==marker(reuse_reset_tag,sequence_)){
              if(!direct->reset(id,sending))return fail(IoStatus::error);
              io=stream_->write_exact(marker(reuse_ack_tag,sequence_));if(io!=IoStatus::ok)return fail(io);
              io=stream_->read_exact(ready);if(io!=IoStatus::ok)return fail(io);
            }
            if(ready!=marker(reuse_go_tag,sequence_))return fail(IoStatus::invalid_frame);
            direct->enable_reuse();
          }
          while(offsets[index]<messages[index].bytes){
            const auto off=offsets[index];
            const auto n=static_cast<std::size_t>(std::min<std::uint64_t>(peer_transfer_limit,messages[index].bytes-off));
            PeerTicket ticket{};std::array<std::uint8_t,34> encoded{};
            struct Clean {PeerTicket& t;std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(t.token.data(),t.token.size());OPENSSL_cleanse(b.data(),b.size());}} clean{ticket,encoded};
            if(sending){
              io=stream_->read_exact(encoded);if(io!=IoStatus::ok)return fail(io);
              ticket.port=static_cast<std::uint16_t>(get(encoded,0,2));std::copy_n(encoded.begin()+2,ticket.token.size(),ticket.token.begin());
              if(!ticket.port||!direct->send(off,n,id,ticket))return fail(IoStatus::error);
            }else{
              if(!direct->prepare(off,n,id,static_cast<unsigned>(routes),ticket)||!ticket.port)return fail(IoStatus::error);
              put(encoded,0,ticket.port,2);std::copy(ticket.token.begin(),ticket.token.end(),encoded.begin()+2);
              result.write_uncertain=true;
              io=stream_->write_exact(encoded);if(io!=IoStatus::ok)return fail(io);
              if(!direct->receive()||(finish&&!finish()))return fail(IoStatus::error);
            }
            io=stream_->write_exact(batch_command(applied_tag,sequence_,index,off,n));if(io!=IoStatus::ok)return fail(io);
            std::array<std::uint8_t,40> receipt{};
            io=stream_->read_exact(receipt);if(io!=IoStatus::ok)return fail(io);
            if(receipt!=batch_command(confirmed_tag,sequence_,index,off,n))return fail(IoStatus::invalid_frame);
            offsets[index]+=n;result.completed+=n;result.write_uncertain=false;
          }
          direct_used[index]=true;continue;
        }
        // Decline is legal only before any ticket was prepared.
        if(ready!=marker(direct_decline_tag,sequence_))return fail(IoStatus::invalid_frame);
        continue;
      }
      if(!tagged(cmd,batch_tile_tag)||get(cmd,8,8)!=sequence_||flags>(adaptive_batch_group_?1u:0u)||
         index>=messages.size()||off!=offsets[index]||!count||count>capacity||
         off>messages[index].bytes||count>messages[index].bytes-off||
         count%distributed_width(messages[index].type,distributed_send_op))return fail(IoStatus::invalid_frame);
      const bool half=flags==1;
      if(half&&(!messages[index].send&&!half_offer[index]))return fail(IoStatus::invalid_frame);
      if(half&&(messages[index].bytes<=distributed_batch_tile_budget||
         AdaptiveTile::half(distributed_batch_tile_budget,distributed_width(messages[index].type,distributed_send_op))<AdaptiveTile::min_half))
        return fail(IoStatus::invalid_frame);
      if(off&&half!=half_used[index])return fail(IoStatus::invalid_frame);
      if(!off){half_used[index]=half;first_tile[index]=WindowTiming::Clock::now();}
      const auto edge_tile=half?AdaptiveTile::half(distributed_batch_tile_budget,distributed_width(messages[index].type,distributed_send_op)):distributed_batch_tile_budget;
      const auto limit=std::min<std::uint64_t>(messages[index].bytes-off,edge_tile);
      if((window||adaptive_batch_group_)&&count!=limit)return fail(IoStatus::invalid_frame);
      const auto following=off+count;
      const auto tail=window?std::min<std::uint64_t>(messages[index].bytes-following,edge_tile):0;
      auto part=std::span(scratch).first(static_cast<std::size_t>(count));
      const bool sending=messages[index].send;
      auto stage=[&](std::uint64_t offset,std::span<std::uint8_t> b){
        if(!sending)return stream_->read_exact(b);
        if(!read(index,offset,b))return IoStatus::error;
        return stream_->write_exact(b);
      };
      auto confirm=[&](std::uint64_t offset,std::uint64_t bytes){
        if(!sending){
          auto rc=stream_->write_exact(batch_command(applied_tag,sequence_,index,offset,bytes));
          if(rc!=IoStatus::ok)return rc;
        }
        auto rc=stream_->read_exact(cmd);if(rc!=IoStatus::ok)return rc;
        if(cmd!=batch_command(confirmed_tag,sequence_,index,offset,bytes))return IoStatus::invalid_frame;
        result.write_uncertain=false;offsets[index]+=bytes;result.completed+=bytes;
        if(offsets[index]==messages[index].bytes)elapsed[index]=WindowTiming::elapsed(first_tile[index]);
        return IoStatus::ok;
      };
      io=stage(off,part);if(io!=IoStatus::ok)return fail(io);
      bool running=false;
      const auto overlap_started=WindowTiming::Clock::now();
      if(!sending){
        write_index=index;result.write_uncertain=true;
        if(tail&&writer){
          running=writer->start(off,static_cast<std::size_t>(count),part);
          if(!running)return fail(IoStatus::error);
        }else if(!apply(off,static_cast<std::size_t>(count),part))return fail(IoStatus::error);
      }
      double network_us=0;
      if(tail){
        const auto network_started=WindowTiming::Clock::now();
        io=stream_->read_exact(cmd);if(io!=IoStatus::ok)return fail(io);
        // The lookahead is restricted to the same matched message.
        if(cmd!=batch_command(batch_tile_tag,sequence_,index,following,tail,half)||tail>next.size())
          return fail(IoStatus::invalid_frame);
        io=stage(following,std::span(next).first(static_cast<std::size_t>(tail)));
        if(io!=IoStatus::ok)return fail(io);
        network_us=WindowTiming::elapsed(network_started);
      }
      if(running){
        if(!writer->wait())return fail(IoStatus::error);
        timing.add(network_us,write_us,WindowTiming::elapsed(overlap_started));
      }
      io=confirm(off,count);if(io!=IoStatus::ok)return fail(io);
      if(tail){
        if(!sending){
          result.write_uncertain=true;
          if(!apply(following,static_cast<std::size_t>(tail),next))return fail(IoStatus::error);
        }
        io=confirm(following,tail);if(io!=IoStatus::ok)return fail(io);
      }
    }
  }catch(...){return fail(IoStatus::error);}
}
IoStatus DistributedRank::close(TcpDeadline d){
  if(!stream_)return IoStatus::closed;
  stream_->set_deadline(d);
  auto io=stream_->write_exact(request_wire({close_op,0,0},sequence_));
  if(io==IoStatus::ok)io=expect(*stream_,commit_tag,sequence_);
  stream_.reset();return io;
}
bool is_distributed_bootstrap(const DistributedBootstrapId& id)noexcept{return tagged(id,bootstrap_tag);}
std::unique_ptr<TcpListener> prepare_distributed_bootstrap(std::string_view address,DistributedBootstrapId& out){
  std::array<std::uint8_t,4> ip{};
  if(!parse_ipv4(address,ip))return {};
  auto listener=TcpListener::bind_ipv4(address,0);if(!listener||!listener->port())return {};
  DistributedBootstrapId id{};
  tag(id,bootstrap_tag);put(id,8,listener->port(),2);
  std::copy(ip.begin(),ip.end(),id.begin()+10);
  if(RAND_bytes(id.data()+16,32)!=1||!valid_bootstrap(id)){
    OPENSSL_cleanse(id.data()+16,32);return {};
  }
  out=id;OPENSSL_cleanse(id.data()+16,32);return listener;
}
bool decode_distributed_bootstrap(const DistributedBootstrapId& id,std::size_t rank,std::size_t ranks,
    DistributedBootstrapEndpoint& endpoint,DistributedTicket& ticket){
  if(!valid_bootstrap(id))return false;
  DistributedBootstrapEndpoint e{};
  for(std::size_t i=10;i<14;++i){if(i!=10)e.address+='.';e.address+=std::to_string(id[i]);}
  e.port=static_cast<std::uint16_t>(get(id,8,2));
  DistributedTicket derived{};
  if(!derive_ticket(id,rank,ranks,derived)){OPENSSL_cleanse(derived.data(),derived.size());return false;}
  endpoint=std::move(e);ticket=derived;OPENSSL_cleanse(derived.data(),derived.size());return true;
}
namespace {
IoStatus serve_distributed_impl(TcpListener& listener,const TlsConfig& tls,
    std::span<const DistributedTicket> tickets,const DistributedBootstrapId* bootstrap,
    TcpDeadline join_deadline,std::chrono::milliseconds round_timeout){
  auto n=tickets.size();
  if(tls.role!=TlsRole::server||(!bootstrap&&!n)||n>collective_rank_limit||
     (bootstrap&&(!valid_bootstrap(*bootstrap)||n||get(*bootstrap,8,2)!=listener.port()))||round_timeout.count()<=0||
     round_timeout>std::chrono::minutes(10))return IoStatus::invalid_frame;
  for(std::size_t i=0;i<n;++i){
    if(!nonzero(tickets[i]))return IoStatus::invalid_frame;
    for(std::size_t j=0;j<i;++j)if(tickets[i]==tickets[j])return IoStatus::invalid_frame;
  }
  try{
    std::array<std::unique_ptr<TlsStream>,collective_rank_limit> peers{};
    for(std::size_t i=0;i<(n?n:1);++i){
      auto tcp=listener.accept_until(join_deadline);if(tcp.status!=IoStatus::ok)return tcp.status;
      auto config=tls;config.distributed_window=true;config.distributed_peer_window=true;config.distributed_cycle_window=true;config.distributed_batch_window=true;config.distributed_adaptive_tile=true;config.distributed_adaptive_batch=true;config.distributed_direct_peer=true;config.distributed_direct_reuse=true;config.distributed_direct_batch=true;config.distributed_direct_cycle=true;config.distributed_cycle_stage=true;config.distributed_gpu_reduce=true;config.distributed_direct_scatter=true;config.distributed_scatter_parallel=true;config.distributed_direct_gather=true;config.distributed_direct_allreduce=true;config.distributed_ring_allreduce=true;config.distributed_tree_allreduce=true;config.distributed_topology=true;config.distributed_narrow_reduce=true;config.distributed_narrow_direct=true;config.distributed_narrow_partial=true;config.distributed_fp8_reduce=true;config.distributed_fp8_direct=true;config.distributed_fp8_partial=true;config.distributed_fp64_reduce=true;config.distributed_extrema=true;config.distributed_narrow_extrema=true;config.distributed_arithmetic=true;config.distributed_narrow_arithmetic=true;config.distributed_integer_reduce=true;config.distributed_integer_average=true;config.distributed_integer_topology=true;config.distributed_float_topology=true;
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp.stream),config,join_deadline,io);if(!stream)return io;
      std::array<std::uint8_t,48> b{};io=stream->read_exact(b);
      const auto rank=get(b,8,4),claimed=get(b,12,4);
      // In automatic mode the first authenticated, ticket-valid join
      // commits the world size. No untrusted count drives allocation.
      const auto expected=n?n:claimed;
      bool valid=io==IoStatus::ok&&tagged(b,join_tag)&&expected&&expected<=collective_rank_limit&&
        claimed==expected&&rank<expected&&!peers[rank];
      if(valid){
        if(bootstrap){
          DistributedTicket derived{};
          valid=derive_ticket(*bootstrap,static_cast<std::size_t>(rank),static_cast<std::size_t>(expected),derived)&&
            CRYPTO_memcmp(b.data()+16,derived.data(),derived.size())==0;
          OPENSSL_cleanse(derived.data(),derived.size());
        }else valid=CRYPTO_memcmp(b.data()+16,tickets[rank].data(),tickets[rank].size())==0;
      }
      OPENSSL_cleanse(b.data()+16,32);
      if(io!=IoStatus::ok)return io;
      if(!valid)return IoStatus::invalid_frame;
      n=static_cast<std::size_t>(expected);
      peers[rank]=std::move(stream);
    }
    bool window_group=true,peer_window_group=true,cycle_window_group=true,batch_window_group=true,adaptive_tile_group=true,adaptive_batch_group=true,direct_peer_group=true,direct_reuse_group=true,direct_batch_group=true,direct_cycle_group=true,cycle_stage_group=true,gpu_reduce_group=true,scatter_group=true,scatter_parallel_group=true,gather_group=true,allreduce_group=true,ring_group=true,tree_group=true,topology_group=true,narrow_group=true,narrow_direct_group=true,narrow_partial_group=true,fp8_reduce_group=true,fp8_direct_group=true,fp8_partial_group=true,fp64_reduce_group=true,extrema_group=true,narrow_extrema_group=true,arithmetic_group=true,narrow_arithmetic_group=true,integer_reduce_group=true,integer_average_group=true,integer_topology_group=true,float_topology_group=true;
    for(std::size_t i=0;i<n;++i){
      window_group=window_group&&peers[i]->distributed_window();
      peer_window_group=peer_window_group&&peers[i]->distributed_peer_window();
      cycle_window_group=cycle_window_group&&peers[i]->distributed_cycle_window();
      batch_window_group=batch_window_group&&peers[i]->distributed_batch_window();
      adaptive_tile_group=adaptive_tile_group&&peers[i]->distributed_adaptive_tile();
      adaptive_batch_group=adaptive_batch_group&&peers[i]->distributed_adaptive_batch();
      direct_peer_group=direct_peer_group&&peers[i]->distributed_direct_peer();
      direct_reuse_group=direct_reuse_group&&peers[i]->distributed_direct_reuse();
      direct_batch_group=direct_batch_group&&peers[i]->distributed_direct_batch();
      direct_cycle_group=direct_cycle_group&&peers[i]->distributed_direct_cycle();
      cycle_stage_group=cycle_stage_group&&peers[i]->distributed_cycle_stage();
      gpu_reduce_group=gpu_reduce_group&&peers[i]->distributed_gpu_reduce();
      scatter_group=scatter_group&&peers[i]->distributed_direct_scatter();
      scatter_parallel_group=scatter_parallel_group&&peers[i]->distributed_scatter_parallel();
      gather_group=gather_group&&peers[i]->distributed_direct_gather();
      allreduce_group=allreduce_group&&peers[i]->distributed_direct_allreduce();
      ring_group=ring_group&&peers[i]->distributed_ring_allreduce();
      tree_group=tree_group&&peers[i]->distributed_tree_allreduce();
      topology_group=topology_group&&peers[i]->distributed_topology();
      narrow_group=narrow_group&&peers[i]->distributed_narrow_reduce();
      narrow_direct_group=narrow_direct_group&&peers[i]->distributed_narrow_direct();
      narrow_partial_group=narrow_partial_group&&peers[i]->distributed_narrow_partial();
      fp8_reduce_group=fp8_reduce_group&&peers[i]->distributed_fp8_reduce();
      fp8_direct_group=fp8_direct_group&&peers[i]->distributed_fp8_direct();
      fp8_partial_group=fp8_partial_group&&peers[i]->distributed_fp8_partial();
      fp64_reduce_group=fp64_reduce_group&&peers[i]->distributed_fp64_reduce();
      extrema_group=extrema_group&&peers[i]->distributed_extrema();
      narrow_extrema_group=narrow_extrema_group&&peers[i]->distributed_narrow_extrema();
      arithmetic_group=arithmetic_group&&peers[i]->distributed_arithmetic();
      narrow_arithmetic_group=narrow_arithmetic_group&&peers[i]->distributed_narrow_arithmetic();
      integer_reduce_group=integer_reduce_group&&peers[i]->distributed_integer_reduce();
      integer_average_group=integer_average_group&&peers[i]->distributed_integer_average();
      integer_topology_group=integer_topology_group&&peers[i]->distributed_integer_topology();
      float_topology_group=float_topology_group&&peers[i]->distributed_float_topology();
    }
    for(std::size_t i=0;i<n;++i){
      auto io=peers[i]->write_exact(marker(float_topology_group?float_topology_joined_tag:integer_topology_group?integer_topology_joined_tag:integer_average_group?integer_average_joined_tag:integer_reduce_group?integer_reduce_joined_tag:narrow_arithmetic_group?narrow_arithmetic_joined_tag:arithmetic_group?arithmetic_joined_tag:narrow_extrema_group?narrow_extrema_joined_tag:extrema_group?extrema_joined_tag:fp64_reduce_group?fp64_reduce_joined_tag:fp8_partial_group?fp8_partial_joined_tag:fp8_direct_group?fp8_direct_joined_tag:fp8_reduce_group?fp8_reduce_joined_tag:narrow_partial_group?narrow_partial_joined_tag:narrow_direct_group?narrow_direct_joined_tag:narrow_group?narrow_reduce_joined_tag:topology_group?topology_joined_tag:tree_group?tree_joined_tag:ring_group?ring_joined_tag:allreduce_group?allreduce_joined_tag:gather_group?gather_joined_tag:scatter_parallel_group?scatter_parallel_joined_tag:scatter_group?scatter_joined_tag:gpu_reduce_group?gpu_reduce_joined_tag:cycle_stage_group?cycle_stage_joined_tag:direct_cycle_group?direct_cycle_joined_tag:direct_batch_group?direct_batch_joined_tag:direct_reuse_group?reuse_joined_tag:direct_peer_group?direct_joined_tag:adaptive_batch_group?adaptive_batch_joined_tag:adaptive_tile_group?adaptive_tile_joined_tag:batch_window_group?batch_window_joined_tag:cycle_window_group?cycle_window_joined_tag:peer_window_group?peer_window_joined_tag:window_group?window_joined_tag:joined_tag,0));if(io!=IoStatus::ok)return io;
    }
    // Per-rank reader owns its TLS connection only until it posts a
    // header, then parks. The dispatcher has exclusive access to posted
    // peers; no concurrent SSL operations on the same stream.
    struct Pending {
      bool ready=false;
      DistributedRequest req{};
      std::uint64_t seq=0;
      TcpDeadline deadline{};
      std::array<DistributedPeerMessage,distributed_batch_limit> messages{};
      std::size_t count=0;
      bool window=false,half=false;
      std::array<bool,distributed_batch_limit> half_messages{};
      bool direct=false,stage=false,gpu=false,scatter=false,gather=false,allreduce=false,ring=false,tree=false;
    };
    std::array<Pending,collective_rank_limit> pending{};
    std::array<std::uint64_t,collective_rank_limit> sequences{};
    std::mutex mutex;
    std::condition_variable changed;
    auto stopped=std::make_shared<std::atomic_bool>(false);
    IoStatus failure=IoStatus::ok;
    auto fail_locked=[&](IoStatus io){
      if(failure==IoStatus::ok)failure=io;
      *stopped=true;changed.notify_all();
    };
    std::array<std::jthread,collective_rank_limit> readers{};
    struct StopReaders {
      std::mutex& mutex;std::condition_variable& changed;std::atomic_bool& stopped;
      ~StopReaders(){
        {std::lock_guard lock(mutex);stopped=true;}
        changed.notify_all();
      }
    } stop_readers{mutex,changed,*stopped};
    auto same=[](DistributedRequest a,DistributedRequest b){
      return a.op==b.op&&a.bytes==b.bytes&&a.root==b.root&&a.type==b.type&&a.reduction==b.reduction&&a.source==b.source;
    };
    for(std::size_t rank=0;rank<n;++rank){
      readers[rank]=std::jthread([&,rank]{
        try{
          auto& peer=*peers[rank];
          peer.set_read_maintenance([stopped]{return !stopped->load();},std::chrono::milliseconds(25));
          for(std::uint64_t seq=1;;++seq){
            if(stopped->load())return;
            const auto end=std::chrono::steady_clock::now()+round_timeout;
            peer.set_deadline(end);
            std::array<std::uint8_t,48> wire{};
            auto io=peer.read_exact(wire);
            DistributedRequest req{static_cast<std::uint32_t>(get(wire,16,4)),get(wire,24,8),
              static_cast<std::size_t>(get(wire,20,4)),static_cast<DistributedType>(get(wire,32,4)),
              static_cast<DistributedReduction>(get(wire,36,4)),static_cast<std::size_t>(get(wire,40,4))};
            const bool batch=req.op==batch_op;
            std::array<DistributedPeerMessage,distributed_batch_limit> messages{};
            std::array<bool,distributed_batch_limit> half_messages{};
            std::size_t count=0;
            if(io==IoStatus::ok&&batch&&tagged(wire,round_tag)&&get(wire,8,8)==seq&&!(get(wire,44,4)&~((batch_window_group?1u:0u)|(direct_batch_group?4u:0u)))&&
               req.bytes&&req.bytes<=distributed_batch_limit&&!req.root&&!req.source&&
               req.type==DistributedType::legacy&&req.reduction==DistributedReduction::sum&&
               seq!=std::numeric_limits<std::uint64_t>::max()){
              count=static_cast<std::size_t>(req.bytes);
              std::uint64_t total=0;
              for(std::size_t j=0;j<count;++j){
                std::array<std::uint8_t,24> desc{};
                io=peer.read_exact(desc);if(io!=IoStatus::ok)break;
                auto direction=get(desc,0,4);
                DistributedPeerMessage m{direction==1,static_cast<std::size_t>(get(desc,4,4)),
                  static_cast<DistributedType>(get(desc,8,4)),get(desc,16,8)};
                const auto hint=get(desc,12,4);
                if(direction>1||!valid_message(m,rank,n)||m.bytes>std::numeric_limits<std::uint64_t>::max()-total||
                   (hint&&(hint!=1||!adaptive_batch_group||m.send||m.bytes<=distributed_batch_tile_budget||
                    AdaptiveTile::half(distributed_batch_tile_budget,distributed_width(m.type,distributed_send_op))<AdaptiveTile::min_half))){
                  io=IoStatus::invalid_frame;break;
                }
                total+=m.bytes;messages[j]=m;half_messages[j]=hint==1;
              }
            }
            std::unique_lock lock(mutex);
            if(stopped->load())return;
            if(io!=IoStatus::ok){fail_locked(io);return;}
            const bool closing=req.op==close_op;
            const auto flags=get(wire,44,4);
            const bool pair=req.op==distributed_send_op||req.op==distributed_recv_op||req.op==distributed_exchange_op;
            const bool window=(flags&1)&&window_group&&(req.op<=3||(pair&&peer_window_group)||(req.op==distributed_cycle_op&&cycle_window_group)||(batch&&batch_window_group));
            const auto sh=shape(req,n,rank);
            const bool half=(flags&2)&&adaptive_tile_group&&(req.op<=3||distributed_peer_op(req.op))&&sh&&
              req.bytes>sh->tile&&AdaptiveTile::half(sh->tile,distributed_width(req.type,req.op))>=AdaptiveTile::min_half;
            const bool direct=(flags&4)&&((direct_peer_group&&(req.op==distributed_send_op||req.op==distributed_recv_op))||(batch&&direct_batch_group)||(req.op==distributed_cycle_op&&direct_cycle_group));
            const bool stage=(flags&8)&&direct&&cycle_stage_group&&req.op==distributed_cycle_op;
            const bool gpu=(flags&16)&&gpu_reduce_group&&rank==0&&n>1&&(gpu_reduce_request(req)||(narrow_group&&narrow_reduce_request(req))||(fp8_reduce_group&&fp8_reduce_request(req))||(fp64_reduce_group&&fp64_sum_request(req,2))||(extrema_group&&extrema_request(req,2))||(narrow_extrema_group&&narrow_extrema_request(req,2))||(arithmetic_group&&arithmetic_request(req,2))||(narrow_arithmetic_group&&narrow_arithmetic_request(req,2))||(integer_reduce_group&&integer_reduce_request(req,2))||(integer_average_group&&integer_average_request(req,2)));
            const bool scatter=(flags&32)&&scatter_group&&n>1&&(scatter_request(req)||(narrow_direct_group&&narrow_scatter_request(req))||(fp8_direct_group&&fp8_scatter_request(req))||(fp64_reduce_group&&fp64_sum_request(req,3))||(extrema_group&&extrema_request(req,3))||(narrow_extrema_group&&narrow_extrema_request(req,3))||(arithmetic_group&&arithmetic_request(req,3))||(narrow_arithmetic_group&&narrow_arithmetic_request(req,3))||(integer_reduce_group&&integer_reduce_request(req,3))||(integer_average_group&&integer_average_request(req,3)));
            const bool gather=(flags&64)&&gather_group&&n>1&&gather_request(req);
            const bool allreduce=(flags&128)&&allreduce_group&&n>1&&(gpu_reduce_request(req)||(narrow_direct_group&&narrow_reduce_request(req))||(fp8_direct_group&&fp8_reduce_request(req))||(fp64_reduce_group&&fp64_sum_request(req,2))||(extrema_group&&extrema_request(req,2))||(narrow_extrema_group&&narrow_extrema_request(req,2))||(arithmetic_group&&arithmetic_request(req,2))||(narrow_arithmetic_group&&narrow_arithmetic_request(req,2))||(integer_reduce_group&&integer_reduce_request(req,2))||(integer_average_group&&integer_average_request(req,2)));
            const bool ring=(flags&256)&&ring_group&&allreduce&&(gpu_reduce_request(req)||(narrow_partial_group&&narrow_reduce_request(req))||(fp8_partial_group&&fp8_reduce_request(req))||(fp64_reduce_group&&fp64_sum_request(req,2))||(integer_topology_group&&(integer_reduce_request(req,2)||integer_average_request(req,2)))||(float_topology_group&&(native_float_topology_request(req)||narrow_float_topology_request(req))));
            const bool tree=(flags&512)&&tree_group&&allreduce&&(gpu_reduce_request(req)||(narrow_partial_group&&narrow_reduce_request(req))||(fp8_partial_group&&fp8_reduce_request(req))||(fp64_reduce_group&&fp64_sum_request(req,2))||(integer_topology_group&&(integer_reduce_request(req,2)||integer_average_request(req,2)))||(float_topology_group&&(native_float_topology_request(req)||narrow_float_topology_request(req))));
            if(!tagged(wire,round_tag)||get(wire,8,8)!=seq||flags!=((window?1u:0u)|(half?2u:0u)|(direct?4u:0u)|(stage?8u:0u)|(gpu?16u:0u)|(scatter?32u:0u)|(gather?64u:0u)|(allreduce?128u:0u)|(ring?256u:0u)|(tree?512u:0u))||
               (closing?(req.bytes||req.root||req.source||req.type!=DistributedType::legacy||req.reduction!=DistributedReduction::sum):
                (seq==std::numeric_limits<std::uint64_t>::max()||(batch?!count:!shape(req,n,rank))))){
              fail_locked(IoStatus::invalid_frame);return;
            }
            pending[rank]={true,req,seq,end,messages,count,window,half,half_messages,direct,stage,gpu,scatter,gather,allreduce,ring,tree};
            changed.notify_all();
            // The coordinator controls the posted connection until it
            // clears ready. On stop, it will never return this peer to IO.
            changed.wait(lock,[&]{return stopped->load()||!pending[rank].ready;});
            if(stopped->load()||closing)return;
          }
        }catch(...){
          std::lock_guard lock(mutex);
          if(!stopped->load())fail_locked(IoStatus::error);
        }
      });
    }
    auto collective=[&](DistributedRequest req,bool window,bool half)->IoStatus {
      auto sh=shape(req,n,0);
      if(!sh)return IoStatus::invalid_frame;
      // One bounded allocation across the entire logical operation.
      // Tile order is implicit in the agreed shape; receipts bind both
      // the operation sequence and the exact logical byte offset.
      const auto tile=static_cast<std::size_t>(std::min<std::uint64_t>(req.bytes,half?AdaptiveTile::half(sh->tile,distributed_width(req.type,req.op)):sh->tile));
      bool scatter=scatter_group&&(scatter_request(req)||(narrow_direct_group&&narrow_scatter_request(req))||(fp8_direct_group&&fp8_scatter_request(req))||(fp64_reduce_group&&fp64_sum_request(req,3))||(extrema_group&&extrema_request(req,3))||(narrow_extrema_group&&narrow_extrema_request(req,3))||(arithmetic_group&&arithmetic_request(req,3))||(narrow_arithmetic_group&&narrow_arithmetic_request(req,3))||(integer_reduce_group&&integer_reduce_request(req,3))||(integer_average_group&&integer_average_request(req,3)))&&n>1;
      bool gather=gather_group&&gather_request(req)&&n>1;
      bool allreduce=allreduce_group&&(gpu_reduce_request(req)||(narrow_direct_group&&narrow_reduce_request(req))||(fp8_direct_group&&fp8_reduce_request(req))||(fp64_reduce_group&&fp64_sum_request(req,2))||(extrema_group&&extrema_request(req,2))||(narrow_extrema_group&&narrow_extrema_request(req,2))||(arithmetic_group&&arithmetic_request(req,2))||(narrow_arithmetic_group&&narrow_arithmetic_request(req,2))||(integer_reduce_group&&integer_reduce_request(req,2))||(integer_average_group&&integer_average_request(req,2)))&&n>1;
      bool ring=ring_group&&allreduce,tree=tree_group&&allreduce;
      for(std::size_t i=0;i<n;++i){scatter=scatter&&pending[i].scatter;gather=gather&&pending[i].gather;allreduce=allreduce&&pending[i].allreduce;ring=ring&&pending[i].ring;tree=tree&&pending[i].tree;}
      if(scatter||gather||allreduce){
        std::array<std::array<std::uint8_t,24>,collective_rank_limit> dirs{};
        for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(marker(scatter_probe_tag,sequences[i]));if(io!=IoStatus::ok)return io;}
        std::uint64_t ids=0;bool compatible=true;
        for(std::size_t i=0;i<n;++i){
          auto io=peers[i]->read_exact(dirs[i]);if(io!=IoStatus::ok)return io;
          const auto bit=peer_bit(get(dirs[i],0,8));
          if(!bit||(get(dirs[i],16,8)&~std::uint64_t(scatter_parallel_group?direct_mask:direct_legacy_mask)))return IoStatus::invalid_frame;
          if(ids&bit)compatible=false;
          ids|=bit;
        }

        const auto ring_order=compatible&&ring?topology_ring(dirs,n,topology_group):RingOrder{};
        const auto tree_plan=compatible&&tree?topology_tree(dirs,n,topology_group):TreePlan{};
        const bool ring_compatible=ring_order.valid,tree_compatible=tree_plan.valid;
        for(std::size_t i=0;i<n;++i){
          const auto others=ids&~peer_bit(get(dirs[i],0,8));
          compatible=compatible&&(get(dirs[i],8,8)&others)==others;
        }
        // Initial small-message heuristic, not a measured crossover.
        tree=tree_compatible&&(req.bytes<=distributed_tree_threshold||(!ring_compatible&&!compatible));
        ring=ring_compatible&&!tree;
        if(compatible||ring||tree){
          for(std::size_t i=0;i<n;++i){
            auto io=peers[i]->write_exact(marker(tree?tree_ready_tag:ring?ring_ready_tag:allreduce?allreduce_ready_tag:gather?gather_ready_tag:scatter_parallel_group?scatter_parallel_ready_tag:scatter_ready_tag,sequences[i]));if(io!=IoStatus::ok)return io;
            for(std::size_t j=0;j<n;++j){io=peers[i]->write_exact(dirs[j]);if(io!=IoStatus::ok)return io;}
          }
          auto receipt=[&](std::size_t rank,std::size_t index,std::uint64_t off,std::size_t count){
            std::array<std::uint8_t,40> b{};
            const auto io=peers[rank]->read_exact(b);
            return io!=IoStatus::ok?io:b==batch_command(applied_tag,sequences[rank],index,off,count)?IoStatus::ok:IoStatus::invalid_frame;
          };
          const auto schedule=tree?tree_plan.waves:ring?ordered_ring_schedule(ring_order):scatter_schedule(n,scatter_parallel_group);
          const auto broadcast=tree?reverse_tree(tree_plan.waves):std::vector<ScatterWave>{};
          std::array<bool,collective_rank_limit> ring_probed{};
          auto transfer=[&](ScatterEdge edge,std::uint64_t base,std::uint64_t off,std::size_t count)->IoStatus{
              const auto [src,dst]=edge;
              if(stopped->load())return IoStatus::closed;
              if(src==dst){
                auto io=peers[src]->write_exact(batch_command(scatter_local_tag,sequences[src],dst,off,count));if(io!=IoStatus::ok)return io;
                return receipt(src,dst,off,count);
              }
              auto io=peers[src]->write_exact(batch_command(scatter_send_tag,sequences[src],dst,off,count));if(io!=IoStatus::ok)return io;
              io=peers[dst]->write_exact(batch_command(scatter_recv_tag,sequences[dst],src,off,count));if(io!=IoStatus::ok)return io;
              const bool reuse=scatter_parallel_group&&(get(dirs[src],16,8)&get(dirs[dst],16,8)&direct_reuse);
              if(reuse&&(ring?!ring_probed[src]:!base)){
                std::array<std::uint8_t,1> a{},b{};
                io=peers[src]->read_exact(a);if(io!=IoStatus::ok)return io;
                io=peers[dst]->read_exact(b);if(io!=IoStatus::ok)return io;
                if(a[0]>1||b[0]>1)return IoStatus::invalid_frame;
                if(!a[0]||!b[0]){
                  io=peers[src]->write_exact(marker(reuse_reset_tag,sequences[src]));if(io!=IoStatus::ok)return io;
                  io=peers[dst]->write_exact(marker(reuse_reset_tag,sequences[dst]));if(io!=IoStatus::ok)return io;
                  io=expect(*peers[src],reuse_ack_tag,sequences[src]);if(io!=IoStatus::ok)return io;
                  io=expect(*peers[dst],reuse_ack_tag,sequences[dst]);if(io!=IoStatus::ok)return io;
                }
                io=peers[src]->write_exact(marker(reuse_go_tag,sequences[src]));if(io!=IoStatus::ok)return io;
                io=peers[dst]->write_exact(marker(reuse_go_tag,sequences[dst]));if(io!=IoStatus::ok)return io;
                if(ring)ring_probed[src]=true;
              }
              std::array<std::uint8_t,34> ticket{};
              struct Clean {std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(b.data(),b.size());}} clean{ticket};
              io=peers[dst]->read_exact(ticket);if(io!=IoStatus::ok)return io;
              if(!get(ticket,0,2))return IoStatus::invalid_frame;
              io=peers[src]->write_exact(ticket);if(io!=IoStatus::ok)return io;
              io=receipt(src,dst,off,count);if(io!=IoStatus::ok)return io;
              return receipt(dst,src,off,count);
          };
          const auto phase_cap=integer_average_request(req,req.op)?integer_average_tile(req)/((ring||tree)?2:1):fp8_storage(req.type)?((ring||tree)?distributed_fp8_partial_tile:distributed_fp8_reduce_tile):(ring||tree)&&(narrow_reduce_request(req)||narrow_float_topology_request(req))?distributed_narrow_partial_tile:distributed_gpu_reduce_tile;
          for(std::uint64_t off=0;off<req.bytes;){
            const auto count=static_cast<std::size_t>(std::min<std::uint64_t>(phase_cap,req.bytes-off));
            const ReduceStripe stripe(off,req.bytes,n,distributed_width(req.type,req.op),phase_cap);
            auto phase=[&](bool distribution)->IoStatus{
            const auto steps=ring?n-1:std::size_t{1};
            for(std::size_t step=0;step<steps;++step){
            auto run_edge=[&](ScatterEdge edge){
              if(allreduce&&distribution&&edge.src==edge.dst)return IoStatus::ok;
              const auto owner=ring?ring_order.owner(edge.src,step,distribution):distribution?edge.src:edge.dst;
              const auto bytes=allreduce&&!tree?stripe.count(owner):count;
              if(!bytes)return IoStatus::ok;
              return transfer(edge,off,allreduce&&!tree?stripe.offset(owner):off,bytes);
            };
            for(const auto& wave:(tree&&distribution?broadcast:schedule)){
              if(stopped->load())return IoStatus::closed;
              if(wave.used==1){
                auto io=run_edge(wave.edges[0]);if(io!=IoStatus::ok)return io;
                continue;
              }
              std::array<std::future<IoStatus>,distributed_scatter_parallelism> jobs{};
              auto stop=[&](IoStatus io){std::lock_guard guard(mutex);fail_locked(io);};
              std::size_t launched=0;
              try{
                for(std::size_t k=0;k<wave.used;++k){
                  if(stopped->load())break;
                  const auto edge=wave.edges[k];
                  jobs[launched]=std::async(std::launch::async,[&,edge]{
                    IoStatus io=IoStatus::error;
                    try{io=run_edge(edge);}catch(...){}
                    if(io!=IoStatus::ok)stop(io);
                    return io;
                  });
                  ++launched;
                }
              }catch(...){stop(IoStatus::error);}
              for(std::size_t k=0;k<launched;++k){
                try{auto io=jobs[k].get();if(io!=IoStatus::ok)stop(io);}
                catch(...){stop(IoStatus::error);}
              }
              if(stopped->load()){
                std::lock_guard guard(mutex);
                return failure==IoStatus::ok?IoStatus::closed:failure;
              }
              if(launched!=wave.used)return IoStatus::error;
            }
            }
            return IoStatus::ok;
            };
            auto rc=phase(gather);if(rc!=IoStatus::ok)return rc;
            if(allreduce){
              if(stopped->load())return IoStatus::closed;
              for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(tile_marker(allreduce_commit_tag,sequences[i],off));if(io!=IoStatus::ok)return io;}
              for(std::size_t i=0;i<n;++i){auto io=expect_tile(*peers[i],applied_tag,sequences[i],off);if(io!=IoStatus::ok)return io;}
              rc=phase(true);if(rc!=IoStatus::ok)return rc;
            }
            // Scatter writes only at commit; gather writes distinct output
            // shards during edges. Exact own-shard alias is safe for both.
            // No tile is confirmed until every rank has fenced.
            if(stopped->load())return IoStatus::closed;
            for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(tile_marker(commit_tag,sequences[i],off));if(io!=IoStatus::ok)return io;}
            for(std::size_t i=0;i<n;++i){auto io=expect_tile(*peers[i],applied_tag,sequences[i],off);if(io!=IoStatus::ok)return io;}
            if(stopped->load())return IoStatus::closed;
            for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(tile_marker(confirmed_tag,sequences[i],off));if(io!=IoStatus::ok)return io;}
            off+=allreduce&&!tree?stripe.size(n):count;
          }
          return IoStatus::ok;
        }
      }
      if(gpu_reduce_group&&pending[0].gpu&&(gpu_reduce_request(req)||(narrow_group&&narrow_reduce_request(req))||(fp8_reduce_group&&fp8_reduce_request(req))||(fp64_reduce_group&&fp64_sum_request(req,2))||(extrema_group&&extrema_request(req,2))||(narrow_extrema_group&&narrow_extrema_request(req,2))||(arithmetic_group&&arithmetic_request(req,2))||(narrow_arithmetic_group&&narrow_arithmetic_request(req,2))||(integer_reduce_group&&integer_reduce_request(req,2))||(integer_average_group&&integer_average_request(req,2)))&&n>1){
        const auto cap=std::min(sh->tile,integer_average_request(req,req.op)?integer_average_tile(req):fp8_storage(req.type)?distributed_fp8_reduce_tile:distributed_gpu_reduce_tile);
        std::vector<std::uint8_t> data(static_cast<std::size_t>(std::min<std::uint64_t>(cap,req.bytes)));
        for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(marker(gpu_reduce_ready_tag,sequences[i]));if(io!=IoStatus::ok)return io;}
        for(std::uint64_t off=0;off<req.bytes;){
          if(stopped->load())return IoStatus::closed;
          const auto count=static_cast<std::size_t>(std::min<std::uint64_t>(cap,req.bytes-off));
          auto part=std::span(data).first(count);
          for(std::size_t rank=1;rank<n;++rank){
            auto io=peers[rank]->read_exact(part);if(io!=IoStatus::ok)return io;
            io=peers[0]->write_exact(part);if(io!=IoStatus::ok)return io;
          }
          auto io=peers[0]->read_exact(part);if(io!=IoStatus::ok)return io;
          for(std::size_t rank=0;rank<n;++rank){io=peers[rank]->write_exact(part);if(io!=IoStatus::ok)return io;}
          for(std::size_t rank=0;rank<n;++rank){io=expect_tile(*peers[rank],receipt_tag,sequences[rank],off);if(io!=IoStatus::ok)return io;}
          for(std::size_t rank=0;rank<n;++rank){io=peers[rank]->write_exact(tile_marker(commit_tag,sequences[rank],off));if(io!=IoStatus::ok)return io;}
          for(std::size_t rank=0;rank<n;++rank){io=expect_tile(*peers[rank],applied_tag,sequences[rank],off);if(io!=IoStatus::ok)return io;}
          if(stopped->load())return IoStatus::closed;
          for(std::size_t rank=0;rank<n;++rank){io=peers[rank]->write_exact(tile_marker(confirmed_tag,sequences[rank],off));if(io!=IoStatus::ok)return io;}
          off+=count;
        }
        return IoStatus::ok;
      }
      const auto factor=req.op==0?std::size_t{1}:req.op==3?n*n:n;
      std::vector<std::uint8_t> data(tile*factor);
      for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(marker(tensor_ready(window,half),sequences[i]));if(io!=IoStatus::ok)return io;}
      auto stage=[&](std::uint64_t off,std::size_t bytes)->IoStatus{
        std::size_t at=0;
        for(std::size_t i=0;i<n;++i){
          const auto local=shape(req,n,i);
          const auto count=local->input?(req.op==3?bytes*n:bytes):0;
          if(count){
            auto io=peers[i]->read_exact(std::span(data).subspan(at,count));
            if(io!=IoStatus::ok)return io;at+=count;
          }
        }
        const auto width=req.op==3?bytes*n:bytes;
        if(req.op>=2&&req.op!=distributed_split_control_op&&n>1){
          const auto element=distributed_width(req.type,req.op);
          // Half/BF16 narrow once after FP32 accumulation; FP64 never
          // passes through float. AVG divides once after the rank sum.
          for(std::size_t j=0;j<width;j+=element){
            if(integer_type(req.type)){
              store_integer(data,j,element,reduce_integer(data,j,width,n,req.type,req.reduction));
            }else if(req.type==DistributedType::f64){
              double value=load_f64(data,j);
              for(std::size_t i=1;i<n;++i)value=combine(value,load_f64(data,i*width+j),req.reduction);
              if(req.reduction==DistributedReduction::avg)value/=static_cast<double>(n);
              store_f64(data,j,value);
            }else{
              float value=load_sum(data,j,req.type);
              for(std::size_t i=1;i<n;++i)value=combine(value,load_sum(data,i*width+j,req.type),req.reduction);
              if(req.reduction==DistributedReduction::avg)value/=static_cast<float>(n);
              store_sum(data,j,value,req.type);
            }
          }
        }
        for(std::size_t i=0;i<n;++i){
          const auto start=req.op==3?i*bytes:0;
          auto io=peers[i]->write_exact(std::span<const std::uint8_t>(data).subspan(start,(req.op==1||req.op==distributed_split_control_op)?bytes*n:bytes));
          if(io!=IoStatus::ok)return io;
        }
        for(std::size_t i=0;i<n;++i){auto io=expect_tile(*peers[i],receipt_tag,sequences[i],off);if(io!=IoStatus::ok)return io;}
        return IoStatus::ok;
      };
      auto commit=[&](std::uint64_t off)->IoStatus{
        for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(tile_marker(commit_tag,sequences[i],off));if(io!=IoStatus::ok)return io;}
        return IoStatus::ok;
      };
      auto confirm=[&](std::uint64_t off)->IoStatus{
        // No rank receives success before all actual output writes
        // (and any device fence) have been acknowledged.
        for(std::size_t i=0;i<n;++i){auto io=expect_tile(*peers[i],applied_tag,sequences[i],off);if(io!=IoStatus::ok)return io;}
        for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(tile_marker(confirmed_tag,sequences[i],off));if(io!=IoStatus::ok)return io;}
        return IoStatus::ok;
      };
      for(std::uint64_t off=0;off<req.bytes;){
        const auto bytes=static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-off));
        auto io=stage(off,bytes);if(io!=IoStatus::ok)return io;
        io=commit(off);if(io!=IoStatus::ok)return io;
        const auto next=off+bytes;
        const auto following=window?static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-next)):0;
        if(following){io=stage(next,following);if(io!=IoStatus::ok)return io;}
        io=confirm(off);if(io!=IoStatus::ok)return io;
        if(following){
          io=commit(next);if(io!=IoStatus::ok)return io;
          io=confirm(next);if(io!=IoStatus::ok)return io;
        }
        off=next+following;
      }
      return IoStatus::ok;
    };
    auto transfer_pair=[&](std::size_t sender,std::size_t receiver,DistributedRequest req,bool window,bool half,bool direct)->IoStatus{
      auto& src=*peers[sender];auto& dst=*peers[receiver];
      const auto ss=sequences[sender],rs=sequences[receiver];
      const bool duplex=req.op==distributed_exchange_op;
      if(direct&&!duplex){
        auto io=src.write_exact(marker(direct_probe_tag,ss));if(io!=IoStatus::ok)return io;
        io=dst.write_exact(marker(direct_probe_tag,rs));if(io!=IoStatus::ok)return io;
        std::array<std::uint8_t,24> a{},b{};
        io=src.read_exact(a);if(io!=IoStatus::ok)return io;
        io=dst.read_exact(b);if(io!=IoStatus::ok)return io;
        const auto x=get(a,0,8),y=get(b,0,8);
        const auto mask=std::uint64_t(direct_reuse_group?direct_mask:direct_legacy_mask);
        if(!peer_bit(x)||!peer_bit(y)||(get(a,16,8)&~mask)||(get(b,16,8)&~mask))return IoStatus::invalid_frame;
        if(x!=y&&(get(a,8,8)&peer_bit(y))&&(get(b,8,8)&peer_bit(x))){
          io=src.write_exact(marker(direct_ready_tag,ss));if(io!=IoStatus::ok)return io;
          io=dst.write_exact(marker(direct_ready_tag,rs));if(io!=IoStatus::ok)return io;
          io=src.write_exact(b);if(io!=IoStatus::ok)return io;
          io=dst.write_exact(a);if(io!=IoStatus::ok)return io;
          if(get(a,16,8)&get(b,16,8)&direct_reuse){
            std::array<std::uint8_t,1> sp{},dp{};
            io=src.read_exact(sp);if(io!=IoStatus::ok)return io;
            io=dst.read_exact(dp);if(io!=IoStatus::ok)return io;
            if(sp[0]>1||dp[0]>1)return IoStatus::invalid_frame;
            if(!sp[0]||!dp[0]){
              io=src.write_exact(marker(reuse_reset_tag,ss));if(io!=IoStatus::ok)return io;
              io=dst.write_exact(marker(reuse_reset_tag,rs));if(io!=IoStatus::ok)return io;
              io=expect(src,reuse_ack_tag,ss);if(io!=IoStatus::ok)return io;
              io=expect(dst,reuse_ack_tag,rs);if(io!=IoStatus::ok)return io;
            }
            io=src.write_exact(marker(reuse_go_tag,ss));if(io!=IoStatus::ok)return io;
            io=dst.write_exact(marker(reuse_go_tag,rs));if(io!=IoStatus::ok)return io;
          }
          for(std::uint64_t off=0;off<req.bytes;){
            std::array<std::uint8_t,34> ticket{};
            struct Clean {std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(b.data(),b.size());}} clean{ticket};
            io=dst.read_exact(ticket);if(io!=IoStatus::ok)return io;
            if(!get(ticket,0,2))return IoStatus::invalid_frame;
            io=src.write_exact(ticket);if(io!=IoStatus::ok)return io;
            io=expect_tile(src,applied_tag,ss,off);if(io!=IoStatus::ok)return io;
            io=expect_tile(dst,applied_tag,rs,off);if(io!=IoStatus::ok)return io;
            io=dst.write_exact(tile_marker(confirmed_tag,rs,off));if(io!=IoStatus::ok)return io;
            io=src.write_exact(tile_marker(confirmed_tag,ss,off));if(io!=IoStatus::ok)return io;
            off+=std::min<std::uint64_t>(peer_transfer_limit,req.bytes-off);
          }
          return IoStatus::ok;
        }
      }
      const auto sh=shape(req,n,sender);
      if(!sh)return IoStatus::invalid_frame;
      const auto tile=static_cast<std::size_t>(std::min<std::uint64_t>(req.bytes,half?AdaptiveTile::half(sh->tile,distributed_width(req.type,req.op)):sh->tile));
      std::vector<std::uint8_t> data(tile*(duplex?2:1));
      auto io=src.write_exact(marker(tensor_ready(window,half),ss));if(io!=IoStatus::ok)return io;
      io=dst.write_exact(marker(tensor_ready(window,half),rs));if(io!=IoStatus::ok)return io;
      auto stage=[&](std::uint64_t off,std::size_t count)->IoStatus{
        IoStatus io;
        auto bytes=std::span(data).first(count);
        io=src.read_exact(bytes);if(io!=IoStatus::ok)return io;
        // Both clients submit input before reading output. Drain both
        // inputs into distinct bounded regions before sending either
        // output, otherwise a full socket window can deadlock.
        if(duplex){
          auto reverse=std::span(data).subspan(tile,count);
          io=dst.read_exact(reverse);if(io!=IoStatus::ok)return io;
          io=src.write_exact(reverse);if(io!=IoStatus::ok)return io;
        }
        io=dst.write_exact(bytes);if(io!=IoStatus::ok)return io;
        if(duplex){io=expect_tile(src,receipt_tag,ss,off);if(io!=IoStatus::ok)return io;}
        return expect_tile(dst,receipt_tag,rs,off);
      };
      auto commit=[&](std::uint64_t off)->IoStatus{
        auto io=src.write_exact(tile_marker(commit_tag,ss,off));if(io!=IoStatus::ok)return io;
        return dst.write_exact(tile_marker(commit_tag,rs,off));
      };
      auto confirm=[&](std::uint64_t off)->IoStatus{
        auto io=expect_tile(src,applied_tag,ss,off);if(io!=IoStatus::ok)return io;
        io=expect_tile(dst,applied_tag,rs,off);if(io!=IoStatus::ok)return io;
        // Neither peer advances before all participating output fences.
        io=dst.write_exact(tile_marker(confirmed_tag,rs,off));if(io!=IoStatus::ok)return io;
        return src.write_exact(tile_marker(confirmed_tag,ss,off));
      };
      for(std::uint64_t off=0;off<req.bytes;){
        const auto count=static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-off));
        io=stage(off,count);if(io!=IoStatus::ok)return io;
        io=commit(off);if(io!=IoStatus::ok)return io;
        const auto next=off+count;
        const auto following=window?static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-next)):0;
        if(following){io=stage(next,following);if(io!=IoStatus::ok)return io;}
        io=confirm(off);if(io!=IoStatus::ok)return io;
        if(following){
          io=commit(next);if(io!=IoStatus::ok)return io;
          io=confirm(next);if(io!=IoStatus::ok)return io;
        }
        off=next+following;
      }
      return IoStatus::ok;
    };
    // Directed cycle members are listed in outgoing-edge order. All
    // inputs for a tile must be drained before any output is sent.
    // A rank receives the immediately preceding member's payload.
    auto transfer_cycle=[&](std::span<const std::size_t> cycle,DistributedRequest req,bool window,bool half)->IoStatus{
      const auto sh=shape(req,n,cycle.front());
      if(!sh||cycle.size()<3)return IoStatus::invalid_frame;
      bool direct=direct_cycle_group;
      for(auto rank:cycle)direct=direct&&pending[rank].direct;
      if(direct){
        std::array<std::array<std::uint8_t,24>,collective_rank_limit> dirs{};
        for(auto rank:cycle){auto io=peers[rank]->write_exact(marker(cycle_probe_tag,sequences[rank]));if(io!=IoStatus::ok)return io;}
        std::uint64_t seen_ids=0;bool reuse=true,compatible=true;
        for(auto rank:cycle){
          auto io=peers[rank]->read_exact(dirs[rank]);if(io!=IoStatus::ok)return io;
          const auto bit=peer_bit(get(dirs[rank],0,8)),routes=get(dirs[rank],16,8);
          if(!bit||(routes&~std::uint64_t(direct_mask)))return IoStatus::invalid_frame;
          if(seen_ids&bit)compatible=false;
          seen_ids|=bit;reuse=reuse&&bool(routes&direct_reuse);
        }
        for(std::size_t j=0;j<cycle.size();++j){
          const auto rank=cycle[j],dst=cycle[(j+1)%cycle.size()],src=cycle[(j+cycle.size()-1)%cycle.size()];
          const auto allowed=get(dirs[rank],8,8);
          compatible=compatible&&bool(allowed&peer_bit(get(dirs[dst],0,8)))&&bool(allowed&peer_bit(get(dirs[src],0,8)));
        }
        if(compatible){
          // A single unanimous reuse gate covers both directions.
          // Strip reuse-only flags for all peers if any cannot reuse.
          if(!reuse)for(auto rank:cycle)put(dirs[rank],16,get(dirs[rank],16,8)&direct_legacy_mask,8);
          for(std::size_t j=0;j<cycle.size();++j){
            const auto rank=cycle[j],dst=cycle[(j+1)%cycle.size()],src=cycle[(j+cycle.size()-1)%cycle.size()];
            auto io=peers[rank]->write_exact(marker(reuse?cycle_reuse_tag:cycle_ready_tag,sequences[rank]));if(io!=IoStatus::ok)return io;
            io=peers[rank]->write_exact(dirs[dst]);if(io!=IoStatus::ok)return io;
            io=peers[rank]->write_exact(dirs[src]);if(io!=IoStatus::ok)return io;
          }
          if(reuse){
            bool reset=false;
            for(auto rank:cycle){
              std::array<std::uint8_t,2> probe{};
              auto io=peers[rank]->read_exact(probe);if(io!=IoStatus::ok)return io;
              if(probe[0]>1||probe[1]>1)return IoStatus::invalid_frame;
              reset=reset||!probe[0]||!probe[1];
            }
            if(reset){
              for(auto rank:cycle){auto io=peers[rank]->write_exact(marker(reuse_reset_tag,sequences[rank]));if(io!=IoStatus::ok)return io;}
              for(auto rank:cycle){auto io=expect(*peers[rank],reuse_ack_tag,sequences[rank]);if(io!=IoStatus::ok)return io;}
            }
            for(auto rank:cycle){auto io=peers[rank]->write_exact(marker(reuse_go_tag,sequences[rank]));if(io!=IoStatus::ok)return io;}
          }
          auto transfer_edge=[&](std::size_t j,std::uint64_t off)->IoStatus{
            if(stopped->load())return IoStatus::closed;
            const auto from=cycle[j],to=cycle[(j+1)%cycle.size()];
            auto& src=*peers[from];auto& dst=*peers[to];
            const auto ss=sequences[from],rs=sequences[to];
            auto io=src.write_exact(tile_marker(cycle_send_tag,ss,off));if(io!=IoStatus::ok)return io;
            io=dst.write_exact(tile_marker(cycle_recv_tag,rs,off));if(io!=IoStatus::ok)return io;
            std::array<std::uint8_t,34> ticket{};
            struct Clean {std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(b.data(),b.size());}} clean{ticket};
            io=dst.read_exact(ticket);if(io!=IoStatus::ok)return io;
            if(!get(ticket,0,2))return IoStatus::invalid_frame;
            io=src.write_exact(ticket);if(io!=IoStatus::ok)return io;
            io=expect_tile(src,applied_tag,ss,off);if(io!=IoStatus::ok)return io;
            io=expect_tile(dst,applied_tag,rs,off);if(io!=IoStatus::ok)return io;

            return IoStatus::ok;
          };
          // Colour the directed ring into disjoint matchings. Even rings
          // need two colours; odd rings reserve the wrap edge for a third.
          // No rank can own more than one TLS stream/RPC at any instant.
          // V21 clients already accept either local command order, so
          // this is a coordinator-only optimization, not a wire change.
          const auto paired=cycle.size()-(cycle.size()%2);
          auto run_wave=[&](std::span<const std::size_t> edges,std::uint64_t off)->IoStatus{
            if(edges.empty())return IoStatus::ok;
            if(edges.size()==1)return transfer_edge(edges.front(),off);
            std::array<std::future<IoStatus>,distributed_cycle_parallelism> jobs{};
            auto fail=[&](IoStatus io){
              std::lock_guard guard(mutex);fail_locked(io);
            };
            std::size_t launched=0;
            try{
              for(auto index:edges){
                if(stopped->load())break;
                jobs[launched]=std::async(std::launch::async,[&,index,off]{
                  IoStatus io=IoStatus::error;
                  try{io=transfer_edge(index,off);}catch(...){}
                  if(io!=IoStatus::ok)fail(io);
                  return io;
                });
                ++launched;
              }
            }catch(...){fail(IoStatus::error);}
            // Every started worker is joined before reusing a rank or
            // issuing the global confirmation. Preserve the first error.
            for(std::size_t k=0;k<launched;++k){
              try{const auto io=jobs[k].get();if(io!=IoStatus::ok)fail(io);}
              catch(...){fail(IoStatus::error);}
            }
            if(stopped->load()){
              std::lock_guard guard(mutex);
              return failure==IoStatus::ok?IoStatus::closed:failure;
            }
            return launched==edges.size()?IoStatus::ok:IoStatus::error;
          };
          for(std::uint64_t off=0;off<req.bytes;){
            if(stopped->load())return IoStatus::closed;
            // All overlapping ranks must finish their private snapshot
            // before the first receiver is permitted to modify output.
            for(auto rank:cycle)if(pending[rank].stage){
              auto io=peers[rank]->write_exact(tile_marker(cycle_stage_tag,sequences[rank],off));if(io!=IoStatus::ok)return io;
            }
            for(auto rank:cycle)if(pending[rank].stage){
              auto io=expect_tile(*peers[rank],cycle_staged_tag,sequences[rank],off);if(io!=IoStatus::ok)return io;
            }
            if(stopped->load())return IoStatus::closed;
            for(std::size_t colour=0;colour<2;++colour){
              std::array<std::size_t,distributed_cycle_parallelism> wave{};
              std::size_t used=0;
              for(std::size_t index=colour;index<paired;index+=2){
                wave[used++]=index;
                if(used==wave.size()){
                  auto io=run_wave(std::span(wave).first(used),off);
                  if(io!=IoStatus::ok)return io;
                  used=0;
                }
              }
              auto io=run_wave(std::span(wave).first(used),off);
              if(io!=IoStatus::ok)return io;
            }
            if(paired!=cycle.size()){
              auto io=transfer_edge(cycle.size()-1,off);
              if(io!=IoStatus::ok)return io;
            }
            if(stopped->load())return IoStatus::closed;
            for(auto rank:cycle){auto io=peers[rank]->write_exact(tile_marker(confirmed_tag,sequences[rank],off));if(io!=IoStatus::ok)return io;}
            off+=std::min<std::uint64_t>(peer_transfer_limit,req.bytes-off);
          }
          return IoStatus::ok;
        }
      }
      const auto tile=static_cast<std::size_t>(std::min<std::uint64_t>(req.bytes,half?AdaptiveTile::half(sh->tile,distributed_width(req.type,req.op)):sh->tile));
      std::vector<std::uint8_t> data(tile*cycle.size());
      for(auto rank:cycle){
        auto io=peers[rank]->write_exact(marker(tensor_ready(window,half),sequences[rank]));
        if(io!=IoStatus::ok)return io;
      }
      auto stage=[&](std::uint64_t off,std::size_t bytes)->IoStatus{
        for(std::size_t j=0;j<cycle.size();++j){
          auto io=peers[cycle[j]]->read_exact(std::span(data).subspan(j*tile,bytes));
          if(io!=IoStatus::ok)return io;
        }
        for(std::size_t j=0;j<cycle.size();++j){
          auto io=peers[cycle[(j+1)%cycle.size()]]->write_exact(std::span<const std::uint8_t>(data).subspan(j*tile,bytes));
          if(io!=IoStatus::ok)return io;
        }
        for(auto rank:cycle){auto io=expect_tile(*peers[rank],receipt_tag,sequences[rank],off);if(io!=IoStatus::ok)return io;}
        return IoStatus::ok;
      };
      auto commit=[&](std::uint64_t off)->IoStatus{
        for(auto rank:cycle){auto io=peers[rank]->write_exact(tile_marker(commit_tag,sequences[rank],off));if(io!=IoStatus::ok)return io;}
        return IoStatus::ok;
      };
      auto confirm=[&](std::uint64_t off)->IoStatus{
        for(auto rank:cycle){auto io=expect_tile(*peers[rank],applied_tag,sequences[rank],off);if(io!=IoStatus::ok)return io;}
        for(auto rank:cycle){auto io=peers[rank]->write_exact(tile_marker(confirmed_tag,sequences[rank],off));if(io!=IoStatus::ok)return io;}
        return IoStatus::ok;
      };
      for(std::uint64_t off=0;off<req.bytes;){
        const auto bytes=static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-off));
        auto io=stage(off,bytes);if(io!=IoStatus::ok)return io;
        io=commit(off);if(io!=IoStatus::ok)return io;
        const auto next=off+bytes;
        const auto following=window?static_cast<std::size_t>(std::min<std::uint64_t>(tile,req.bytes-next)):0;
        // The second input/output may be staged, but permission to
        // write it is withheld until every first-tile fence succeeds.
        if(following){io=stage(next,following);if(io!=IoStatus::ok)return io;}
        io=confirm(off);if(io!=IoStatus::ok)return io;
        if(following){
          io=commit(next);if(io!=IoStatus::ok)return io;
          io=confirm(next);if(io!=IoStatus::ok)return io;
        }
        off=next+following;
      }
      return IoStatus::ok;
    };
    struct BatchEdge {std::size_t from=0,to=0,send_index=0,recv_index=0;std::uint64_t bytes=0;bool half=false;};
    auto transfer_batch=[&](std::span<const std::size_t> members,std::span<const BatchEdge> edges,bool window)->IoStatus{
      // Each worker owns two distinct posted TLS streams. Independent
      // edges can advance even while another receiver fences its GPU.
      // The four private scratch buffers share the original 8 MiB budget.
      auto transfer_edge=[&](BatchEdge edge)->IoStatus{
        auto& src=*peers[edge.from];auto& dst=*peers[edge.to];
        const auto ss=sequences[edge.from],rs=sequences[edge.to];
        if(pending[edge.from].direct&&pending[edge.to].direct){
          if(stopped->load())return IoStatus::closed;
          auto io=src.write_exact(batch_command(batch_direct_tag,ss,edge.send_index,0,edge.bytes));if(io!=IoStatus::ok)return io;
          io=dst.write_exact(batch_command(batch_direct_tag,rs,edge.recv_index,0,edge.bytes));if(io!=IoStatus::ok)return io;
          std::array<std::uint8_t,24> a{},b{};
          io=src.read_exact(a);if(io!=IoStatus::ok)return io;
          io=dst.read_exact(b);if(io!=IoStatus::ok)return io;
          const auto x=get(a,0,8),y=get(b,0,8);
          const auto mask=std::uint64_t(direct_reuse_group?direct_mask:direct_legacy_mask);
          if(!peer_bit(x)||!peer_bit(y)||(get(a,16,8)&~mask)||(get(b,16,8)&~mask))return IoStatus::invalid_frame;
          if(x!=y&&(get(a,8,8)&peer_bit(y))&&(get(b,8,8)&peer_bit(x))){
            io=src.write_exact(marker(direct_ready_tag,ss));if(io!=IoStatus::ok)return io;
            io=dst.write_exact(marker(direct_ready_tag,rs));if(io!=IoStatus::ok)return io;
            io=src.write_exact(b);if(io!=IoStatus::ok)return io;
            io=dst.write_exact(a);if(io!=IoStatus::ok)return io;
            if(get(a,16,8)&get(b,16,8)&direct_reuse){
              std::array<std::uint8_t,1> sp{},dp{};
              io=src.read_exact(sp);if(io!=IoStatus::ok)return io;
              io=dst.read_exact(dp);if(io!=IoStatus::ok)return io;
              if(sp[0]>1||dp[0]>1)return IoStatus::invalid_frame;
              if(!sp[0]||!dp[0]){
                io=src.write_exact(marker(reuse_reset_tag,ss));if(io!=IoStatus::ok)return io;
                io=dst.write_exact(marker(reuse_reset_tag,rs));if(io!=IoStatus::ok)return io;
                io=expect(src,reuse_ack_tag,ss);if(io!=IoStatus::ok)return io;
                io=expect(dst,reuse_ack_tag,rs);if(io!=IoStatus::ok)return io;
              }
              io=src.write_exact(marker(reuse_go_tag,ss));if(io!=IoStatus::ok)return io;
              io=dst.write_exact(marker(reuse_go_tag,rs));if(io!=IoStatus::ok)return io;
            }
            for(std::uint64_t off=0;off<edge.bytes;){
              if(stopped->load())return IoStatus::closed;
              const auto count=std::min<std::uint64_t>(peer_transfer_limit,edge.bytes-off);
              std::array<std::uint8_t,34> ticket{};
              struct Clean {std::array<std::uint8_t,34>& b;~Clean(){OPENSSL_cleanse(b.data(),b.size());}} clean{ticket};
              io=dst.read_exact(ticket);if(io!=IoStatus::ok)return io;
              if(!get(ticket,0,2))return IoStatus::invalid_frame;
              io=src.write_exact(ticket);if(io!=IoStatus::ok)return io;
              std::array<std::uint8_t,40> receipt{};
              io=src.read_exact(receipt);if(io!=IoStatus::ok)return io;
              if(receipt!=batch_command(applied_tag,ss,edge.send_index,off,count))return IoStatus::invalid_frame;
              io=dst.read_exact(receipt);if(io!=IoStatus::ok)return io;
              if(receipt!=batch_command(applied_tag,rs,edge.recv_index,off,count))return IoStatus::invalid_frame;
              if(stopped->load())return IoStatus::closed;
              io=dst.write_exact(batch_command(confirmed_tag,rs,edge.recv_index,off,count));if(io!=IoStatus::ok)return io;
              io=src.write_exact(batch_command(confirmed_tag,ss,edge.send_index,off,count));if(io!=IoStatus::ok)return io;
              off+=count;
            }
            return IoStatus::ok;
          }

          io=src.write_exact(marker(direct_decline_tag,ss));if(io!=IoStatus::ok)return io;
          io=dst.write_exact(marker(direct_decline_tag,rs));if(io!=IoStatus::ok)return io;
        }
        const auto capacity=static_cast<std::size_t>(std::min<std::uint64_t>(edge.bytes,edge.half?distributed_batch_tile_budget/2:distributed_batch_tile_budget));
        std::vector<std::uint8_t> scratch(capacity);
        auto stage=[&](std::uint64_t off,std::size_t count)->IoStatus{
          if(stopped->load())return IoStatus::closed;
          auto data=std::span(scratch).first(count);
          auto io=src.write_exact(batch_command(batch_tile_tag,ss,edge.send_index,off,count,edge.half));if(io!=IoStatus::ok)return io;
          io=dst.write_exact(batch_command(batch_tile_tag,rs,edge.recv_index,off,count,edge.half));if(io!=IoStatus::ok)return io;
          io=src.read_exact(data);if(io!=IoStatus::ok)return io;
          return dst.write_exact(data);
        };
        auto confirm=[&](std::uint64_t off,std::size_t count)->IoStatus{
          std::array<std::uint8_t,40> receipt{};
          auto io=dst.read_exact(receipt);if(io!=IoStatus::ok)return io;
          if(receipt!=batch_command(applied_tag,rs,edge.recv_index,off,count))return IoStatus::invalid_frame;
          if(stopped->load())return IoStatus::closed;
          io=dst.write_exact(batch_command(confirmed_tag,rs,edge.recv_index,off,count));if(io!=IoStatus::ok)return io;
          return src.write_exact(batch_command(confirmed_tag,ss,edge.send_index,off,count));
        };
        for(std::uint64_t off=0;off<edge.bytes;){
          const auto count=static_cast<std::size_t>(std::min<std::uint64_t>(capacity,edge.bytes-off));
          auto io=stage(off,count);if(io!=IoStatus::ok)return io;
          const auto next=off+count;
          const auto tail=window?static_cast<std::size_t>(std::min<std::uint64_t>(capacity,edge.bytes-next)):0;
          if(tail){io=stage(next,tail);if(io!=IoStatus::ok)return io;}
          io=confirm(off,count);if(io!=IoStatus::ok)return io;
          if(tail){io=confirm(next,tail);if(io!=IoStatus::ok)return io;}
          off=next+tail;
        }
        return IoStatus::ok;
      };
      struct Slot {
        std::size_t index=0;
        bool done=false;
        std::future<IoStatus> job;
      };
      // States and completion notifications are protected by the same
      // mutex as the rank readers. Keep all referenced storage alive
      // until every worker has returned, including on allocation errors.
      std::array<std::uint8_t,collective_rank_limit*distributed_batch_limit> states{};
      std::array<Slot,distributed_batch_parallelism> slots{};
      struct Join {
        std::array<Slot,distributed_batch_parallelism>& slots;
        ~Join(){for(auto& slot:slots)if(slot.job.valid())slot.job.wait();}
      } join{slots};
      for(auto rank:members){auto io=peers[rank]->write_exact(marker(window?window_ready_tag:ready_tag,sequences[rank]));if(io!=IoStatus::ok)return io;}
      {
        std::unique_lock lock(mutex);
        std::size_t completed=0;
        while(completed<edges.size()){
          if(stopped->load())return failure==IoStatus::ok?IoStatus::closed:failure;
          std::array<bool,collective_rank_limit> busy{};
          for(auto& slot:slots){
            if(!slot.job.valid())continue;
            if(slot.done){
              // No more TLS or mutex access after publishing done.
              auto io=slot.job.get();
              if(io!=IoStatus::ok)return io;
              states[slot.index]=2;slot.done=false;++completed;
            }else{
              const auto edge=edges[slot.index];
              busy[edge.from]=busy[edge.to]=true;
            }
          }
          if(completed==edges.size())break;
          for(std::size_t i=0;i<edges.size();++i){
            if(states[i])continue;
            const auto edge=edges[i];
            if(busy[edge.from]||busy[edge.to])continue;
            // FIFO per directed pair, not a global barrier: an earlier
            // unrelated or conflicting edge may remain parked.
            bool fifo=true;
            for(std::size_t j=0;j<i;++j)
              if(states[j]!=2&&edges[j].from==edge.from&&edges[j].to==edge.to){fifo=false;break;}
            if(!fifo)continue;
            auto at=std::find_if(slots.begin(),slots.end(),[](auto& slot){return !slot.job.valid();});
            if(at==slots.end())break;
            auto* slot=&*at;slot->index=i;slot->done=false;
            try{
              slot->job=std::async(std::launch::async,[&,slot,edge]{
                IoStatus io=IoStatus::error;
                try{io=transfer_edge(edge);}catch(...){}
                {
                  std::lock_guard guard(mutex);
                  slot->done=true;
                  if(io!=IoStatus::ok)fail_locked(io);
                  changed.notify_all();
                }
                return io;
              });
            }catch(...){
              fail_locked(IoStatus::error);return IoStatus::error;
            }
            states[i]=1;busy[edge.from]=busy[edge.to]=true;
          }
          // Workers publish completion under mutex; no lost wakeup.
          // Readers can also wake this wait on group failure.
          changed.wait(lock,[&]{
            return stopped->load()||std::any_of(slots.begin(),slots.end(),[](auto& slot){return slot.done;});
          });
        }
      }
      // The join/terminal marker is component-wide. Individual tile
      // confirmations are not a successful group return.
      for(auto rank:members){auto io=peers[rank]->write_exact(batch_command(batch_end_tag,sequences[rank]));if(io!=IoStatus::ok)return io;}
      return IoStatus::ok;
    };
    struct Pair {std::size_t a=0,b=0;DistributedRequest req{};TcpDeadline deadline{};bool window=false,half=false,direct=false;};
    struct ActivePair {
      Pair pair{};
      std::future<IoStatus> job;
      bool done=false;
    };
    std::array<ActivePair,distributed_pair_parallelism> active{};
    // Active futures are destroyed before StopReaders (and all captured
    // state), and the main lock is destroyed before any future joins.
    // On early return, request stop before joining active workers.
    struct JoinPairs {
      std::array<ActivePair,distributed_pair_parallelism>& active;
      ~JoinPairs(){for(auto& slot:active)if(slot.job.valid())slot.job.wait();}
    } join_pairs{active};
    StopReaders stop_pairs{mutex,changed,*stopped};
    std::unique_lock lock(mutex);
    for(;;){
      if(stopped->load())return failure;
      std::array<bool,collective_rank_limit> reserved{};
      std::size_t running=0;
      for(auto& slot:active){
        if(!slot.job.valid())continue;
        if(slot.done){
          // done is published under this mutex after all TLS access.
          // The worker has no remaining mutex acquisition.
          auto io=slot.job.get();
          if(io!=IoStatus::ok)return io;
          pending[slot.pair.a].ready=pending[slot.pair.b].ready=false;
          slot.done=false;changed.notify_all();
        }else{
          reserved[slot.pair.a]=reserved[slot.pair.b]=true;++running;
        }
      }
      // Discover a complete connected component of posted batches.
      // Match each directed pair FIFO; no payload until every local
      // message has exactly one reciprocal descriptor.
      bool batch_executed=false;
      if(!running){
        for(std::size_t start=0;start<n;++start){
          if(!pending[start].ready||pending[start].req.op!=batch_op)continue;
          std::array<std::size_t,collective_rank_limit> members{};
          std::array<bool,collective_rank_limit> seen{};
          std::size_t count=1;members[0]=start;seen[start]=true;
          bool complete=true;
          auto end=TcpDeadline::max();
          for(std::size_t pos=0;pos<count;++pos){
            auto rank=members[pos];
            const auto& batch=pending[rank];
            if(!batch.ready||batch.req.op!=batch_op){complete=false;break;}
            end=std::min(end,batch.deadline);
            for(std::size_t j=0;j<batch.count;++j){
              auto target=batch.messages[j].peer;
              if(!seen[target]){seen[target]=true;members[count++]=target;}
            }
          }
          if(!complete)continue;
          std::array<std::array<bool,distributed_batch_limit>,collective_rank_limit> matched{};
          std::array<BatchEdge,collective_rank_limit*distributed_batch_limit> edges{};
          std::size_t used=0;
          for(std::size_t pos=0;pos<count;++pos){
            const auto rank=members[pos];const auto& batch=pending[rank];
            for(std::size_t j=0;j<batch.count;++j){
              auto m=batch.messages[j];if(!m.send)continue;
              const auto& target=pending[m.peer];
              std::size_t k=0;
              for(;k<target.count;++k){
                auto r=target.messages[k];
                if(!r.send&&r.peer==rank&&!matched[m.peer][k])break;
              }
              if(k==target.count||target.messages[k].type!=m.type||target.messages[k].bytes!=m.bytes)return IoStatus::invalid_frame;
              matched[rank][j]=matched[m.peer][k]=true;
              edges[used++]={rank,m.peer,j,k,m.bytes,target.half_messages[k]};
            }
          }
          for(std::size_t pos=0;pos<count;++pos){
            auto rank=members[pos];
            for(std::size_t j=0;j<pending[rank].count;++j)if(!matched[rank][j])return IoStatus::invalid_frame;
            sequences[rank]=pending[rank].seq;
          }
          auto component=std::span(members).first(count);
          bool window=batch_window_group;
          for(auto rank:component)window=window&&pending[rank].window;
          lock.unlock();
          for(auto rank:component)peers[rank]->set_deadline(end);
          auto io=transfer_batch(component,std::span(edges).first(used),window);
          lock.lock();
          if(stopped->load())return failure;
          if(io!=IoStatus::ok)return io;
          for(auto rank:component)pending[rank].ready=false;
          changed.notify_all();batch_executed=true;break;
        }
      }
      if(batch_executed)continue;
      // Admit a closed subset independently of unrelated ranks. A
      // cycle is executed only with no active pair workers, preserving
      // the existing aggregate staging bound and exclusive TLS owner.
      bool cycle_executed=false;
      if(!running){
        for(std::size_t start=0;start<n;++start){
          if(!pending[start].ready||pending[start].req.op!=distributed_cycle_op)continue;
          std::array<std::size_t,collective_rank_limit> members{};
          std::array<bool,collective_rank_limit> seen{};
          const auto req=pending[start].req;
          auto end=TcpDeadline::max();
          std::size_t count=0,rank=start;
          bool closed=false;
          while(count<n){
            if(seen[rank]){closed=rank==start;break;}
            if(!pending[rank].ready||pending[rank].req.op!=distributed_cycle_op)break;
            const auto current=pending[rank].req;
            if(current.bytes!=req.bytes||current.type!=req.type||current.reduction!=req.reduction)
              return IoStatus::invalid_frame;
            if(count&&current.source!=members[count-1])return IoStatus::invalid_frame;
            members[count++]=rank;seen[rank]=true;
            end=std::min(end,pending[rank].deadline);
            rank=current.root;
            if(rank==start){closed=true;break;}
          }
          if(!closed)continue;
          if(count<3||req.source!=members[count-1])return IoStatus::invalid_frame;
          auto cycle=std::span(members).first(count);
          bool window=cycle_window_group,half=false;
          for(auto member:cycle){sequences[member]=pending[member].seq;window=window&&pending[member].window;half=half||pending[member].half;}
          lock.unlock();
          for(auto member:cycle)peers[member]->set_deadline(end);
          auto io=transfer_cycle(cycle,req,window,half);
          lock.lock();
          if(stopped->load())return failure;
          if(io!=IoStatus::ok)return io;
          for(auto member:cycle)pending[member].ready=false;
          changed.notify_all();cycle_executed=true;break;
        }
      }
      if(cycle_executed)continue;
      std::size_t ready=0;
      bool all_collective=true,launched=false;
      auto earliest=TcpDeadline::max();
      for(std::size_t i=0;i<n;++i){
        if(!pending[i].ready||reserved[i]){all_collective=false;continue;}
        ++ready;earliest=std::min(earliest,pending[i].deadline);
        auto req=pending[i].req;
        if(distributed_peer_op(req.op)||req.op==batch_op)all_collective=false;
        const bool duplex=req.op==distributed_exchange_op;
        if((req.op!=distributed_send_op&&!duplex)||!pending[req.root].ready||reserved[req.root])continue;
        auto other=pending[req.root].req;
        if(other.op!=(duplex?distributed_exchange_op:distributed_recv_op)||other.root!=i)continue;
        if(req.bytes!=other.bytes||req.type!=other.type||req.reduction!=other.reduction)
          return IoStatus::invalid_frame;
        if(running==active.size())continue;
        auto at=std::find_if(active.begin(),active.end(),[](auto& slot){return !slot.job.valid();});
        if(at==active.end())return IoStatus::error;
        at->pair={i,req.root,req,std::min(pending[i].deadline,pending[req.root].deadline),
          peer_window_group&&pending[i].window&&pending[req.root].window,pending[i].half||pending[req.root].half,
          !duplex&&pending[i].direct&&pending[req.root].direct};
        auto* slot=&*at;
        sequences[i]=pending[i].seq;sequences[req.root]=pending[req.root].seq;
        reserved[i]=reserved[req.root]=true;++running;
        // Each worker owns a disjoint pair of posted connections, with
        // a per-pair 8 MiB budget (32 MiB maximum aggregate scratch).
        slot->job=std::async(std::launch::async,[&,slot]{
          IoStatus io=IoStatus::error;
          try{
            const auto pair=slot->pair;
            peers[pair.a]->set_deadline(pair.deadline);peers[pair.b]->set_deadline(pair.deadline);
            io=transfer_pair(pair.a,pair.b,pair.req,pair.window,pair.half,pair.direct);
          }catch(...){}
          {
            std::lock_guard guard(mutex);
            slot->done=true;
            if(io!=IoStatus::ok)fail_locked(io);
            changed.notify_all();
          }
          return io;
        });
        launched=true;
      }
      if(launched)continue; // recompute ready count and reserved endpoints
      if(ready==n){
        // All ranks are parked and no pair is runnable. A collective
        // or close must match across the whole group, independent of
        // how many P2P operations each rank previously executed.
        auto req=pending[0].req;
        if(!all_collective)return IoStatus::invalid_frame;
        for(std::size_t i=0;i<n;++i){
          if(!same(req,pending[i].req))return IoStatus::invalid_frame;
          sequences[i]=pending[i].seq;
        }
        bool window=window_group&&req.op<=3,half=false;
        for(std::size_t i=0;i<n;++i){window=window&&pending[i].window;half=half||pending[i].half;}
        lock.unlock();
        for(std::size_t i=0;i<n;++i)peers[i]->set_deadline(earliest);
        if(req.op==close_op){
          for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(marker(commit_tag,sequences[i]));if(io!=IoStatus::ok)return io;}
          return IoStatus::ok;
        }
        auto io=collective(req,window,half);
        lock.lock();
        if(stopped->load())return failure;
        if(io!=IoStatus::ok)return io;
        for(std::size_t i=0;i<n;++i)pending[i].ready=false;
        changed.notify_all();continue;
      }
      if(earliest==TcpDeadline::max())changed.wait(lock);
      else if(changed.wait_until(lock,earliest)==std::cv_status::timeout){
        // Re-evaluate deadlines after wake, including spurious wakes.
        if(std::chrono::steady_clock::now()>=earliest)return IoStatus::timeout;
      }
    }
  }catch(...){return IoStatus::error;}
}
}
IoStatus serve_distributed_group(TcpListener& listener,const TlsConfig& tls,
    std::span<const DistributedTicket> tickets,TcpDeadline join_deadline,std::chrono::milliseconds round_timeout){
  return serve_distributed_impl(listener,tls,tickets,nullptr,join_deadline,round_timeout);
}
IoStatus serve_distributed_bootstrap(TcpListener& listener,const TlsConfig& tls,const DistributedBootstrapId& id,
    TcpDeadline join_deadline,std::chrono::milliseconds round_timeout){
  return serve_distributed_impl(listener,tls,{},&id,join_deadline,round_timeout);
}
}
