// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/distributed_collective.hpp>
#include <openssl/crypto.h>
#include <bit>
#include <limits>
#include <vector>
namespace rinfabric {
namespace {
using Bytes=std::span<std::uint8_t>;
using ConstBytes=std::span<const std::uint8_t>;
constexpr std::string_view join_tag="RFJOIN01",joined_tag="RFJACK01",round_tag="RFROUND1",receipt_tag="RFRECV01",commit_tag="RFCOMM01";
constexpr std::uint32_t close_op=4;
void put(Bytes b,std::size_t off,std::uint64_t v,unsigned n){
  for(unsigned i=0;i<n;++i)b[off+i]=static_cast<std::uint8_t>(v>>(8*(n-1-i)));
}
std::uint64_t get(ConstBytes b,std::size_t off,unsigned n){
  std::uint64_t v=0;for(unsigned i=0;i<n;++i)v=(v<<8)|b[off+i];return v;
}
void tag(Bytes b,std::string_view t){std::copy(t.begin(),t.end(),b.begin());}
bool tagged(ConstBytes b,std::string_view t){return b.size()>=t.size()&&std::equal(t.begin(),t.end(),b.begin());}
bool nonzero(const DistributedTicket& t){return std::any_of(t.begin(),t.end(),[](auto b){return b!=0;});}
std::array<std::uint8_t,16> marker(std::string_view t,std::uint64_t seq){
  std::array<std::uint8_t,16> b{};tag(b,t);put(b,8,seq,8);return b;
}
IoStatus expect(TlsStream& s,std::string_view t,std::uint64_t seq){
  std::array<std::uint8_t,16> b{};auto io=s.read_exact(b);
  return io!=IoStatus::ok?io:b==marker(t,seq)?IoStatus::ok:IoStatus::invalid_frame;
}
struct Shape {std::size_t input=0,output=0,total=0;};
std::optional<Shape> shape(RendezvousRequest req,std::size_t ranks,std::size_t rank){
  if(!ranks||ranks>collective_rank_limit||rank>=ranks||req.op>3||!req.bytes||
     req.root>=ranks||(req.op&&req.root)||(req.op>=2&&req.bytes%4))return {};
  const auto factor=req.op==0?std::size_t{1}:req.op==3?ranks*ranks:ranks;
  if(req.bytes>distributed_round_budget/factor)return {};
  const auto bytes=static_cast<std::size_t>(req.bytes);
  return Shape{req.op==0?(rank==req.root?bytes:0):req.op==3?bytes*ranks:bytes,
    req.op==1?bytes*ranks:bytes,bytes*factor};
}
std::array<std::uint8_t,32> request_wire(RendezvousRequest req,std::uint64_t seq){
  std::array<std::uint8_t,32> b{};tag(b,round_tag);put(b,8,seq,8);
  put(b,16,req.op,4);put(b,20,req.root,4);put(b,24,req.bytes,8);return b;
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
}
std::unique_ptr<DistributedRank> DistributedRank::connect(std::string_view address,std::uint16_t port,
    const TlsConfig& tls,std::size_t rank,std::size_t ranks,const DistributedTicket& ticket,TcpDeadline d,IoStatus& io){
  io=IoStatus::invalid_frame;
  if(tls.role!=TlsRole::client||!ranks||ranks>collective_rank_limit||rank>=ranks||!nonzero(ticket))return {};
  try{
    auto tcp=connect_tcp(address,port,d);io=tcp.status;if(io!=IoStatus::ok)return {};
    auto stream=TlsStream::authenticate(std::move(tcp.stream),tls,d,io);if(!stream)return {};
    std::array<std::uint8_t,48> b{};tag(b,join_tag);put(b,8,rank,4);put(b,12,ranks,4);
    std::copy(ticket.begin(),ticket.end(),b.begin()+16);
    io=stream->write_exact(b);OPENSSL_cleanse(b.data()+16,ticket.size());
    if(io!=IoStatus::ok)return {};
    io=expect(*stream,joined_tag,0);if(io!=IoStatus::ok)return {};
    return std::unique_ptr<DistributedRank>(new DistributedRank(std::move(stream),rank,ranks));
  }catch(...){io=IoStatus::error;return {};}
}
IoStatus DistributedRank::submit(RendezvousRequest req,ConstBytes input,Bytes output,TcpDeadline d){
  auto fail=[&](IoStatus io){stream_.reset();return io;};
  if(!stream_)return IoStatus::closed;
  auto sh=shape(req,ranks_,rank_);
  if(!sh||input.size()!=sh->input||output.size()!=sh->output||sequence_==std::numeric_limits<std::uint64_t>::max())
    return fail(IoStatus::invalid_frame);
  try{
    // Allocate before sending. No partial publication on lost receipt.
    std::vector<std::uint8_t> staged(output.size());
    stream_->set_deadline(d);
    auto io=stream_->write_exact(request_wire(req,sequence_));if(io!=IoStatus::ok)return fail(io);
    if(!input.empty()){io=stream_->write_exact(input);if(io!=IoStatus::ok)return fail(io);}
    io=stream_->read_exact(staged);if(io!=IoStatus::ok)return fail(io);
    io=stream_->write_exact(marker(receipt_tag,sequence_));if(io!=IoStatus::ok)return fail(io);
    io=expect(*stream_,commit_tag,sequence_);if(io!=IoStatus::ok)return fail(io);
    std::copy(staged.begin(),staged.end(),output.begin());++sequence_;return IoStatus::ok;
  }catch(...){return fail(IoStatus::error);}
}
IoStatus DistributedRank::close(TcpDeadline d){
  if(!stream_)return IoStatus::closed;
  stream_->set_deadline(d);
  auto io=stream_->write_exact(request_wire({close_op,0,0},sequence_));
  if(io==IoStatus::ok)io=expect(*stream_,commit_tag,sequence_);
  stream_.reset();return io;
}
IoStatus serve_distributed_group(TcpListener& listener,const TlsConfig& tls,
    std::span<const DistributedTicket> tickets,TcpDeadline join_deadline,std::chrono::milliseconds round_timeout){
  const auto n=tickets.size();
  if(tls.role!=TlsRole::server||!n||n>collective_rank_limit||round_timeout.count()<=0||
     round_timeout>std::chrono::minutes(10))return IoStatus::invalid_frame;
  for(std::size_t i=0;i<n;++i){
    if(!nonzero(tickets[i]))return IoStatus::invalid_frame;
    for(std::size_t j=0;j<i;++j)if(tickets[i]==tickets[j])return IoStatus::invalid_frame;
  }
  try{
    std::array<std::unique_ptr<TlsStream>,collective_rank_limit> peers{};
    for(std::size_t i=0;i<n;++i){
      auto tcp=listener.accept_until(join_deadline);if(tcp.status!=IoStatus::ok)return tcp.status;
      IoStatus io;auto stream=TlsStream::authenticate(std::move(tcp.stream),tls,join_deadline,io);if(!stream)return io;
      std::array<std::uint8_t,48> b{};io=stream->read_exact(b);
      auto rank=get(b,8,4);
      const bool valid=io==IoStatus::ok&&tagged(b,join_tag)&&get(b,12,4)==n&&rank<n&&!peers[rank]&&
        CRYPTO_memcmp(b.data()+16,tickets[rank].data(),tickets[rank].size())==0;
      OPENSSL_cleanse(b.data()+16,32);
      if(io!=IoStatus::ok)return io;
      if(!valid)return IoStatus::invalid_frame;
      peers[rank]=std::move(stream);
    }
    for(std::size_t i=0;i<n;++i){
      auto io=peers[i]->write_exact(marker(joined_tag,0));if(io!=IoStatus::ok)return io;
    }
    for(std::uint64_t seq=1;;++seq){
      const auto end=std::chrono::steady_clock::now()+round_timeout;
      for(std::size_t i=0;i<n;++i)peers[i]->set_deadline(end);
      std::array<std::uint8_t,32> common{},b{};
      for(std::size_t i=0;i<n;++i){
        auto io=peers[i]->read_exact(b);if(io!=IoStatus::ok)return io;
        if(!tagged(b,round_tag)||get(b,8,8)!=seq||(i&&b!=common))return IoStatus::invalid_frame;
        if(!i)common=b;
      }
      RendezvousRequest req{static_cast<std::uint32_t>(get(common,16,4)),get(common,24,8),static_cast<std::size_t>(get(common,20,4))};
      if(req.op==close_op){
        if(req.bytes||req.root)return IoStatus::invalid_frame;
        for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(marker(commit_tag,seq));if(io!=IoStatus::ok)return io;}
        return IoStatus::ok;
      }
      auto sh=shape(req,n,0);
      if(!sh||seq==std::numeric_limits<std::uint64_t>::max())return IoStatus::invalid_frame;
      // Rank-major data, one bounded allocation. Broadcast contributes
      // only its root; reductions overwrite the first rank's input.
      std::vector<std::uint8_t> data(sh->total);
      std::size_t at=0;
      for(std::size_t i=0;i<n;++i){
        auto local=shape(req,n,i);
        if(local->input){
          auto io=peers[i]->read_exact(std::span(data).subspan(at,local->input));
          if(io!=IoStatus::ok)return io;at+=local->input;
        }
      }
      const auto bytes=static_cast<std::size_t>(req.bytes);
      const auto width=req.op==3?bytes*n:bytes;
      if(req.op>=2)for(std::size_t i=1;i<n;++i)
        for(std::size_t off=0;off<width;off+=4)
          store_f32(data,off,load_f32(data,off)+load_f32(data,i*width+off));
      for(std::size_t i=0;i<n;++i){
        const auto start=req.op==3?i*bytes:0;
        auto io=peers[i]->write_exact(std::span<const std::uint8_t>(data).subspan(start,sh->output));
        if(io!=IoStatus::ok)return io;
      }
      // Positive receipts from every rank before issuing final commits.
      // A lost final commit can still leave asymmetric rank outcomes.
      for(std::size_t i=0;i<n;++i){auto io=expect(*peers[i],receipt_tag,seq);if(io!=IoStatus::ok)return io;}
      for(std::size_t i=0;i<n;++i){auto io=peers[i]->write_exact(marker(commit_tag,seq));if(io!=IoStatus::ok)return io;}
    }
  }catch(...){return IoStatus::error;}
}
}
