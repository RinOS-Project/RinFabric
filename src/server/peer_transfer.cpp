// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/peer_transfer.hpp>
#include <openssl/rand.h>
#include <openssl/crypto.h>
#include <algorithm>
#include <limits>
#include "ipc_socket.hpp"
#include <rinfabric/rdma.hpp>
#include <rinfabric/rdma_policy.hpp>
#include <rinfabric/optimization_policy.hpp>
namespace rinfabric {
namespace {
using Clock=std::chrono::steady_clock;
using namespace std::chrono_literals;
struct DirectScratch {
  MemorySession& session;GdrRegion region{};bool active=false;
  ~DirectScratch(){if(active)(void)session.gdr_release(region);}
  MemoryStatus close(bool recycle=false){
    if(!active)return MemoryStatus::ok;
    active=false;return recycle?session.gdr_recycle(region):session.gdr_release(region);
  }
};
// Stable heap address: RdmaRecord borrows scratch.region. Reverse member
// destruction deregisters the NIC before returning GPU storage.
struct DirectConnection {
  DirectScratch scratch;
  std::unique_ptr<RdmaRecord> record;
  std::uint64_t id;bool outgoing;bool authenticated=false;
  Clock::time_point idle_since{};
  DirectConnection(MemorySession& s,std::uint64_t peer,bool send):scratch{s},id(peer),outgoing(send){}
  MemoryStatus retire(bool recycle=false){record.reset();return scratch.close(recycle&&!scratch.region.uncertain);}
};
class DirectPeer final:public PeerTransfer {
  PeerConfig cfg_;
  std::unique_ptr<TcpListener> listener_;
  TcpDeadline expiry_{};
  PeerToken token_{};
  std::uint64_t handle_=0,offset_=0,bytes_=0;
  bool active_=false;
  std::uint64_t source_=0;
  bool reuse_=false,source_ipc_=false,source_rdma_=false,source_rdma_reuse_=false,source_gdr_=false,source_gdr_reuse_=false,source_gdr_aead_=false,source_rdma_fragments_=false;
  std::unique_ptr<DirectConnection> gdr_cache_;
  std::array<bool,65> gdr_in_failed_{},gdr_out_failed_{};
  std::array<std::unique_ptr<RdmaRecord>,65> rdma_in_{},rdma_out_{};
  std::array<bool,65> rdma_in_failed_{},rdma_out_failed_{};
  // Each authenticated direction belongs to a single configured identity
  // and the lifetime of this private control session. No independent LRU
  // eviction: the remote endpoint must not silently expect a stale socket.
  std::array<std::unique_ptr<TlsStream>,65> incoming_{},outgoing_{};
  PeerTransportStats stats_{};
  PeerIpcStats ipc_stats_{};
  PeerLinkTable samples_{};
  std::array<PeerRouteStats,65> route_stats_{};
  std::array<RdmaRoutePolicy,65> rdma_policy_{};
  const PeerEndpoint* endpoint(std::uint64_t id)const noexcept{
    for(const auto& p:cfg_.peers)if(p.id==id)return &p;return nullptr;
  }
  static bool valid(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n){
    return n&&n<=peer_transfer_limit&&s.valid_transfer_range(h,o,n);
  }
  static std::array<std::uint8_t,40> header(const PeerTicket& ticket,std::uint64_t n){
    std::array<std::uint8_t,40> h{};
    std::copy(ticket.token.begin(),ticket.token.end(),h.begin());
    for(unsigned i=0;i<8;++i)h[32+i]=static_cast<std::uint8_t>(n>>(56-8*i));
    return h;
  }
  // Scope owner callbacks to a read, never retain them in cached TLS.
  static bool read_wait(TlsStream& s,std::span<std::uint8_t> bytes,const RdmaRecord::WaitProgress& progress={}){
    if(progress)s.set_read_maintenance(progress,2ms);
    const auto io=s.read_exact(bytes);
    if(progress)s.set_read_maintenance({});
    return io==IoStatus::ok;
  }
  // Exchange independent setup results over TLS before posting any SEND.
  static bool rdma_ready(TlsStream& s,bool local,bool& both,const RdmaRecord::WaitProgress& progress={}){
    const std::array<std::uint8_t,1> tx{static_cast<std::uint8_t>(local)};
    std::array<std::uint8_t,1> rx{};
    if(s.write_exact(tx)!=IoStatus::ok||!read_wait(s,rx,progress)||rx[0]>1)return false;
    both=local&&rx[0];return true;
  }
  struct GdrKey {std::array<std::uint8_t,32> bytes{};~GdrKey(){OPENSSL_cleanse(bytes.data(),bytes.size());}};
  static bool rdma_crypt(TlsStream& s,const std::array<std::uint8_t,40>& h,std::span<std::uint8_t> plain,std::span<std::uint8_t> wire,bool encrypt){
    struct Key {std::array<std::uint8_t,32> bytes{};~Key(){OPENSSL_cleanse(bytes.data(),bytes.size());}} key;
    if(!s.export_peer_rdma_key(h,key.bytes))return false;
    return encrypt?rdma_seal(key.bytes,h,plain,wire):rdma_open(key.bytes,h,wire,plain);
  }
  static bool fragment_crypt(TlsStream& s,const std::array<std::uint8_t,40>& h,std::size_t index,
                             std::span<const std::uint8_t> input,std::span<std::uint8_t> output,bool encrypt){
    GdrKey key;
    if(!s.export_peer_rdma_fragment_key(h,static_cast<std::uint32_t>(index),key.bytes))return false;
    return encrypt?rdma_seal(key.bytes,h,input,output):rdma_open(key.bytes,h,input,output);
  }
  static bool receive_fragments(TlsStream& peer,RdmaRecord& record,const std::array<std::uint8_t,40>& h,
                                std::span<std::uint8_t> plain,TcpDeadline deadline,const RdmaRecord::WaitProgress& progress={}){
    if(!record.receive(deadline,progress))return false;
    RdmaFragments layout{plain.size()};
    for(std::size_t i=0;i<layout.count();++i){
      if(!fragment_crypt(peer,h,i,record.fragment_buffer(i),plain.subspan(i*rdma_fragment_bytes,layout.plain_size(i)),false)){
        OPENSSL_cleanse(plain.data(),plain.size());return false;
      }
    }
    return true;
  }
  static bool send_fragments(MemorySession& s,TlsStream& peer,RdmaRecord& record,const std::array<std::uint8_t,40>& header,
                             std::uint64_t h,std::uint64_t o,std::size_t n,TcpDeadline deadline,const RdmaRecord::WaitProgress& progress={}){
    RdmaFragments layout{n};std::size_t index=0;
    // CUDA ping-pong produces one fragment at a time; legacy fallback
    // supplies the whole record. Never expose partial authenticated data.
    auto status=s.peer_download_to(h,o,n,[&](std::span<const std::uint8_t> bytes){
      while(!bytes.empty()){
        auto length=layout.plain_size(index);
        if(!length||bytes.size()<length)return false;
        if(!fragment_crypt(peer,header,index,bytes.first(length),record.fragment_buffer(index),true)||
           !record.post_fragment(index,deadline))return false;
        ++index;bytes=bytes.subspan(length);
      }
      return true;
    });
    return status==MemoryStatus::ok&&index==layout.count()&&record.finish_fragments(deadline,progress)&&ack(peer,progress);
  }
  static std::uint64_t elapsed_ns(Clock::time_point start){
    return static_cast<std::uint64_t>(std::max<std::int64_t>(1,std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count()));
  }
  static bool ack(TlsStream& s,const RdmaRecord::WaitProgress& progress={}){
    std::array<std::uint8_t,1> b{};return read_wait(s,b,progress)&&b[0]==1;
  }
public:
  explicit DirectPeer(PeerConfig c):cfg_(std::move(c)){}
  ~DirectPeer()override{cancel();}
  PeerDirectory directory()const noexcept override{
    PeerDirectory d{cfg_.local_id,0};for(const auto& p:cfg_.peers)d.allowed|=peer_bit(p.id);return d;
  }
  PeerTransportStats stats()const noexcept override{return stats_;}
  PeerIpcStats ipc_stats()const noexcept override{return ipc_stats_;}
  PeerRouteStats route_stats(std::uint64_t id)const noexcept override{return endpoint(id)?route_stats_[id]:PeerRouteStats{};}
  PeerLinkTable link_samples()const noexcept override{return samples_;}
  MemoryStatus reclaim_direct(bool force)override{
    if(!gdr_cache_||(!force&&Clock::now()-gdr_cache_->idle_since<30s))return MemoryStatus::ok;
    auto owned=std::move(gdr_cache_);
    return owned->retire();
  }
  MemoryStatus reset_channel(std::uint64_t id,bool outgoing)override{
    if(pending()||!endpoint(id))return MemoryStatus::invalid;
    if(gdr_cache_&&gdr_cache_->id==id&&gdr_cache_->outgoing==outgoing){auto rc=reclaim_direct(true);if(rc!=MemoryStatus::ok)return rc;}
    auto& cache=outgoing?outgoing_[id]:incoming_[id];cache.reset();
    (outgoing?rdma_out_[id]:rdma_in_[id]).reset();
    (outgoing?rdma_out_failed_[id]:rdma_in_failed_[id])=false;
    (outgoing?gdr_out_failed_[id]:gdr_in_failed_[id])=false;
    return MemoryStatus::ok;
  }
  MemoryStatus probe_channel(std::uint64_t id,bool outgoing)override{
    if(pending()||!endpoint(id))return MemoryStatus::invalid;
    auto& cache=outgoing?outgoing_[id]:incoming_[id];
    std::unique_ptr<DirectConnection> direct;
    if(gdr_cache_&&gdr_cache_->id==id&&gdr_cache_->outgoing==outgoing)direct=std::move(gdr_cache_);
    if(!cache){(outgoing?rdma_out_[id]:rdma_in_[id]).reset();return MemoryStatus::unavailable;}
    // Move ownership out until a complete authenticated round trip.
    // Failure discards the channel, never retries a memory operation.
    auto peer=std::move(cache);peer->set_deadline(Clock::now()+1s);
    auto rdma=std::move(outgoing?rdma_out_[id]:rdma_in_[id]);
    constexpr std::array<std::uint8_t,8> magic{'R','F','P','R','O','B','E',1};
    std::array<std::uint8_t,40> challenge{},response{};
    if(outgoing){
      std::copy(magic.begin(),magic.end(),challenge.begin());
      if(RAND_bytes(challenge.data()+magic.size(),32)!=1)return MemoryStatus::driver_error;
      if(peer->write_exact(challenge)!=IoStatus::ok||peer->read_exact(response)!=IoStatus::ok||
         CRYPTO_memcmp(challenge.data(),response.data(),challenge.size())!=0)return MemoryStatus::unavailable;
    }else{
      if(peer->read_exact(challenge)!=IoStatus::ok||
         CRYPTO_memcmp(challenge.data(),magic.data(),magic.size())!=0||
         peer->write_exact(challenge)!=IoStatus::ok)return MemoryStatus::unavailable;
    }
    cache=std::move(peer);(outgoing?rdma_out_[id]:rdma_in_[id])=std::move(rdma);if(direct)gdr_cache_=std::move(direct);return MemoryStatus::ok;
  }
  bool pending()noexcept override{
    if(active_&&Clock::now()>=expiry_)cancel();
    return active_;
  }
  void cancel()noexcept override{
    active_=false;OPENSSL_cleanse(token_.data(),token_.size());
    handle_=offset_=bytes_=source_=0;expiry_={};reuse_=false;source_ipc_=false;source_rdma_=false;source_rdma_reuse_=false;source_gdr_=false;source_gdr_reuse_=false;source_gdr_aead_=false;source_rdma_fragments_=false;
  }
  MemoryStatus prepare(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,PeerTicket& out,std::uint64_t source,bool reuse,bool source_ipc,bool source_rdma,bool source_rdma_reuse,bool source_gdr,bool source_gdr_reuse,bool source_gdr_aead,bool source_rdma_fragments)override{
    if((reuse&&!source)||(cfg_.local_id?!endpoint(source):source!=0))return MemoryStatus::invalid;
    if(pending())return MemoryStatus::limit;
    if(!valid(s,h,o,n))return MemoryStatus::invalid;
    // Retain the listening socket for this dedicated control session:
    // repeated fixed-port binds can fail while accepted sockets are in TIME_WAIT.
    if(!listener_)listener_=TcpListener::bind_ipv4(cfg_.bind_ip,cfg_.bind_port);
    if(!listener_)return MemoryStatus::limit;
    if(RAND_bytes(token_.data(),static_cast<int>(token_.size()))!=1){cancel();return MemoryStatus::driver_error;}
    handle_=h;offset_=o;bytes_=n;source_=source;reuse_=reuse;source_ipc_=source_ipc;source_rdma_=source_rdma;source_rdma_reuse_=source_rdma_reuse&&reuse;source_gdr_=source_gdr;source_gdr_reuse_=source_gdr_reuse&&reuse;source_gdr_aead_=source_gdr_aead;source_rdma_fragments_=source_rdma_fragments;expiry_=Clock::now()+15s;
    out={listener_->port(),token_};active_=true;
    return MemoryStatus::ok;
  }
  MemoryStatus receive(MemorySession& s)override{return receive_with_progress(s,{});}
  MemoryStatus receive_with_progress(MemorySession& s,const ReceiveWaitHook& progress)override{
    if(!pending())return MemoryStatus::invalid;
    // Consume the rendezvous before accepting any connection. No replay,
    // including failed authentication or a mismatched token.
    auto deadline=expiry_;auto expected=header(PeerTicket{listener_->port(),token_},bytes_);
    auto h=handle_,o=offset_,n=bytes_;auto source=source_;auto reuse=reuse_;auto token=token_;auto source_ipc=source_ipc_;auto source_rdma=source_rdma_;auto persistent=source_rdma_reuse_;auto source_gdr=source_gdr_;auto secure=source_gdr_aead_;auto gdr_persist=secure?source_rdma_reuse_:source_gdr_reuse_;const bool fragments=source_rdma_fragments_&&n>rdma_fragment_bytes;cancel();
    if(!valid(s,h,o,n))return MemoryStatus::invalid;
    std::unique_ptr<TlsStream> peer;
    if(reuse)peer=std::move(incoming_[source]);
    auto cached_rdma=std::move(rdma_in_[source]);
    auto direct=std::move(gdr_cache_);
    if(direct&&(!peer||direct->id!=source||direct->outgoing||!gdr_persist||direct->authenticated!=secure)){if(direct->retire()!=MemoryStatus::ok)return MemoryStatus::driver_error;direct.reset();}
    if(!peer)cached_rdma.reset();
    if(peer){++stats_.reuses;peer->set_deadline(deadline);}
    else{
      // Pre-authentication accept and handshake read waits are cooperative. No
      // imported allocation, posted RDMA record, or borrowed CUDA context
      // exists; the original destination handle remains protected.
      auto tcp=listener_->accept_until(progress?std::min(deadline,Clock::now()+2ms):deadline);
      while(progress&&tcp.status==IoStatus::timeout&&Clock::now()<deadline){
        bool ok=false;try{ok=progress(h);}catch(...){}
        if(!ok||Clock::now()>=deadline)return MemoryStatus::driver_error;
        tcp=listener_->accept_until(std::min(deadline,Clock::now()+2ms));
      }
      if(tcp.status!=IoStatus::ok)return MemoryStatus::driver_error;
      auto cfg=cfg_.tls;cfg.role=TlsRole::server;
      if(auto p=endpoint(source))cfg.peer_dns_name=p->dns;
      IoStatus io;
      if(progress)peer=TlsStream::authenticate(std::move(tcp.stream),cfg,deadline,io,[&]{return progress(h);},2ms);
      else peer=TlsStream::authenticate(std::move(tcp.stream),cfg,deadline,io);
      if(!peer)return MemoryStatus::driver_error;
      ++stats_.handshakes;
    }
    std::array<std::uint8_t,40> got{};
    constexpr std::array<std::uint8_t,1> yes{1};
    // The authenticated ticket header is a safe owner wait only without
    // cached registered RDMA/GDR state. Clear the hook before any IPC,
    // DMA or payload phase, and before returning a channel to the cache.
    const bool header_progress=progress&&!cached_rdma&&!direct;
    if(header_progress)peer->set_read_maintenance([&]{return progress(h);},2ms);
    const auto header_io=peer->read_exact(got);
    if(header_progress)peer->set_read_maintenance({});
    if(header_io!=IoStatus::ok)return (reuse||header_progress)?MemoryStatus::driver_error:MemoryStatus::invalid;
    if(CRYPTO_memcmp(expected.data(),got.data(),got.size())!=0)return reuse?MemoryStatus::driver_error:MemoryStatus::invalid;
    // The private receive scratch and MR do not resolve as user handles.
    // Do not pump inside an IPC reservation/import or backend invocation.
    RdmaRecord::WaitProgress socket_progress;
    if(progress)socket_progress=[&]{return progress(h);};
    MemoryStatus status=MemoryStatus::unavailable;
    bool imported=false,rdma_received=false,rdma_reused=false,gdr_received=false,gdr_offered=false,gdr_reused=false,train_policy=false,setup_failed=false;
    const auto route_start=Clock::now();
    auto& route=route_stats_[source].incoming;
    auto configured=endpoint(source);
#ifdef __linux__
    auto local=source_ipc&&configured&&configured->ipc&&s.ipc_scratch_available()?ipc_detail::listener(token):ipc_detail::Fd{};
    if(local&&s.reserve_ipc_import()==MemoryStatus::ok){
      // Release only an unused reservation on every early exit.
      struct ImportGuard {MemorySession& session;~ImportGuard(){session.cancel_ipc_import();}} guard{s};
      constexpr std::array<std::uint8_t,1> offer{2};
      std::array<std::uint8_t,1> mode{};
      if(peer->write_exact(offer)!=IoStatus::ok||peer->read_exact(mode)!=IoStatus::ok||mode[0]>1)return MemoryStatus::driver_error;
      if(mode[0]){
        auto fd=ipc_detail::receive_fd(local.value,token,deadline);if(!fd)return MemoryStatus::driver_error;
        status=s.ipc_import(h,o,n,fd.value);imported=true;
        if(status!=MemoryStatus::ok)return MemoryStatus::driver_error;
      }
    }else
#endif
    {
      // Secure direct records take precedence. No plaintext downgrade.
      const bool allowed=configured&&(secure?cuda_gdr_aead_compiled():source_gdr&&configured->trusted_gdr);
      const bool enabled=n>=rdma_threshold&&optimization_enabled("RINFABRIC_PEER_RDMA");
      const bool gdr_candidate=enabled&&allowed&&!gdr_in_failed_[source]&&s.gdr_supported()&&gdr_runtime_available();
      const bool host_candidate=enabled&&source_rdma&&configured&&!rdma_in_failed_[source];
      const auto gdr_kind=secure?(direct?PeerRoute::gdr_aead_reused:PeerRoute::gdr_aead_new):(direct?PeerRoute::gdr_reused:PeerRoute::gdr_new);
      const auto host_kind=persistent&&cached_rdma&&cached_rdma->fragmented()==fragments?PeerRoute::rdma_reused:PeerRoute::rdma_new;
      const unsigned choices=route_bit(PeerRoute::tls)|(gdr_candidate?route_bit(gdr_kind):0u)|(host_candidate?route_bit(host_kind):0u);
      train_policy=gdr_candidate||host_candidate;
      const auto selected=rdma_policy_[source].choose(n,choices);
      if(gdr_candidate&&selected!=gdr_kind)peer_route_increment(route.policy_bypass_gdr);
      if(train_policy&&selected==PeerRoute::tls)peer_route_increment(route.policy_tls);
      if(gdr_candidate&&selected==gdr_kind){
        const auto direct_bytes=static_cast<std::size_t>(n)+(secure?rdma_tag_bytes:0);
        GdrKey key;if(secure&&!peer->export_peer_gdr_key(expected,key.bytes))return MemoryStatus::driver_error;
        const bool reused=bool(direct);
        if(!direct)direct=std::make_unique<DirectConnection>(s,source,false);
        direct->authenticated=secure;
        auto& scratch=direct->scratch;scratch.region.token=token;
        auto prepared=reused?s.gdr_refill(h,o,n,true,scratch.region,secure):s.gdr_prepare(h,o,n,true,scratch.region,secure);
        scratch.active=scratch.active||scratch.region.address||scratch.region.uncertain;
        if(prepared!=MemoryStatus::ok&&prepared!=MemoryStatus::unavailable&&prepared!=MemoryStatus::limit)return MemoryStatus::driver_error;
        if(!reused&&prepared==MemoryStatus::ok)direct->record=RdmaRecord::listen(cfg_.bind_ip,direct_bytes,gdr_persist,&scratch.region);
        auto& record=direct->record;
        if(reused||(record&&record->port())){
          const auto port=record?record->port():0;
          const std::array<std::uint8_t,3> offer{static_cast<std::uint8_t>((reused?8:gdr_persist?7:6)+(secure?3:0)),static_cast<std::uint8_t>(port>>8),static_cast<std::uint8_t>(port)};
          if(peer->write_exact(std::span<const std::uint8_t>(offer).first(reused?1:3),socket_progress,2ms)!=IoStatus::ok)return MemoryStatus::driver_error;
          // GDR targets a dedicated private scratch allocation, never a
          // user handle. The owner only admits fixed work on disjoint
          // allocations/streams; MR lifetime remains with this record.
          bool progress_failed=false;
          RdmaRecord::WaitProgress direct_progress;
          if(progress&&prepared==MemoryStatus::ok&&!scratch.region.uncertain)direct_progress=[&]{
            bool ok=false;try{ok=progress(h);}catch(...){}
            progress_failed=!ok;return ok;
          };
          const bool local_ready=prepared==MemoryStatus::ok&&record&&(reused?record->prepare_record(direct_bytes):record->accept(std::min(deadline,Clock::now()+2s),direct_progress));
          if(progress_failed)return MemoryStatus::driver_error;
          bool both=false;if(!rdma_ready(*peer,local_ready,both,direct_progress))return MemoryStatus::driver_error;
          gdr_offered=true;
          if(both){
            if(!record->receive(deadline,direct_progress))return MemoryStatus::driver_error;
            // CQ consumes the only posted receive. No DMA is outstanding.
            // For a persistent MR, flush/copy while registered but unarmed.
            if(!gdr_persist)record.reset();
            if(scratch.region.uncertain)return MemoryStatus::driver_error;
            auto committed=secure?s.gdr_commit(h,o,n,scratch.region,key.bytes,expected):s.gdr_commit(h,o,n,scratch.region);
            if(committed!=MemoryStatus::ok)return MemoryStatus::driver_error;
            gdr_received=true;gdr_reused=reused;status=MemoryStatus::ok;
          }else{setup_failed=true;peer_route_increment(route.gdr_fallbacks);if(!reused)gdr_in_failed_[source]=true;}
        }else{setup_failed=true;peer_route_increment(route.gdr_fallbacks);gdr_in_failed_[source]=true;}
        if(!gdr_received||!gdr_persist){if(direct->retire(gdr_received)!=MemoryStatus::ok)return MemoryStatus::driver_error;direct.reset();}
      }
      if(!gdr_offered){
      const auto wire_bytes=static_cast<std::size_t>(n)+rdma_tag_bytes;
      const bool has_cache=persistent&&cached_rdma&&cached_rdma->fragmented()==fragments;
      const bool eligible=host_candidate&&(selected==host_kind||setup_failed);
      const bool use_cache=eligible&&has_cache;
      if(eligible&&!use_cache)cached_rdma.reset();
      auto rdma=use_cache?std::move(cached_rdma):eligible?RdmaRecord::listen(cfg_.bind_ip,wire_bytes,persistent,nullptr,fragments):nullptr;
      if(rdma&&(use_cache||rdma->port())){
        const auto port=rdma->port();
        const std::array<std::uint8_t,3> offer{static_cast<std::uint8_t>((use_cache?5:persistent?4:3)+(fragments?9:0)),static_cast<std::uint8_t>(port>>8),static_cast<std::uint8_t>(port)};
        if(peer->write_exact(std::span<const std::uint8_t>(offer).first(use_cache?1:3),socket_progress,2ms)!=IoStatus::ok)return MemoryStatus::driver_error;
        // Host MR owns private storage, not a CUDA allocation. Only the
        // destination remains protected. Callback failure is fatal, not
        // an ordinary RDMA setup refusal eligible for TLS fallback.
        bool progress_failed=false;
        RdmaRecord::WaitProgress host_progress;
        if(progress&&!direct)host_progress=[&]{
          bool ok=false;try{ok=progress(h);}catch(...){}
          progress_failed=!ok;return ok;
        };
        const bool local_ready=use_cache?rdma->prepare_record(wire_bytes):rdma->accept(std::min(deadline,Clock::now()+std::chrono::seconds(2)),host_progress);
        if(progress_failed)return MemoryStatus::driver_error;
        bool both=false;if(!rdma_ready(*peer,local_ready,both,host_progress))return MemoryStatus::driver_error;
        if(both){
          status=MemoryStatus::unavailable;
          if(fragments){
            std::size_t index=0;
            status=s.peer_receive_transaction(h,o,static_cast<std::size_t>(n),rdma_fragment_bytes,
              [&](std::span<std::uint8_t> plain){
                // Later NIC receives are already posted to distinct MR
                // spans and can complete during this fragment's HtoD.
                // The source callback runs between positively completed
                // staging uploads, never during a CUDA backend operation.
                if(!rdma->receive_fragment(index,deadline,host_progress)||
                   !fragment_crypt(*peer,expected,index,rdma->fragment_buffer(index),plain,false))return false;
                ++index;return true;
              });
            if(status==MemoryStatus::unavailable&&index)return MemoryStatus::driver_error;
            if(status==MemoryStatus::ok&&index!=RdmaFragments{static_cast<std::size_t>(n)}.count())return MemoryStatus::driver_error;
          }
          if(status==MemoryStatus::unavailable){
            // No CQE consumed: quota/legacy fallback remains one full
            // authenticated host record, never a replay of a partial one.
            std::vector<std::uint8_t> data(static_cast<std::size_t>(n));
            if(fragments){if(!receive_fragments(*peer,*rdma,expected,data,deadline,host_progress))return MemoryStatus::driver_error;}
            else if(!rdma->receive(deadline,host_progress)||!rdma_crypt(*peer,expected,data,rdma->buffer(),false))return MemoryStatus::driver_error;
            status=s.peer_upload(h,o,data);
          }
          if(status!=MemoryStatus::ok)return MemoryStatus::driver_error;
          rdma_received=true;rdma_reused=use_cache;
          if(persistent&&status==MemoryStatus::ok)cached_rdma=std::move(rdma);
        }else{setup_failed=true;rdma_in_failed_[source]=true;peer_route_increment(route.rdma_fallbacks);}
      }else{
        if(eligible){setup_failed=true;rdma_in_failed_[source]=true;peer_route_increment(route.rdma_fallbacks);}
        if(peer->write_exact(yes,socket_progress,2ms)!=IoStatus::ok)return MemoryStatus::driver_error;
      }
      }
    }
    if(!imported&&!rdma_received&&!gdr_received){
      // TLS authenticates bytes before read_exact returns. Stage each
      // completed chunk privately while later bytes arrive at the socket;
      // publish only after the complete logical record has arrived.
      status=MemoryStatus::unavailable;
      if(n>rdma_fragment_bytes)
        status=s.peer_receive_transaction(h,o,static_cast<std::size_t>(n),rdma_fragment_bytes,
          [&](std::span<std::uint8_t> bytes){return read_wait(*peer,bytes,socket_progress);});
      if(status==MemoryStatus::unavailable){
        std::vector<std::uint8_t> data(static_cast<std::size_t>(n));
        if(!read_wait(*peer,data,socket_progress))return MemoryStatus::driver_error;
        status=s.peer_upload(h,o,data);
      }
    }
    if(status!=MemoryStatus::ok)return reuse?MemoryStatus::driver_error:status;
    // IPC retains its original non-cooperative acknowledgement path.
    if((imported?peer->write_exact(yes):peer->write_exact(yes,socket_progress,2ms))!=IoStatus::ok)return MemoryStatus::driver_error;
    stats_.bytes+=n;if(imported)ipc_stats_.imported_bytes+=n;
    if(!imported){
      const auto kind=gdr_received?(secure?(gdr_reused?PeerRoute::gdr_aead_reused:PeerRoute::gdr_aead_new):(gdr_reused?PeerRoute::gdr_reused:PeerRoute::gdr_new)):
        rdma_received?(rdma_reused?PeerRoute::rdma_reused:PeerRoute::rdma_new):PeerRoute::tls;
      const auto ns=elapsed_ns(route_start);
      record_peer_route(route,kind,n,ns);
      if(train_policy&&!setup_failed)rdma_policy_[source].observe(n,kind,ns);
    }
    if(reuse){incoming_[source]=std::move(peer);rdma_in_[source]=std::move(cached_rdma);if(direct){if(gdr_received)direct->idle_since=Clock::now();gdr_cache_=std::move(direct);}}
    return MemoryStatus::ok;
  }
  MemoryStatus send(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket,std::uint64_t destination,bool reuse)override{return send_with_progress(s,h,o,n,ticket,destination,reuse,{});}
  MemoryStatus send_with_progress(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket,std::uint64_t destination,bool reuse,const ReceiveWaitHook& progress)override{
    if(reuse&&!destination)return MemoryStatus::invalid;
    auto p=endpoint(destination);
    if(cfg_.local_id?!p:destination!=0)return MemoryStatus::invalid;
    auto port=p?p->port:cfg_.peer_port;
    if(pending()||ticket.port!=port||!valid(s,h,o,n))return MemoryStatus::invalid;
    auto deadline=Clock::now()+15s;
    RdmaRecord::WaitProgress socket_progress;
    if(progress)socket_progress=[&]{return progress(h);};
    std::unique_ptr<TlsStream> peer;
    if(reuse)peer=std::move(outgoing_[destination]);
    auto cached_rdma=std::move(rdma_out_[destination]);
    auto direct=std::move(gdr_cache_);
    if(direct&&(!peer||direct->id!=destination||!direct->outgoing)){if(direct->retire()!=MemoryStatus::ok)return MemoryStatus::driver_error;direct.reset();}
    if(!peer)cached_rdma.reset();
    if(peer){++stats_.reuses;peer->set_deadline(deadline);}
    else{
      auto tcp=connect_tcp(p?p->ip:cfg_.peer_ip,port,deadline,socket_progress,2ms);
      if(tcp.status!=IoStatus::ok)return MemoryStatus::driver_error;
      auto cfg=cfg_.tls;cfg.role=TlsRole::client;if(p)cfg.peer_dns_name=p->dns;
      IoStatus io;
      if(progress)peer=TlsStream::authenticate(std::move(tcp.stream),cfg,deadline,io,[&]{return progress(h);},2ms);
      else peer=TlsStream::authenticate(std::move(tcp.stream),cfg,deadline,io);
      if(!peer)return MemoryStatus::driver_error;
      ++stats_.handshakes;
    }
    auto hello=header(ticket,n);
    const auto admission_start=Clock::now();
    // Scope callbacks to authenticated reads outside CUDA/IPC operations.
    // The original source handle remains protected even before staging.
    auto read_progress=[&](std::span<std::uint8_t> bytes){
      const bool enabled=progress&&!direct&&!cached_rdma;
      if(enabled)peer->set_read_maintenance([&]{return progress(h);},2ms);
      auto io=peer->read_exact(bytes);
      if(enabled)peer->set_read_maintenance({});
      return io==IoStatus::ok;
    };
    std::array<std::uint8_t,1> admission{};
    if(peer->write_exact(hello,socket_progress,2ms)!=IoStatus::ok||!read_progress(admission)||
       (admission[0]<1||admission[0]>14))return MemoryStatus::driver_error;
    const auto admission_end=Clock::now();
    const auto payload_start=Clock::now();
    // Fixed side work cannot resolve the private host/GDR MR. The
    // original source handle and peer stream stay excluded throughout.
    bool progress_failed=false;
    RdmaRecord::WaitProgress rdma_progress;
    if(progress)rdma_progress=[&]{
      bool ok=false;try{ok=progress(h);}catch(...){}
      progress_failed=!ok;return ok;
    };
    bool exported=false,rdma_sent=false,gdr_sent=false;
    auto& route=route_stats_[destination].outgoing;
    if(admission[0]>=6&&admission[0]<=11){
      const bool secure=admission[0]>=9;
      const auto mode=admission[0]-(secure?3:0);
      const bool persistent=mode>=7,reused=mode==8;
      const auto direct_bytes=static_cast<std::size_t>(n)+(secure?rdma_tag_bytes:0);
      GdrKey key;if(secure&&!peer->export_peer_gdr_key(hello,key.bytes))return MemoryStatus::driver_error;
      std::uint16_t port=0;
      if(!reused){
        std::array<std::uint8_t,2> wire_port{};
        if(peer->read_exact(wire_port)!=IoStatus::ok)return MemoryStatus::driver_error;
        port=static_cast<std::uint16_t>((std::uint16_t(wire_port[0])<<8)|wire_port[1]);
      }
      if((!reused&&!port)||!p||n<rdma_threshold||(persistent&&!reuse))return MemoryStatus::driver_error;
      if(direct&&(!reused||direct->authenticated!=secure)){if(direct->retire()!=MemoryStatus::ok)return MemoryStatus::driver_error;direct.reset();}
      const bool eligible=(secure?cuda_gdr_aead_compiled():p->trusted_gdr)&&!gdr_out_failed_[destination]&&s.gdr_supported()&&gdr_runtime_available()&&optimization_enabled("RINFABRIC_PEER_RDMA");
      bool local_ready=false;
      if(eligible&&(!reused||direct)){
        if(!direct)direct=std::make_unique<DirectConnection>(s,destination,true);
        direct->authenticated=secure;
        auto& scratch=direct->scratch;scratch.region.token=ticket.token;
        auto prepared=reused?s.gdr_refill(h,o,n,false,scratch.region,secure):s.gdr_prepare(h,o,n,false,scratch.region,secure);
        scratch.active=scratch.active||scratch.region.address||scratch.region.uncertain;
        if(prepared!=MemoryStatus::ok&&prepared!=MemoryStatus::unavailable&&prepared!=MemoryStatus::limit)return MemoryStatus::driver_error;
        if(prepared==MemoryStatus::ok){
          if(secure&&s.gdr_seal(n,scratch.region,key.bytes,hello)!=MemoryStatus::ok)return MemoryStatus::driver_error;
          if(!reused)direct->record=RdmaRecord::connect(cfg_.bind_ip,p->ip,port,direct_bytes,std::min(deadline,Clock::now()+2s),persistent,&scratch.region,false,rdma_progress);
          if(progress_failed)return MemoryStatus::driver_error;
          local_ready=direct->record&&(!reused||direct->record->prepare_record(direct_bytes));
        }
      }
      bool both=false;if(!rdma_ready(*peer,local_ready,both,rdma_progress))return MemoryStatus::driver_error;
      if(both){
        if(!direct->record->send(deadline,rdma_progress)||!ack(*peer,rdma_progress))return MemoryStatus::driver_error;
        gdr_sent=true;
      }else{peer_route_increment(route.gdr_fallbacks);if(!reused)gdr_out_failed_[destination]=true;}
      if(direct&&(!gdr_sent||!persistent)){if(direct->retire(gdr_sent)!=MemoryStatus::ok)return MemoryStatus::driver_error;direct.reset();}
    }else if(admission[0]>=3){
      const bool fragments=admission[0]>=12;
      const auto mode=admission[0]-(fragments?9:0);
      const bool persistent=mode>=4,use_cache=mode==5;
      std::uint16_t rdma_port=0;
      if(!use_cache){
        std::array<std::uint8_t,2> wire_port{};
        if(peer->read_exact(wire_port)!=IoStatus::ok)return MemoryStatus::driver_error;
        rdma_port=static_cast<std::uint16_t>((std::uint16_t(wire_port[0])<<8)|wire_port[1]);
      }
      if((!use_cache&&!rdma_port)||!p||n<rdma_threshold||(fragments&&n<=rdma_fragment_bytes)||(persistent&&!reuse))return MemoryStatus::driver_error;
      const auto wire_bytes=static_cast<std::size_t>(n)+rdma_tag_bytes;
      const bool eligible=!rdma_out_failed_[destination]&&optimization_enabled("RINFABRIC_PEER_RDMA");
      auto rdma=use_cache?std::move(cached_rdma):nullptr;
      if(!use_cache){
        cached_rdma.reset();
        if(eligible)rdma=RdmaRecord::connect(cfg_.bind_ip,p->ip,rdma_port,wire_bytes,
          std::min(deadline,Clock::now()+std::chrono::seconds(2)),persistent,nullptr,fragments,rdma_progress);
        if(progress_failed)return MemoryStatus::driver_error;
      }
      const bool local_ready=eligible&&rdma&&rdma->fragmented()==fragments&&(!use_cache||rdma->prepare_record(wire_bytes));
      bool both=false;if(!rdma_ready(*peer,local_ready,both,rdma_progress))return MemoryStatus::driver_error;
      if(both){
        if(fragments){
          if(!send_fragments(s,*peer,*rdma,hello,h,o,static_cast<std::size_t>(n),deadline,rdma_progress))return MemoryStatus::driver_error;
        }else{
          std::vector<std::uint8_t> data(static_cast<std::size_t>(n));
          if(s.peer_download(h,o,data)!=MemoryStatus::ok||!rdma_crypt(*peer,hello,data,rdma->buffer(),true)||
             !rdma->send(deadline,rdma_progress)||!ack(*peer,rdma_progress))return MemoryStatus::driver_error;
        }
        rdma_sent=true;
        if(persistent)cached_rdma=std::move(rdma);
      }else{rdma_out_failed_[destination]=true;peer_route_increment(route.rdma_fallbacks);}
    }
    if(admission[0]==2){
      std::array<std::uint8_t,1> mode{0};
#ifdef __linux__
      auto local=p&&p->ipc&&s.ipc_supported()?ipc_detail::connect(ticket.token,deadline):ipc_detail::Fd{};
      if(local){
        int raw=-1;std::uint64_t charge=0;
        auto status=s.ipc_export(h,o,n,raw,charge);
        ipc_detail::Fd fd(raw);
        if(status==MemoryStatus::ok){
          mode[0]=1;
          // Before a successful descriptor handoff the exporter is the sole
          // owner. Close its FD before returning quota, even if TLS failed.
          auto release_local=[&]{fd=ipc_detail::Fd{};s.release_ipc_charge(charge);};
          if(peer->write_exact(mode)!=IoStatus::ok){release_local();return MemoryStatus::driver_error;}
          const auto sent=ipc_detail::send_fd_status(local.value,fd.value,ticket.token,deadline);
          if(sent==ipc_detail::FdSend::not_sent){release_local();return MemoryStatus::driver_error;}
          // A possible handoff or lost final ACK is never retried or treated
          // as confirmed cleanup. Session teardown quarantines the process charge.
          if(sent!=ipc_detail::FdSend::sent||!ack(*peer))return MemoryStatus::driver_error;
          release_local();exported=true;
        }else if(status!=MemoryStatus::unavailable&&status!=MemoryStatus::limit)return MemoryStatus::driver_error;
      }
#endif
      if(!exported&&peer->write_exact(mode)!=IoStatus::ok)return MemoryStatus::driver_error;
    }
    if(!exported&&!rdma_sent&&!gdr_sent){
      // TLS is a byte stream: the existing exact-length receiver still
      // authenticates the whole logical record before publishing to GPU.
      // Only the sender's internal DtoH/network schedule changes.
      auto status=s.peer_download_to(h,o,static_cast<std::size_t>(n),
        [&](std::span<const std::uint8_t> chunk){
          // The pipeline sink is outside the driver invocation; a later
          // DtoH may be in flight on private staging, never side handles.
          return peer->write_exact(chunk,socket_progress,2ms)==IoStatus::ok;
        });
      if(status!=MemoryStatus::ok)return MemoryStatus::driver_error;
      std::array<std::uint8_t,1> final_ack{};
      if(!read_progress(final_ack)||final_ack[0]!=1)return MemoryStatus::driver_error;
    }
    const auto payload_end=Clock::now();
    if(destination){
      auto& s=samples_[destination-1];
      // Bounded recent history; decay whole counters together to preserve ratios.
      if(s.samples>=1024){s.samples/=2;s.bytes/=2;s.admission_ns/=2;s.payload_ns/=2;}
      auto ns=[](auto elapsed){return static_cast<std::uint64_t>(std::max<std::int64_t>(1,std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()));};
      ++s.samples;s.bytes+=n;s.admission_ns+=ns(admission_end-admission_start);s.payload_ns+=ns(payload_end-payload_start);
    }
    stats_.bytes+=n;if(exported)ipc_stats_.exported_bytes+=n;
    if(!exported){
      const auto kind=gdr_sent?(admission[0]>=9?(admission[0]==11?PeerRoute::gdr_aead_reused:PeerRoute::gdr_aead_new):(admission[0]==8?PeerRoute::gdr_reused:PeerRoute::gdr_new)):
        rdma_sent?((admission[0]==5||admission[0]==14)?PeerRoute::rdma_reused:PeerRoute::rdma_new):PeerRoute::tls;
      record_peer_route(route,kind,n,elapsed_ns(admission_start));
    }
    if(reuse){outgoing_[destination]=std::move(peer);rdma_out_[destination]=std::move(cached_rdma);if(direct){if(gdr_sent)direct->idle_since=Clock::now();gdr_cache_=std::move(direct);}}
    return MemoryStatus::ok;
  }
};
}
std::unique_ptr<PeerTransfer> make_peer_transfer(PeerConfig cfg){
  if(cfg.bind_ip.empty()||!cfg.bind_port||cfg.tls.ca_file.empty()||cfg.tls.certificate_file.empty()||cfg.tls.key_file.empty())return {};
  if(cfg.local_id){
    if(!peer_bit(cfg.local_id)||cfg.peers.empty()||cfg.peers.size()>63)return {};
    std::uint64_t seen=peer_bit(cfg.local_id);
    for(std::size_t i=0;i<cfg.peers.size();++i){
      const auto& p=cfg.peers[i];auto bit=peer_bit(p.id);
      if(!bit||(seen&bit)||p.ip.empty()||!p.port||p.dns.empty())return {};
      for(std::size_t j=0;j<i;++j)if(p.dns==cfg.peers[j].dns||(p.ip==cfg.peers[j].ip&&p.port==cfg.peers[j].port))return {};
      seen|=bit;
    }
  }else if(!cfg.peers.empty()||cfg.peer_ip.empty()||!cfg.peer_port||cfg.tls.peer_dns_name.empty())return {};
  return std::make_unique<DirectPeer>(std::move(cfg));
}
}
