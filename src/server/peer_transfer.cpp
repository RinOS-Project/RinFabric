// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/peer_transfer.hpp>
#include <openssl/rand.h>
#include <openssl/crypto.h>
#include <algorithm>
#include <limits>
namespace rinfabric {
namespace {
using Clock=std::chrono::steady_clock;
using namespace std::chrono_literals;
class DirectPeer final:public PeerTransfer {
  PeerConfig cfg_;
  std::unique_ptr<TcpListener> listener_;
  TcpDeadline expiry_{};
  PeerToken token_{};
  std::uint64_t handle_=0,offset_=0,bytes_=0;
  bool active_=false;
  static bool valid(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n){
    return n&&n<=peer_transfer_limit&&s.valid_transfer_range(h,o,n);
  }
  static std::array<std::uint8_t,40> header(const PeerTicket& ticket,std::uint64_t n){
    std::array<std::uint8_t,40> h{};
    std::copy(ticket.token.begin(),ticket.token.end(),h.begin());
    for(unsigned i=0;i<8;++i)h[32+i]=static_cast<std::uint8_t>(n>>(56-8*i));
    return h;
  }
  static bool ack(TlsStream& s){
    std::array<std::uint8_t,1> b{};return s.read_exact(b)==IoStatus::ok&&b[0]==1;
  }
public:
  explicit DirectPeer(PeerConfig c):cfg_(std::move(c)){}
  ~DirectPeer()override{cancel();}
  bool pending()noexcept override{
    if(active_&&Clock::now()>=expiry_)cancel();
    return active_;
  }
  void cancel()noexcept override{
    active_=false;OPENSSL_cleanse(token_.data(),token_.size());
    handle_=offset_=bytes_=0;expiry_={};
  }
  MemoryStatus prepare(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,PeerTicket& out)override{
    if(pending())return MemoryStatus::limit;
    if(!valid(s,h,o,n))return MemoryStatus::invalid;
    // Retain the listening socket for this dedicated control session:
    // repeated fixed-port binds can fail while accepted sockets are in TIME_WAIT.
    if(!listener_)listener_=TcpListener::bind_ipv4(cfg_.bind_ip,cfg_.bind_port);
    if(!listener_)return MemoryStatus::limit;
    if(RAND_bytes(token_.data(),static_cast<int>(token_.size()))!=1){cancel();return MemoryStatus::driver_error;}
    handle_=h;offset_=o;bytes_=n;expiry_=Clock::now()+15s;
    out={listener_->port(),token_};active_=true;
    return MemoryStatus::ok;
  }
  MemoryStatus receive(MemorySession& s)override{
    if(!pending())return MemoryStatus::invalid;
    // Consume the rendezvous before accepting any connection. No replay,
    // including failed authentication or a mismatched token.
    auto deadline=expiry_;auto expected=header(PeerTicket{listener_->port(),token_},bytes_);
    auto h=handle_,o=offset_,n=bytes_;cancel();
    if(!valid(s,h,o,n))return MemoryStatus::invalid;
    std::vector<std::uint8_t> data(static_cast<std::size_t>(n));
    auto tcp=listener_->accept_until(deadline);
    if(tcp.status!=IoStatus::ok)return MemoryStatus::driver_error;
    auto cfg=cfg_.tls;cfg.role=TlsRole::server;
    IoStatus io;auto peer=TlsStream::authenticate(std::move(tcp.stream),cfg,deadline,io);
    if(!peer)return MemoryStatus::driver_error;
    std::array<std::uint8_t,40> got{};
    constexpr std::array<std::uint8_t,1> yes{1};
    if(peer->read_exact(got)!=IoStatus::ok||CRYPTO_memcmp(expected.data(),got.data(),got.size())!=0)return MemoryStatus::invalid;
    if(peer->write_exact(yes)!=IoStatus::ok||peer->read_exact(data)!=IoStatus::ok)return MemoryStatus::driver_error;
    // No destination write until the entire authenticated payload arrives.
    auto status=s.upload(h,o,data);
    if(status!=MemoryStatus::ok)return status;
    return peer->write_exact(yes)==IoStatus::ok?MemoryStatus::ok:MemoryStatus::driver_error;
  }
  MemoryStatus send(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket)override{
    if(pending()||ticket.port!=cfg_.peer_port||!valid(s,h,o,n))return MemoryStatus::invalid;
    auto deadline=Clock::now()+15s;
    auto tcp=connect_tcp(cfg_.peer_ip,cfg_.peer_port,deadline);
    if(tcp.status!=IoStatus::ok)return MemoryStatus::driver_error;
    auto cfg=cfg_.tls;cfg.role=TlsRole::client;
    IoStatus io;auto peer=TlsStream::authenticate(std::move(tcp.stream),cfg,deadline,io);
    if(!peer)return MemoryStatus::driver_error;
    auto hello=header(ticket,n);
    if(peer->write_exact(hello)!=IoStatus::ok||!ack(*peer))return MemoryStatus::driver_error;
    std::vector<std::uint8_t> data(static_cast<std::size_t>(n));
    auto status=s.download(h,o,data);
    if(status!=MemoryStatus::ok)return status;
    if(peer->write_exact(data)!=IoStatus::ok||!ack(*peer))return MemoryStatus::driver_error;
    return MemoryStatus::ok;
  }
};
}
std::unique_ptr<PeerTransfer> make_peer_transfer(PeerConfig cfg){
  if(cfg.bind_ip.empty()||cfg.peer_ip.empty()||!cfg.bind_port||!cfg.peer_port||cfg.tls.peer_dns_name.empty()||
     cfg.tls.ca_file.empty()||cfg.tls.certificate_file.empty()||cfg.tls.key_file.empty())return {};
  return std::make_unique<DirectPeer>(std::move(cfg));
}
}
