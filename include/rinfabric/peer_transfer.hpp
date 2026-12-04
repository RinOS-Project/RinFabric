// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
#include <rinfabric/tls.hpp>
namespace rinfabric {
inline constexpr std::size_t peer_transfer_limit=1024*1024;
using PeerToken=std::array<std::uint8_t,32>;
struct PeerTicket {std::uint16_t port=0;PeerToken token{};};
struct PeerDirectory {std::uint64_t id=0,allowed=0;};
struct PeerTransportStats {std::uint64_t handshakes=0,reuses=0,bytes=0;};
struct PeerIpcStats {std::uint64_t exported_bytes=0,imported_bytes=0;};
// Per named peer, outgoing then incoming. TLS fallback timing includes setup.
enum class PeerRoute : std::size_t { tls=0,rdma_new=1,rdma_reused=2,gdr_new=3,gdr_reused=4,gdr_aead_new=5,gdr_aead_reused=6 };
inline constexpr std::size_t peer_route_count=7;
inline constexpr unsigned route_bit(PeerRoute r)noexcept{return 1u<<static_cast<unsigned>(r);}
struct PeerRouteSample {std::uint64_t transfers=0,bytes=0,elapsed_ns=0;};
struct PeerRouteDirection {
  std::array<PeerRouteSample,peer_route_count> routes{};
  std::uint64_t rdma_fallbacks=0,policy_tls=0,gdr_fallbacks=0,policy_bypass_gdr=0;
};
struct PeerRouteStats {PeerRouteDirection outgoing{},incoming{};};
inline constexpr std::size_t peer_route_stats_bytes=2*(3*3+2)*8; // v1 unchanged
inline constexpr std::size_t peer_route_stats_v2_bytes=2*(peer_route_count*3+4)*8;
// Successful outgoing transfers only. Admission is header/ACK time;
// payload includes receiver upload and final ACK, excludes local DtoH.
struct PeerLinkSample {std::uint64_t samples=0,bytes=0,admission_ns=0,payload_ns=0;};
using PeerLinkTable=std::array<PeerLinkSample,64>;
inline constexpr std::size_t peer_link_table_bytes=64*32;
inline constexpr std::uint64_t peer_bit(std::uint64_t id)noexcept{return id&&id<=64?std::uint64_t{1}<<(id-1):0;}
struct PeerEndpoint {std::uint64_t id=0;std::string ip;std::uint16_t port=0;std::string dns;bool ipc=false;bool trusted_gdr=false;};
// No TLS dependency in the dispatcher implementation; TLS-off builds
// simply have no configured peer transport.
class PeerTransfer {
public:
  virtual ~PeerTransfer()=default;
  virtual PeerDirectory directory()const noexcept{return {};}
  virtual std::uint64_t local_members()const noexcept{return 0;}
  virtual PeerTransportStats stats()const noexcept{return {};}
  virtual PeerIpcStats ipc_stats()const noexcept{return {};}
  virtual PeerRouteStats route_stats(std::uint64_t)const noexcept{return {};}
  virtual PeerLinkTable link_samples()const noexcept{return {};}
  // No memory operation or new connection. unavailable means no usable
  // cached channel remains in this direction. Other errors are final.
  virtual MemoryStatus probe_channel(std::uint64_t,bool){return MemoryStatus::unavailable;}
  virtual MemoryStatus reset_channel(std::uint64_t,bool){return MemoryStatus::unavailable;}
  // Owner-thread: release cached NIC registration before resetting the GPU.
  virtual MemoryStatus reclaim_direct(bool){return MemoryStatus::ok;}
  virtual bool pending()noexcept=0;
  virtual void cancel()noexcept=0;
  virtual MemoryStatus prepare(MemorySession&,std::uint64_t,std::uint64_t,std::uint64_t,PeerTicket&,std::uint64_t source=0,bool reuse=false,bool source_ipc=false,bool source_rdma=false,bool source_rdma_reuse=false,bool source_gdr=false,bool source_gdr_reuse=false,bool source_gdr_aead=false,bool source_rdma_fragments=false)=0;
  virtual MemoryStatus receive(MemorySession&)=0;
  // Owner-only safe point before borrowing a remote context. False
  // aborts the receive; hook may not reenter the transport.
  using ReceiveWaitHook=std::function<bool(std::uint64_t protected_handle)>;
  virtual MemoryStatus receive_with_progress(MemorySession& s,const ReceiveWaitHook&){return receive(s);}
  virtual MemoryStatus send(MemorySession&,std::uint64_t,std::uint64_t,std::uint64_t,const PeerTicket&,std::uint64_t destination=0,bool reuse=false)=0;
  // A sender must never pump while its context is borrowed by a receiver.
  virtual MemoryStatus send_with_progress(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket,std::uint64_t destination,bool reuse,const ReceiveWaitHook&){return send(s,h,o,n,ticket,destination,reuse);}
};
struct PeerConfig {
  std::string bind_ip,peer_ip;
  std::uint16_t bind_port=0,peer_port=0;
  // Dedicated server-to-server credentials, peer DNS checked both ways.
  TlsConfig tls;
  std::uint64_t local_id=0;
  std::vector<PeerEndpoint> peers;
};
std::unique_ptr<PeerTransfer> make_peer_transfer(PeerConfig);
// One dedicated trust domain, one control session per member. Group
// identity is the shared process-local broker, not an IP or PCI address.
class LocalPeerGroup;
std::shared_ptr<LocalPeerGroup> make_local_peer_group(std::span<const std::uint16_t> ports,std::uint64_t first_id=1);
std::unique_ptr<PeerTransfer> make_local_peer(std::shared_ptr<LocalPeerGroup>,std::uint64_t id);
std::unique_ptr<PeerTransfer> make_hybrid_peer(std::unique_ptr<PeerTransfer> local,std::unique_ptr<PeerTransfer> external);
}
