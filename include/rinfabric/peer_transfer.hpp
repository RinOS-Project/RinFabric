// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
#include <rinfabric/tls.hpp>
namespace rinfabric {
inline constexpr std::size_t peer_transfer_limit=1024*1024;
using PeerToken=std::array<std::uint8_t,32>;
struct PeerTicket {std::uint16_t port=0;PeerToken token{};};
// No TLS dependency in the dispatcher implementation; TLS-off builds
// simply have no configured peer transport.
class PeerTransfer {
public:
  virtual ~PeerTransfer()=default;
  virtual bool pending()noexcept=0;
  virtual void cancel()noexcept=0;
  virtual MemoryStatus prepare(MemorySession&,std::uint64_t,std::uint64_t,std::uint64_t,PeerTicket&)=0;
  virtual MemoryStatus receive(MemorySession&)=0;
  virtual MemoryStatus send(MemorySession&,std::uint64_t,std::uint64_t,std::uint64_t,const PeerTicket&)=0;
};
struct PeerConfig {
  std::string bind_ip,peer_ip;
  std::uint16_t bind_port=0,peer_port=0;
  // Dedicated server-to-server credentials, peer DNS checked both ways.
  TlsConfig tls;
};
std::unique_ptr<PeerTransfer> make_peer_transfer(PeerConfig);
}
