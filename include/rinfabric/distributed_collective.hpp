// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/collective_rendezvous.hpp>
#include <rinfabric/tls.hpp>
namespace rinfabric {
// Dedicated authenticated cross-process reference transport. One fixed
// rank set per server invocation; no process-local pointer/handle on wire.
// Tickets are independent cryptographically random 32-byte credentials,
// provisioned out of band and consumed once by the server's admission.
using DistributedTicket=std::array<std::uint8_t,32>;
inline constexpr std::size_t distributed_round_budget=8*1024*1024;
// Operation numbers match RendezvousRequest. The byte count is the full
// tensor for broadcast/allreduce, a per-rank shard for gather/scatter.
// The aggregate input per operation must fit distributed_round_budget.
// All payloads use little-endian IEEE754 FP32 for sum, opaque bytes otherwise.
class DistributedRank {
  std::unique_ptr<TlsStream> stream_;
  std::size_t rank_,ranks_;
  std::uint64_t sequence_=1;
  DistributedRank(std::unique_ptr<TlsStream> stream,std::size_t rank,std::size_t ranks)
    :stream_(std::move(stream)),rank_(rank),ranks_(ranks){}
public:
  static std::unique_ptr<DistributedRank> connect(std::string_view address,std::uint16_t port,
    const TlsConfig&,std::size_t rank,std::size_t ranks,const DistributedTicket&,TcpDeadline,IoStatus&);
  // One caller owns this connection. Returns only after positive group
  // receipt; output remains unchanged on failure. Any failure retires
  // the connection: no retry/replay. Other ranks may have completed.
  IoStatus submit(RendezvousRequest,std::span<const std::uint8_t> input,
    std::span<std::uint8_t> output,TcpDeadline);
  // Collective close: every rank must call in matching sequence.
  IoStatus close(TcpDeadline);
};
// Accept exactly one authenticated rank per ticket, then execute matching
// rounds until collective close. Any malformed/missing/duplicate rank,
// metadata mismatch or I/O failure closes the entire group. No retry.
IoStatus serve_distributed_group(TcpListener&,const TlsConfig&,
    std::span<const DistributedTicket>,TcpDeadline join_deadline,
    std::chrono::milliseconds round_timeout);
}
