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
// The aggregate input per TILE fits distributed_round_budget; a
// logical operation may span multiple tiles under one absolute deadline.
// All payloads use little-endian IEEE754 FP32 for sum, opaque bytes otherwise.
struct DistributedProgress {
  IoStatus io=IoStatus::error;
  // Confirmed bytes per shard, not contiguous total output bytes for
  // AllGather. Every output shard has this confirmed prefix.
  std::uint64_t completed=0;
  // A local write callback may have modified part of the next tile.
  bool write_uncertain=false;
};
using DistributedRead=std::function<bool(std::uint64_t,std::span<std::uint8_t>)>;
using DistributedWrite=std::function<bool(std::uint64_t,std::span<const std::uint8_t>)>;
class DistributedRank {
  std::unique_ptr<TlsStream> stream_;
  std::size_t rank_,ranks_;
  std::uint64_t sequence_=1;
  DistributedRank(std::unique_ptr<TlsStream> stream,std::size_t rank,std::size_t ranks)
    :stream_(std::move(stream)),rank_(rank),ranks_(ranks){}
public:
  static std::unique_ptr<DistributedRank> connect(std::string_view address,std::uint16_t port,
    const TlsConfig&,std::size_t rank,std::size_t ranks,const DistributedTicket&,TcpDeadline,IoStatus&);
  // One caller owns this connection. Each tile is published only after
  // positive group receipt. Earlier tiles remain on later failure; no
  // replay. A single-tile operation is unchanged on transport failure.
  // Span input/output must be disjoint or an exact supported in-place
  // alias (broadcast/allreduce, own gather/scatter shard).
  IoStatus submit(RendezvousRequest,std::span<const std::uint8_t> input,
    std::span<std::uint8_t> output,TcpDeadline);
  DistributedProgress submit_progress(RendezvousRequest,std::span<const std::uint8_t> input,
    std::span<std::uint8_t> output,TcpDeadline);
  // Bounded streaming path for remote GPU staging. Callbacks use
  // logical rank-local tensor offsets and must preserve future input
  // bytes. A false/throwing callback closes the connection. No callback
  // may reenter this object; scratch is borrowed only during the call.
  DistributedProgress submit_tiles(RendezvousRequest,const DistributedRead&,
    const DistributedWrite&,TcpDeadline);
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
