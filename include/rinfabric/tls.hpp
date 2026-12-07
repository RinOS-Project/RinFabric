// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/tcp.hpp>
#include <string>
#include <functional>
namespace rinfabric {
enum class TlsRole { client, server };
struct TlsConfig {
  TlsRole role;
  std::string ca_file, certificate_file, key_file;
  // Required DNS identity of the peer, on BOTH sides. No wildcard matching.
  std::string peer_dns_name;
  // Optional distributed-only ALPN offer/selection, legacy peers may omit it.
  bool distributed_window=false;
  bool distributed_peer_window=false;
  bool distributed_cycle_window=false;
  bool distributed_batch_window=false;
  bool distributed_adaptive_tile=false;
  bool distributed_adaptive_batch=false;
  bool distributed_direct_peer=false;
  bool distributed_direct_reuse=false;
  bool distributed_direct_batch=false;
  bool distributed_direct_cycle=false;
  bool distributed_cycle_stage=false;
  bool distributed_gpu_reduce=false;
  bool distributed_direct_scatter=false;
  bool distributed_scatter_parallel=false;
  bool distributed_direct_gather=false;
  bool distributed_direct_allreduce=false;
  bool distributed_ring_allreduce=false;
  bool distributed_tree_allreduce=false;
  bool distributed_topology=false;
  bool distributed_narrow_reduce=false;
  bool distributed_narrow_direct=false;
  bool distributed_narrow_partial=false;
  bool distributed_fp8_reduce=false;
  bool distributed_fp8_direct=false;
  bool distributed_fp8_partial=false;
  bool distributed_fp64_reduce=false;
  bool distributed_extrema=false;
  bool distributed_narrow_extrema=false;
  bool distributed_arithmetic=false;
  bool distributed_narrow_arithmetic=false;
  bool distributed_integer_reduce=false;
  bool distributed_integer_average=false;
  bool distributed_integer_topology=false;
  bool distributed_float_topology=false;
};
// Bounded caller-owned plaintext buffers; no record/application replay.
inline constexpr std::size_t tls_exchange_byte_limit=8*1024*1024+4096;
inline constexpr std::size_t tls_exchange_span_limit=32;
struct TlsExchangeResult {
  IoStatus status=IoStatus::error;
  std::size_t accepted=0,received=0; // accepted by TLS, not peer acknowledgement
};
class TlsStream final : public ByteStream {
public:
  struct Impl;
  ~TlsStream() override;
  TlsStream(const TlsStream&)=delete;
  TlsStream& operator=(const TlsStream&)=delete;
  void set_deadline(TcpDeadline);
  bool distributed_window()const noexcept;
  bool distributed_peer_window()const noexcept;
  bool distributed_cycle_window()const noexcept;
  bool distributed_batch_window()const noexcept;
  bool distributed_adaptive_tile()const noexcept;
  bool distributed_adaptive_batch()const noexcept;
  bool distributed_direct_peer()const noexcept;
  bool distributed_direct_reuse()const noexcept;
  bool distributed_direct_batch()const noexcept;
  bool distributed_direct_cycle()const noexcept;
  bool distributed_cycle_stage()const noexcept;
  bool distributed_gpu_reduce()const noexcept;
  bool distributed_direct_scatter()const noexcept;
  bool distributed_scatter_parallel()const noexcept;
  bool distributed_direct_gather()const noexcept;
  bool distributed_direct_allreduce()const noexcept;
  bool distributed_ring_allreduce()const noexcept;
  bool distributed_tree_allreduce()const noexcept;
  bool distributed_topology()const noexcept;
  bool distributed_narrow_reduce()const noexcept;
  bool distributed_narrow_direct()const noexcept;
  bool distributed_narrow_partial()const noexcept;
  bool distributed_fp8_reduce()const noexcept;
  bool distributed_fp8_direct()const noexcept;
  bool distributed_fp8_partial()const noexcept;
  bool distributed_fp64_reduce()const noexcept;
  bool distributed_extrema()const noexcept;
  bool distributed_narrow_extrema()const noexcept;
  bool distributed_arithmetic()const noexcept;
  bool distributed_narrow_arithmetic()const noexcept;
  bool distributed_integer_reduce()const noexcept;
  bool distributed_integer_average()const noexcept;
  bool distributed_integer_topology()const noexcept;
  bool distributed_float_topology()const noexcept;
  // Owner-only scoped attachment. A cancelled TLS operation is fatal;
  // removing a token never revives a failed session.
  void set_cancellation(std::shared_ptr<const IoCancellation>) noexcept;
  // A distinct per-ticket key, bound to the mutually authenticated TLS session.
  bool export_peer_rdma_key(std::span<const std::uint8_t> ticket_header,std::span<std::uint8_t> key);
  bool export_peer_rdma_fragment_key(std::span<const std::uint8_t> ticket_header,std::uint32_t index,std::span<std::uint8_t> key);
  bool export_peer_gdr_key(std::span<const std::uint8_t> ticket_header,std::span<std::uint8_t> key);
  // Called on the reading thread during idle TCP waits; false aborts TLS.
  void set_read_maintenance(std::function<bool()>);
  // Optional shorter idle slice for an owner-only bounded protocol phase.
  // Never changes the absolute TLS deadline; interval must be positive.
  void set_read_maintenance(std::function<bool()>,std::chrono::milliseconds interval);
  IoStatus read_exact(std::span<std::uint8_t>) override;
  IoStatus write_exact(std::span<const std::uint8_t>) override;
  // Scoped idle-write progress; the callback is never retained on return.
  IoStatus write_exact(std::span<const std::uint8_t>,const std::function<bool()>&,std::chrono::milliseconds);
  // Exchange known-length plaintext in both directions on the same owner.
  // Nonoverlapping immutable send spans and writable receive span must stay
  // valid for the call. On failure the TLS stream is permanently unusable.
  // Not for idle-maintenance/server dispatch; caller validates framing.
  TlsExchangeResult exchange_exact(std::span<const std::span<const std::uint8_t>>,std::span<std::uint8_t>);
  // Consumes TCP ownership even on failure. No plaintext fallback.
  static std::unique_ptr<TlsStream> authenticate(std::unique_ptr<TcpStream>,const TlsConfig&,TcpDeadline,IoStatus&);
  // Owner-only progress on handshake read/write stalls. The
  // callback is removed before a successfully authenticated stream returns.
  static std::unique_ptr<TlsStream> authenticate(std::unique_ptr<TcpStream>,const TlsConfig&,TcpDeadline,IoStatus&,std::function<bool()>,std::chrono::milliseconds interval);
private:
  explicit TlsStream(std::unique_ptr<Impl>);
  std::unique_ptr<Impl> impl_;
};
}
