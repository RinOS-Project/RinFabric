// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/tcp.hpp>
#include <rinfabric/gdr_region.hpp>
namespace rinfabric {
inline constexpr std::size_t rdma_payload_limit=1024*1024;
inline constexpr std::size_t rdma_tag_bytes=16;
inline constexpr std::size_t rdma_threshold=256*1024;
bool rdma_runtime_available() noexcept;
bool gdr_runtime_available() noexcept;
// Private host or dedicated device DMA-BUF records, RC SEND/RECV.
// No remote address or rkey export; direct region must outlive the record.
// At most one outstanding record, one owner, bounded setup/completion deadlines.
// Persistent mode reserves maximum record capacity; each new record requires
// successful prior completion and explicit prepare_record before TLS readiness.
class RdmaRecord {
public:
  struct Impl;
  ~RdmaRecord();
  RdmaRecord(const RdmaRecord&)=delete;
  RdmaRecord& operator=(const RdmaRecord&)=delete;
  static std::unique_ptr<RdmaRecord> listen(std::string_view bind_ip,std::size_t wire_bytes,bool persistent=false,GdrRegion* direct=nullptr);
  static std::unique_ptr<RdmaRecord> connect(std::string_view bind_ip,std::string_view peer_ip,std::uint16_t port,std::size_t wire_bytes,TcpDeadline,bool persistent=false,GdrRegion* direct=nullptr);
  std::uint16_t port()const noexcept;
  bool accept(TcpDeadline);
  bool prepare_record(std::size_t wire_bytes);
  std::span<std::uint8_t> buffer()noexcept;
  bool send(TcpDeadline);
  bool receive(TcpDeadline);
private:
  explicit RdmaRecord(std::unique_ptr<Impl>);
  std::unique_ptr<Impl> impl_;
};
// One unique TLS-exported key per ticket. The fixed nonce is safe only
// under that single-use key contract. AAD is the exact 40-byte ticket header.
bool rdma_seal(std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,std::span<const std::uint8_t> plain,std::span<std::uint8_t> wire);
bool rdma_open(std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,std::span<const std::uint8_t> wire,std::span<std::uint8_t> plain);
}
