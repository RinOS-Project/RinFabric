// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/tcp.hpp>
#include <rinfabric/gdr_region.hpp>
#include <functional>
namespace rinfabric {
inline constexpr std::size_t rdma_payload_limit=1024*1024;
inline constexpr std::size_t rdma_tag_bytes=16;
inline constexpr std::size_t rdma_threshold=256*1024;
inline constexpr std::size_t rdma_fragment_bytes=256*1024,rdma_fragment_limit=4;
inline constexpr std::size_t rdma_fragment_capacity=rdma_payload_limit+rdma_fragment_limit*rdma_tag_bytes;
// The constructor/prepare argument stays payload+one tag, even for a
// fragmented logical record. A fragment layout is defined by payload only.
struct RdmaFragments {
  std::size_t payload=0;
  constexpr std::size_t count()const noexcept{
    return payload&&payload<=rdma_payload_limit?(payload+rdma_fragment_bytes-1)/rdma_fragment_bytes:0;
  }
  constexpr std::size_t plain_size(std::size_t i)const noexcept{
    if(i>=count())return 0;
    auto remaining=payload-i*rdma_fragment_bytes;
    return remaining<rdma_fragment_bytes?remaining:rdma_fragment_bytes;
  }
  constexpr std::size_t wire_offset(std::size_t i)const noexcept{return i*(rdma_fragment_bytes+rdma_tag_bytes);}
  constexpr std::size_t wire_size(std::size_t i)const noexcept{return i<count()?plain_size(i)+rdma_tag_bytes:0;}
  constexpr std::size_t storage_size()const noexcept{return count()?payload+count()*rdma_tag_bytes:0;}
};
bool rdma_runtime_available() noexcept;
bool gdr_runtime_available() noexcept;
// Private host or dedicated device DMA-BUF records, RC SEND/RECV.
// No remote address or rkey export; direct region must outlive the record.
// One logical record, at most four host-only SEND/RECV fragments, one owner,
// bounded setup/completion deadlines. Legacy/direct mode remains one WR.
// Persistent mode reserves maximum record capacity; each new record requires
// successful prior completion and explicit prepare_record before TLS readiness.
class RdmaRecord {
public:
  struct Impl;
  ~RdmaRecord();
  RdmaRecord(const RdmaRecord&)=delete;
  RdmaRecord& operator=(const RdmaRecord&)=delete;
  static std::unique_ptr<RdmaRecord> listen(std::string_view bind_ip,std::size_t wire_bytes,bool persistent=false,GdrRegion* direct=nullptr,bool fragmented=false);
  static std::unique_ptr<RdmaRecord> connect(std::string_view bind_ip,std::string_view peer_ip,std::uint16_t port,std::size_t wire_bytes,TcpDeadline,bool persistent=false,GdrRegion* direct=nullptr,bool fragmented=false);
  std::uint16_t port()const noexcept;
  bool accept(TcpDeadline);
  // Owner progress on idle CM/CQ waits. Caller must protect the record's
  // private MR and user range; no reentrant transport or lifecycle calls.
  // False or exception aborts; never replay a potentially submitted record.
  using WaitProgress=std::function<bool()>;
  bool accept(TcpDeadline,const WaitProgress&);
  static std::unique_ptr<RdmaRecord> connect(std::string_view bind_ip,std::string_view peer_ip,std::uint16_t port,std::size_t wire_bytes,TcpDeadline,bool persistent,GdrRegion* direct,bool fragmented,const WaitProgress&);
  bool prepare_record(std::size_t wire_bytes);
  std::span<std::uint8_t> buffer()noexcept;
  bool fragmented()const noexcept;
  std::span<std::uint8_t> fragment_buffer(std::size_t index)noexcept;
  bool post_fragment(std::size_t index,TcpDeadline);
  bool finish_fragments(TcpDeadline);
  bool finish_fragments(TcpDeadline,const WaitProgress&);
  // Consume exactly one ordered receive CQE; fragment bytes become
  // readable only after positive completion. No rearm until all complete.
  bool receive_fragment(std::size_t index,TcpDeadline);
  bool receive_fragment(std::size_t index,TcpDeadline,const WaitProgress&);
  bool send(TcpDeadline);
  bool send(TcpDeadline,const WaitProgress&);
  bool receive(TcpDeadline);
  bool receive(TcpDeadline,const WaitProgress&);
private:
  explicit RdmaRecord(std::unique_ptr<Impl>);
  std::unique_ptr<Impl> impl_;
};
// One unique TLS-exported key per ticket. The fixed nonce is safe only
// under that single-use key contract. AAD is the exact 40-byte ticket header.
bool rdma_seal(std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,std::span<const std::uint8_t> plain,std::span<std::uint8_t> wire);
bool rdma_open(std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,std::span<const std::uint8_t> wire,std::span<std::uint8_t> plain);
}
