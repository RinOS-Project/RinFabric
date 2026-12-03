// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/frame.hpp>
#include <chrono>
#include <memory>
namespace rinfabric {
// Connected loopback-only TCP stream for transport development. No remote listener.
class TcpStream final : public ByteStream {
public:
  struct Impl;
  explicit TcpStream(std::unique_ptr<Impl>);
  ~TcpStream() override;
  TcpStream(const TcpStream&) = delete;
  TcpStream& operator=(const TcpStream&) = delete;
  void set_deadline(std::chrono::steady_clock::time_point);
  IoStatus read_exact(std::span<std::uint8_t>) override;
  IoStatus write_exact(std::span<const std::uint8_t>) override;
private:
  std::unique_ptr<Impl> impl_;
};
struct TcpPair { std::unique_ptr<TcpStream> client, server; };
// Creates two connected sockets using a temporary IPv4 loopback listener.
TcpPair make_loopback_pair();
}
