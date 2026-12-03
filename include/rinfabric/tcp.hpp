// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/frame.hpp>
#include <chrono>
#include <memory>
#include <string_view>
namespace rinfabric {
// Raw TCP transport. Authentication and encryption are the caller's responsibility.
class TcpStream final : public ByteStream {
public:
  struct Impl;
  explicit TcpStream(std::unique_ptr<Impl>);
  ~TcpStream() override;
  TcpStream(const TcpStream&) = delete;
  TcpStream& operator=(const TcpStream&) = delete;
  // Partial I/O for layered transports; count is zero on failure.
  IoStatus read_some(std::span<std::uint8_t>, std::size_t& count);
  void set_deadline(std::chrono::steady_clock::time_point);
  IoStatus read_exact(std::span<std::uint8_t>) override;
  IoStatus write_exact(std::span<const std::uint8_t>) override;
private:
  std::unique_ptr<Impl> impl_;
};
struct TcpConnectResult {
  IoStatus status;
  std::unique_ptr<TcpStream> stream;
};
using TcpDeadline = std::chrono::steady_clock::time_point;
// Numeric IPv4 only; no DNS blocking. Port zero is invalid for connect.
TcpConnectResult connect_tcp(std::string_view address, std::uint16_t port, TcpDeadline deadline);
class TcpListener {
public:
  struct Impl;
  ~TcpListener();
  TcpListener(const TcpListener&) = delete;
  TcpListener& operator=(const TcpListener&) = delete;
  // Explicit numeric bind address; wildcard binding is rejected.
  static std::unique_ptr<TcpListener> bind_ipv4(std::string_view address, std::uint16_t port);
  std::uint16_t port() const noexcept;
  TcpConnectResult accept_until(TcpDeadline deadline);
private:
  explicit TcpListener(std::unique_ptr<Impl>);
  std::unique_ptr<Impl> impl_;
};
struct TcpPair { std::unique_ptr<TcpStream> client, server; };
// Creates two connected sockets using a temporary IPv4 loopback listener.
TcpPair make_loopback_pair();
}
