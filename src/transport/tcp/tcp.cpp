// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/tcp.hpp>
#include <algorithm>
#include <climits>
#include <utility>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <fcntl.h>
#include <cerrno>
#endif
namespace rinfabric {
namespace {
#ifdef _WIN32
using Sock = SOCKET;
constexpr Sock invalid = INVALID_SOCKET;
void close_sock(Sock s) { closesocket(s); }
bool retry() { auto e=WSAGetLastError(); return e==WSAEWOULDBLOCK || e==WSAEINTR; }
bool nonblock(Sock s) { u_long v=1; return ioctlsocket(s,FIONBIO,&v)==0; }
struct Network { bool ok; Network(){ WSADATA d{}; ok=WSAStartup(MAKEWORD(2,2),&d)==0; } ~Network(){if(ok) WSACleanup();} };
#else
using Sock = int;
constexpr Sock invalid = -1;
void close_sock(Sock s) { close(s); }
bool retry() { return errno==EAGAIN || errno==EWOULDBLOCK || errno==EINTR; }
bool nonblock(Sock s) { int f=fcntl(s,F_GETFL,0); return f>=0 && fcntl(s,F_SETFL,f|O_NONBLOCK)==0; }
struct Network { bool ok=true; };
#endif
struct Handle {
  Sock s=invalid;
  ~Handle(){if(s!=invalid) close_sock(s);}
  Sock release(){return std::exchange(s,invalid);}
};
using Clock=std::chrono::steady_clock;
IoStatus wait_ready(Sock s,bool writing,Clock::time_point deadline) {
#ifndef _WIN32
  if(s>=FD_SETSIZE) return IoStatus::error;
#endif
  for (;;) {
    auto now=Clock::now();
    if(now>=deadline) return IoStatus::timeout;
    auto us=std::chrono::duration_cast<std::chrono::microseconds>(deadline-now).count();
    us=std::clamp<decltype(us)>(us,1,1000000);
    timeval tv{static_cast<long>(us/1000000),static_cast<long>(us%1000000)};
    fd_set f; FD_ZERO(&f); FD_SET(s,&f);
#ifdef _WIN32
    int n=select(0,writing?nullptr:&f,writing?&f:nullptr,nullptr,&tv);
#else
    int n=select(s+1,writing?nullptr:&f,writing?&f:nullptr,nullptr,&tv);
#endif
    if(n>0) return IoStatus::ok;
    if(n<0 && !retry()) return IoStatus::error;
  }
}
}
struct TcpStream::Impl {
  std::shared_ptr<Network> network;
  Handle handle;
  Clock::time_point deadline=Clock::now();
};
TcpStream::TcpStream(std::unique_ptr<Impl> p):impl_(std::move(p)){}
TcpStream::~TcpStream()=default;
void TcpStream::set_deadline(Clock::time_point d){impl_->deadline=d;}
IoStatus TcpStream::read_exact(std::span<std::uint8_t> b){
  while(!b.empty()){
    auto status=wait_ready(impl_->handle.s,false,impl_->deadline);
    if(status!=IoStatus::ok) return status;
    auto n=recv(impl_->handle.s,reinterpret_cast<char*>(b.data()),static_cast<int>(std::min<std::size_t>(b.size(),INT_MAX)),0);
    if(n==0) return IoStatus::closed;
    if(n<0){if(retry()) continue; return IoStatus::error;}
    b=b.subspan(static_cast<std::size_t>(n));
  }
  return IoStatus::ok;
}
IoStatus TcpStream::write_exact(std::span<const std::uint8_t> b){
  while(!b.empty()){
    auto status=wait_ready(impl_->handle.s,true,impl_->deadline);
    if(status!=IoStatus::ok) return status;
#ifdef _WIN32
    constexpr int flags=0;
#else
    constexpr int flags=MSG_NOSIGNAL;
#endif
    auto n=send(impl_->handle.s,reinterpret_cast<const char*>(b.data()),static_cast<int>(std::min<std::size_t>(b.size(),INT_MAX)),flags);
    if(n==0) return IoStatus::closed;
    if(n<0){if(retry()) continue; return IoStatus::error;}
    b=b.subspan(static_cast<std::size_t>(n));
  }
  return IoStatus::ok;
}
TcpPair make_loopback_pair(){
  auto net=std::make_shared<Network>(); if(!net->ok) return {};
  Handle listener{socket(AF_INET,SOCK_STREAM,IPPROTO_TCP)};
  if(listener.s==invalid) return {};
  sockaddr_in addr{}; addr.sin_family=AF_INET; addr.sin_addr.s_addr=htonl(INADDR_LOOPBACK);
  if(bind(listener.s,reinterpret_cast<sockaddr*>(&addr),sizeof(addr))!=0 || listen(listener.s,1)!=0) return {};
#ifdef _WIN32
  int len=sizeof(addr);
#else
  socklen_t len=sizeof(addr);
#endif
  if(getsockname(listener.s,reinterpret_cast<sockaddr*>(&addr),&len)!=0) return {};
  Handle client{socket(AF_INET,SOCK_STREAM,IPPROTO_TCP)};
  if(client.s==invalid || connect(client.s,reinterpret_cast<sockaddr*>(&addr),sizeof(addr))!=0) return {};
  Handle server{accept(listener.s,nullptr,nullptr)};
  if(server.s==invalid || !nonblock(client.s) || !nonblock(server.s)) return {};
  auto wrap=[&](Handle& h){
    auto p=std::make_unique<TcpStream::Impl>(); p->network=net; p->handle.s=h.release();
    return std::make_unique<TcpStream>(std::move(p));
  };
  return {wrap(client),wrap(server)};
}
}
