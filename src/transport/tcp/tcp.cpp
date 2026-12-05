// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/tcp.hpp>
#include <algorithm>
#include <climits>
#include <utility>
#include <string>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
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
bool connecting() { auto e=WSAGetLastError(); return e==WSAEWOULDBLOCK || e==WSAEINPROGRESS || e==WSAEALREADY; }
bool retry() { auto e=WSAGetLastError(); return e==WSAEWOULDBLOCK || e==WSAEINTR; }
bool nonblock(Sock s) { u_long v=1; return ioctlsocket(s,FIONBIO,&v)==0; }
struct Network { bool ok; Network(){ WSADATA d{}; ok=WSAStartup(MAKEWORD(2,2),&d)==0; } ~Network(){if(ok) WSACleanup();} };
#else
using Sock = int;
constexpr Sock invalid = -1;
void close_sock(Sock s) { close(s); }
bool connecting() { return errno==EINPROGRESS || errno==EALREADY || errno==EINTR; }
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
IoStatus wait_ready(Sock s,bool writing,Clock::time_point deadline,const IoCancellation* cancel=nullptr) {
#ifndef _WIN32
  if(s>=FD_SETSIZE) return IoStatus::error;
#endif
  for (;;) {
    if(cancel&&cancel->requested())return IoStatus::error;
    auto now=Clock::now();
    if(now>=deadline) return IoStatus::timeout;
    auto us=std::chrono::duration_cast<std::chrono::microseconds>(deadline-now).count();
    us=std::clamp<decltype(us)>(us,1,cancel?20000:1000000);
    timeval tv{static_cast<long>(us/1000000),static_cast<long>(us%1000000)};
    fd_set f, errors; FD_ZERO(&f); FD_ZERO(&errors); FD_SET(s,&f); FD_SET(s,&errors);
#ifdef _WIN32
    int n=select(0,writing?nullptr:&f,writing?&f:nullptr,&errors,&tv);
#else
    int n=select(s+1,writing?nullptr:&f,writing?&f:nullptr,&errors,&tv);
#endif
    if(cancel&&cancel->requested())return IoStatus::error;
    if(n>0) return IoStatus::ok;
    if(n<0 && !retry()) return IoStatus::error;
  }
}
IoStatus wait_progress(Sock s,bool writing,TcpDeadline deadline,const std::function<bool()>& progress,std::chrono::milliseconds interval,const IoCancellation* cancel=nullptr){
  if(!progress)return wait_ready(s,writing,deadline,cancel);
  interval=std::clamp(interval,std::chrono::milliseconds(1),std::chrono::milliseconds(1000));
  for(;;){
    const auto now=Clock::now();if(now>=deadline)return IoStatus::timeout;
    auto status=wait_ready(s,writing,std::min(deadline,now+interval),cancel);
    if(status!=IoStatus::timeout||Clock::now()>=deadline)return status;
    try{if(!progress())return IoStatus::error;}catch(...){return IoStatus::error;}
  }
}
}
struct TcpStream::Impl {
  std::shared_ptr<Network> network;
  Handle handle;
  Clock::time_point deadline=Clock::now();
  std::shared_ptr<const IoCancellation> cancel;
};
TcpStream::TcpStream(std::unique_ptr<Impl> p):impl_(std::move(p)){}
TcpStream::~TcpStream()=default;
void TcpStream::set_deadline(Clock::time_point d){impl_->deadline=d;}
void TcpStream::set_cancellation(std::shared_ptr<const IoCancellation> token){impl_->cancel=std::move(token);}
bool TcpStream::cancelled()const noexcept{return impl_->cancel&&impl_->cancel->requested();}
IoStatus TcpStream::try_read(std::span<std::uint8_t> b,std::size_t& count){
  count=0;if(cancelled())return IoStatus::error;if(b.empty())return IoStatus::ok;
  if(Clock::now()>=impl_->deadline)return IoStatus::timeout;
  auto n=recv(impl_->handle.s,reinterpret_cast<char*>(b.data()),static_cast<int>(std::min<std::size_t>(b.size(),INT_MAX)),0);
  if(n==0)return IoStatus::closed;
  if(n<0)return retry()?IoStatus::ok:IoStatus::error;
  count=static_cast<std::size_t>(n);return IoStatus::ok;
}
IoStatus TcpStream::try_write(std::span<const std::uint8_t> b,std::size_t& count){
  count=0;if(cancelled())return IoStatus::error;if(b.empty())return IoStatus::ok;
  if(Clock::now()>=impl_->deadline)return IoStatus::timeout;
#ifdef _WIN32
  constexpr int flags=0;
#else
  constexpr int flags=MSG_NOSIGNAL;
#endif
  auto n=send(impl_->handle.s,reinterpret_cast<const char*>(b.data()),static_cast<int>(std::min<std::size_t>(b.size(),INT_MAX)),flags);
  if(n==0)return IoStatus::closed;
  if(n<0)return retry()?IoStatus::ok:IoStatus::error;
  count=static_cast<std::size_t>(n);return IoStatus::ok;
}
IoStatus TcpStream::wait_io(bool reading,bool writing){
  if(!reading&&!writing)return IoStatus::error;
  const auto s=impl_->handle.s;
#ifndef _WIN32
  if(s>=FD_SETSIZE)return IoStatus::error;
#endif
  for(;;){
    if(cancelled())return IoStatus::error;
    auto now=Clock::now();if(now>=impl_->deadline)return IoStatus::timeout;
    auto us=std::chrono::duration_cast<std::chrono::microseconds>(impl_->deadline-now).count();
    us=std::clamp<decltype(us)>(us,1,impl_->cancel?20000:1000000);
    timeval tv{static_cast<long>(us/1000000),static_cast<long>(us%1000000)};
    fd_set rd,wr,errors;FD_ZERO(&rd);FD_ZERO(&wr);FD_ZERO(&errors);
    if(reading)FD_SET(s,&rd);if(writing)FD_SET(s,&wr);FD_SET(s,&errors);
#ifdef _WIN32
    auto n=select(0,reading?&rd:nullptr,writing?&wr:nullptr,&errors,&tv);
#else
    auto n=select(s+1,reading?&rd:nullptr,writing?&wr:nullptr,&errors,&tv);
#endif
    if(cancelled())return IoStatus::error;
    if(n>0)return FD_ISSET(s,&errors)?IoStatus::error:IoStatus::ok;
    if(n<0&&!retry())return IoStatus::error;
  }
}
IoStatus TcpStream::read_some(std::span<std::uint8_t> b,std::size_t& count){
  count=0;
  if(cancelled())return IoStatus::error;
  if(b.empty()) return IoStatus::ok;
  for(;;){
    auto status=wait_ready(impl_->handle.s,false,impl_->deadline,impl_->cancel.get());
    if(status!=IoStatus::ok) return status;
    auto n=recv(impl_->handle.s,reinterpret_cast<char*>(b.data()),static_cast<int>(std::min<std::size_t>(b.size(),INT_MAX)),0);
    if(n==0) return IoStatus::closed;
    if(n<0){if(retry()) continue; return IoStatus::error;}
    count=static_cast<std::size_t>(n); return IoStatus::ok;
  }
}
IoStatus TcpStream::read_exact(std::span<std::uint8_t> b){
  if(cancelled())return IoStatus::error;
  while(!b.empty()){
    auto status=wait_ready(impl_->handle.s,false,impl_->deadline,impl_->cancel.get());
    if(status!=IoStatus::ok) return status;
    auto n=recv(impl_->handle.s,reinterpret_cast<char*>(b.data()),static_cast<int>(std::min<std::size_t>(b.size(),INT_MAX)),0);
    if(n==0) return IoStatus::closed;
    if(n<0){if(retry()) continue; return IoStatus::error;}
    b=b.subspan(static_cast<std::size_t>(n));
  }
  return IoStatus::ok;
}
IoStatus TcpStream::write_exact(std::span<const std::uint8_t> b){return write_exact(b,{},std::chrono::seconds(1));}
IoStatus TcpStream::write_exact(std::span<const std::uint8_t> b,const std::function<bool()>& progress,std::chrono::milliseconds interval){
  if(cancelled())return IoStatus::error;
  while(!b.empty()){
    auto status=wait_progress(impl_->handle.s,true,impl_->deadline,progress,interval,impl_->cancel.get());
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
namespace {
bool parse_address(std::string_view address, std::uint16_t port, sockaddr_in& out) {
  if(address.empty() || address.size()>15 || address.find('\0')!=std::string_view::npos) return false;
  std::string text(address);
  out={}; out.sin_family=AF_INET; out.sin_port=htons(port);
  if(inet_pton(AF_INET,text.c_str(),&out.sin_addr)!=1) return false;
  const auto ip=ntohl(out.sin_addr.s_addr);
  return ip!=0 && ip!=0xffffffffu && (ip>>28)!=0xe && (ip>>28)!=0xf;
}
std::unique_ptr<TcpStream> wrap_socket(Handle& h, const std::shared_ptr<Network>& net, TcpDeadline deadline) {
  auto p=std::make_unique<TcpStream::Impl>();
  p->network=net; p->handle.s=h.release(); p->deadline=deadline;
  return std::make_unique<TcpStream>(std::move(p));
}
}
struct TcpListener::Impl {
  std::shared_ptr<Network> network;
  Handle handle;
  std::uint16_t port=0;
};
TcpListener::TcpListener(std::unique_ptr<Impl> p):impl_(std::move(p)){}
TcpListener::~TcpListener()=default;
std::uint16_t TcpListener::port() const noexcept { return impl_->port; }
std::unique_ptr<TcpListener> TcpListener::bind_ipv4(std::string_view address,std::uint16_t port) {
  auto p=std::make_unique<Impl>();
  p->network=std::make_shared<Network>();
  if(!p->network->ok) return {};
  sockaddr_in addr{};
  if(!parse_address(address,port,addr)) return {};
  p->handle.s=socket(AF_INET,SOCK_STREAM,IPPROTO_TCP);
  if(p->handle.s==invalid || !nonblock(p->handle.s)) return {};
#ifdef _WIN32
  BOOL exclusive=TRUE;
  if(setsockopt(p->handle.s,SOL_SOCKET,SO_EXCLUSIVEADDRUSE,reinterpret_cast<const char*>(&exclusive),sizeof(exclusive))!=0) return {};
#endif
  if(bind(p->handle.s,reinterpret_cast<sockaddr*>(&addr),sizeof(addr))!=0 || listen(p->handle.s,16)!=0) return {};
#ifdef _WIN32
  int len=sizeof(addr);
#else
  socklen_t len=sizeof(addr);
#endif
  if(getsockname(p->handle.s,reinterpret_cast<sockaddr*>(&addr),&len)!=0) return {};
  p->port=ntohs(addr.sin_port);
  return std::unique_ptr<TcpListener>(new TcpListener(std::move(p)));
}
TcpConnectResult TcpListener::accept_until(TcpDeadline deadline) {
  for(;;){
    auto status=wait_ready(impl_->handle.s,false,deadline);
    if(status!=IoStatus::ok) return {status,{}};
    Handle h{accept(impl_->handle.s,nullptr,nullptr)};
    if(h.s==invalid){if(retry()) continue; return {IoStatus::error,{}};}
    if(!nonblock(h.s)) return {IoStatus::error,{}};
    return {IoStatus::ok,wrap_socket(h,impl_->network,deadline)};
  }
}
TcpConnectResult connect_tcp(std::string_view address,std::uint16_t port,TcpDeadline deadline){return connect_tcp(address,port,deadline,{},std::chrono::seconds(1));}
TcpConnectResult connect_tcp(std::string_view address,std::uint16_t port,TcpDeadline deadline,const std::function<bool()>& progress,std::chrono::milliseconds interval){
  auto net=std::make_shared<Network>();
  sockaddr_in addr{};
  if(!net->ok || !port || !parse_address(address,port,addr)) return {IoStatus::error,{}};
  if(Clock::now()>=deadline) return {IoStatus::timeout,{}};
  Handle h{socket(AF_INET,SOCK_STREAM,IPPROTO_TCP)};
  if(h.s==invalid || !nonblock(h.s)) return {IoStatus::error,{}};
  if(connect(h.s,reinterpret_cast<sockaddr*>(&addr),sizeof(addr))!=0){
    if(!connecting()) return {IoStatus::error,{}};
    auto status=wait_progress(h.s,true,deadline,progress,interval);
    if(status!=IoStatus::ok) return {status,{}};
    int error=0;
#ifdef _WIN32
    int len=sizeof(error);
#else
    socklen_t len=sizeof(error);
#endif
    if(getsockopt(h.s,SOL_SOCKET,SO_ERROR,reinterpret_cast<char*>(&error),&len)!=0 || error!=0) return {IoStatus::error,{}};
  }
  return {IoStatus::ok,wrap_socket(h,net,deadline)};
}
TcpPair make_loopback_pair(){
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);
  if(!listener) return {};
  auto deadline=Clock::now()+std::chrono::seconds(5);
  auto client=connect_tcp("127.0.0.1",listener->port(),deadline);
  if(client.status!=IoStatus::ok) return {};
  auto server=listener->accept_until(deadline);
  if(server.status!=IoStatus::ok) return {};
  return {std::move(client.stream),std::move(server.stream)};
}
}
