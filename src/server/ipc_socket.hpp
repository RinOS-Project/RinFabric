// SPDX-License-Identifier: Apache-2.0
#pragma once
#ifdef __linux__
#include <rinfabric/peer_transfer.hpp>
#include <sys/socket.h>
#include <sys/un.h>
#include <poll.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <utility>
#include <algorithm>
#include <cstddef>
namespace rinfabric::ipc_detail {
struct Fd {
  int value=-1;
  Fd()=default;
  explicit Fd(int v):value(v){}
  ~Fd(){if(value>=0)::close(value);}
  Fd(const Fd&)=delete;Fd& operator=(const Fd&)=delete;
  Fd(Fd&& x)noexcept:value(std::exchange(x.value,-1)){}
  Fd& operator=(Fd&& x)noexcept{if(this!=&x){if(value>=0)::close(value);value=std::exchange(x.value,-1);}return *this;}
  explicit operator bool()const{return value>=0;}
};
inline sockaddr_un address(const PeerToken& token){
  sockaddr_un a{};a.sun_family=AF_UNIX;
  constexpr char hex[]="0123456789abcdef";constexpr char prefix[]="rinfabric-ipc-";
  std::memcpy(a.sun_path+1,prefix,sizeof(prefix)-1);
  auto pos=sizeof(prefix);
  for(auto b:token){a.sun_path[pos++]=hex[b>>4];a.sun_path[pos++]=hex[b&15];}
  return a;
}
inline constexpr socklen_t address_size=offsetof(sockaddr_un,sun_path)+1+14+64;
inline bool wait(int fd,short events,TcpDeadline d){
  for(;;){
    auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(d-std::chrono::steady_clock::now()).count();
    if(remaining<=0)return false;
    pollfd p{fd,events,0};auto rc=::poll(&p,1,static_cast<int>(std::min<std::int64_t>(remaining,1000)));
    if(rc>0)return (p.revents&events)!=0;
    if(rc<0&&errno!=EINTR)return false;
  }
}
inline bool same_uid(int fd){
  ucred cred{};socklen_t size=sizeof(cred);
  return ::getsockopt(fd,SOL_SOCKET,SO_PEERCRED,&cred,&size)==0&&size==sizeof(cred)&&cred.uid==::geteuid();
}
inline Fd listener(const PeerToken& token){
  Fd fd(::socket(AF_UNIX,SOCK_SEQPACKET|SOCK_CLOEXEC|SOCK_NONBLOCK,0));if(!fd)return {};
  auto a=address(token);
  if(::bind(fd.value,reinterpret_cast<sockaddr*>(&a),address_size)!=0||::listen(fd.value,1)!=0)return {};
  return fd;
}
inline Fd connect(const PeerToken& token,TcpDeadline d){
  Fd fd(::socket(AF_UNIX,SOCK_SEQPACKET|SOCK_CLOEXEC|SOCK_NONBLOCK,0));if(!fd)return {};
  auto a=address(token);
  if(::connect(fd.value,reinterpret_cast<sockaddr*>(&a),address_size)!=0){
    if(errno!=EINPROGRESS||!wait(fd.value,POLLOUT,d))return {};
    int error=0;socklen_t n=sizeof(error);
    if(::getsockopt(fd.value,SOL_SOCKET,SO_ERROR,&error,&n)!=0||error)return {};
  }
  if(!same_uid(fd.value))return {};
  return fd;
}
// SOCK_SEQPACKET preserves record boundaries. A failed syscall has not
// transferred the descriptor; a positive unexpected size is ambiguous.
enum class FdSend { not_sent, sent, uncertain };
inline FdSend send_fd_status(int socket,int fd,const PeerToken& token,TcpDeadline d){
  if(socket<0||fd<0)return FdSend::not_sent;
  iovec iov{const_cast<std::uint8_t*>(token.data()),token.size()};
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))]{};
  msghdr msg{};msg.msg_iov=&iov;msg.msg_iovlen=1;msg.msg_control=control;msg.msg_controllen=sizeof(control);
  auto c=CMSG_FIRSTHDR(&msg);c->cmsg_level=SOL_SOCKET;c->cmsg_type=SCM_RIGHTS;c->cmsg_len=CMSG_LEN(sizeof(int));
  std::memcpy(CMSG_DATA(c),&fd,sizeof(fd));
  for(;;){
    if(!wait(socket,POLLOUT,d))return FdSend::not_sent;
    const auto n=::sendmsg(socket,&msg,MSG_NOSIGNAL|MSG_DONTWAIT);
    if(n==static_cast<ssize_t>(token.size()))return FdSend::sent;
    if(n>=0)return FdSend::uncertain;
    if(errno!=EINTR&&errno!=EAGAIN&&errno!=EWOULDBLOCK)return FdSend::not_sent;
  }
}
inline bool send_fd(int socket,int fd,const PeerToken& token,TcpDeadline d){
  return send_fd_status(socket,fd,token,d)==FdSend::sent;
}
inline Fd receive_fd(int listener,const PeerToken& token,TcpDeadline d){
  if(!wait(listener,POLLIN,d))return {};
  Fd socket(::accept4(listener,nullptr,nullptr,SOCK_CLOEXEC|SOCK_NONBLOCK));if(!socket||!same_uid(socket.value)||!wait(socket.value,POLLIN,d))return {};
  PeerToken got{};iovec iov{got.data(),got.size()};
  alignas(cmsghdr) char control[CMSG_SPACE(4*sizeof(int))]{};
  msghdr msg{};msg.msg_iov=&iov;msg.msg_iovlen=1;msg.msg_control=control;msg.msg_controllen=sizeof(control);
  auto n=::recvmsg(socket.value,&msg,MSG_CMSG_CLOEXEC);if(n<0)return {};
  Fd result;unsigned count=0;bool bad=false;
  for(auto c=CMSG_FIRSTHDR(&msg);c;c=CMSG_NXTHDR(&msg,c)){
    if(c->cmsg_level!=SOL_SOCKET||c->cmsg_type!=SCM_RIGHTS||c->cmsg_len<CMSG_LEN(0)){bad=true;continue;}
    auto bytes=c->cmsg_len-CMSG_LEN(0);if(bytes%sizeof(int))bad=true;
    for(std::size_t i=0;i<bytes/sizeof(int);++i){
      int fd=-1;std::memcpy(&fd,CMSG_DATA(c)+i*sizeof(int),sizeof(fd));
      if(++count==1)result=Fd(fd);else if(fd>=0)::close(fd);
    }
  }
  if(bad||count!=1||!result||n!=static_cast<ssize_t>(token.size())||(msg.msg_flags&(MSG_CTRUNC|MSG_TRUNC))||got!=token)return {};
  return result;
}
}
#endif
