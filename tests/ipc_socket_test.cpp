// SPDX-License-Identifier: Apache-2.0
#include "../src/server/ipc_socket.hpp"
#include <fcntl.h>
#include <cstdio>
using namespace rinfabric;
using namespace rinfabric::ipc_detail;
using namespace std::chrono_literals;
#define CHECK(x) do{if(!(x)){std::fprintf(stderr,"IPC socket failure at line %d\n",__LINE__);return 1;}}while(false)
int main(){
  PeerToken token{};auto pid=::getpid();std::memcpy(token.data(),&pid,sizeof(pid));
  Fd data(::open("/dev/null",O_RDONLY|O_CLOEXEC));CHECK(data);
  auto deadline=std::chrono::steady_clock::now()+2s;
  auto server=listener(token);CHECK(server);
  auto client=rinfabric::ipc_detail::connect(token,deadline);CHECK(client);
  CHECK(send_fd_status(client.value,data.value,token,std::chrono::steady_clock::now()-1s)==FdSend::not_sent);
  CHECK(send_fd_status(client.value,-1,token,deadline)==FdSend::not_sent);
  CHECK(send_fd_status(client.value,data.value,token,deadline)==FdSend::sent);
  auto received=receive_fd(server.value,token,deadline);CHECK(received);
  CHECK((::fcntl(received.value,F_GETFD)&FD_CLOEXEC)!=0);
  client=Fd{};received=Fd{};server=Fd{};
  ++token.back();server=listener(token);CHECK(server);
  client=rinfabric::ipc_detail::connect(token,deadline);CHECK(client);
  auto wrong=token;++wrong.back();
  CHECK(send_fd_status(client.value,data.value,wrong,deadline)==FdSend::sent);
  CHECK(!receive_fd(server.value,token,deadline));
  int pair[2];CHECK(::socketpair(AF_UNIX,SOCK_SEQPACKET|SOCK_CLOEXEC|SOCK_NONBLOCK,0,pair)==0);
  Fd writer(pair[0]),reader(pair[1]);reader=Fd{};
  CHECK(send_fd_status(writer.value,data.value,token,deadline)==FdSend::not_sent);
  return 0;
}
