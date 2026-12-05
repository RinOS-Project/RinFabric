// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/tcp.hpp>
#include <future>
#include <array>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(){
  auto now=std::chrono::steady_clock::now();
  if(TcpListener::bind_ipv4("0.0.0.0",0)) return 7;
  if(connect_tcp("not-an-ip",1,now+1s).status!=IoStatus::error) return 8;
  if(connect_tcp("127.0.0.1",0,now+1s).status!=IoStatus::error) return 9;
  if(connect_tcp("127.0.0.1",1,now).status!=IoStatus::timeout) return 10;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);
  if(!listener || !listener->port()) return 11;
  if(listener->accept_until(std::chrono::steady_clock::now()+20ms).status!=IoStatus::timeout) return 12;
  auto p=make_loopback_pair(); if(!p.client || !p.server) return 1;
  auto deadline=std::chrono::steady_clock::now()+5s;
  p.client->set_deadline(deadline); p.server->set_deadline(deadline);
  Frame in{{1,42,3},{1,2,3}}, out{};
  if(write_frame(*p.client,in)!=IoStatus::ok || read_frame(*p.server,out)!=IoStatus::ok) return 2;
  if(out.header.request_id!=42 || out.payload!=in.payload) return 3;
  if(write_frame(*p.client,in,2)!=IoStatus::invalid_frame) return 4;
  p.server->set_deadline(std::chrono::steady_clock::now()+20ms);
  if(read_frame(*p.server,out)!=IoStatus::timeout) return 5;
  p.server->set_deadline(std::chrono::steady_clock::now()+5s);
  p.client.reset();
  if(read_frame(*p.server,out)!=IoStatus::closed) return 6;
  auto q=make_loopback_pair();if(!q.client||!q.server)return 13;
  auto cancel=std::make_shared<IoCancellation>();
  q.client->set_cancellation(cancel);
  q.client->set_deadline(std::chrono::steady_clock::now()+5s);
  std::promise<void> entered;auto ready=entered.get_future();
  auto reader=std::async(std::launch::async,[&]{
    std::array<std::uint8_t,1> b{};entered.set_value();
    return q.client->read_exact(b);
  });
  ready.get();cancel->request();cancel->request();
  if(reader.wait_for(1s)!=std::future_status::ready||reader.get()!=IoStatus::error)return 14;
  std::array<std::uint8_t,1> b{};std::size_t n=99;
  if(q.client->try_read(b,n)!=IoStatus::error||n||
     q.client->try_write(b,n)!=IoStatus::error||n||
     q.client->wait_io(true,false)!=IoStatus::error||
     q.client->write_exact(b)!=IoStatus::error)return 15;
  q.client.reset();cancel->request();
  return 0;
}
