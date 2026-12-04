// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/rdma.hpp>
#ifdef RINFABRIC_HAVE_RDMA_CORE
#include <rdma/rdma_cma.h>
#include <infiniband/verbs.h>
#include <arpa/inet.h>
#include <poll.h>
#include <fcntl.h>
#include <cerrno>
#include <thread>
#include <algorithm>
#include <atomic>
#include <string>
#include <vector>
#include <dlfcn.h>
#include <openssl/crypto.h>
namespace rinfabric {
namespace {
using Clock=std::chrono::steady_clock;
using namespace std::chrono_literals;
std::atomic<unsigned> records{0};
std::atomic<bool> cleanup_failed{false};
constexpr unsigned record_limit=16;
using RegisterDmaBuf=ibv_mr*(*)(ibv_pd*,std::uint64_t,std::size_t,std::uint64_t,int,int);
RegisterDmaBuf register_dmabuf(){return reinterpret_cast<RegisterDmaBuf>(dlsym(RTLD_DEFAULT,"ibv_reg_dmabuf_mr"));}
bool acquire(){
  if(cleanup_failed.load())return false;
  auto n=records.load();
  while(n<record_limit){if(records.compare_exchange_weak(n,n+1))return true;}
  return false;
}
bool address(std::string_view ip,std::uint16_t port,sockaddr_in& out){
  out={};out.sin_family=AF_INET;out.sin_port=htons(port);
  if(ip.empty()||ip.size()>15||ip.find('\0')!=std::string_view::npos)return false;
  const std::string text(ip);
  if(inet_pton(AF_INET,text.c_str(),&out.sin_addr)!=1)return false;
  auto value=ntohl(out.sin_addr.s_addr);
  return value&&value!=0xffffffffu&&(value>>28)!=14;
}
int milliseconds(TcpDeadline d){
  auto now=Clock::now();if(now>=d)return 0;
  return static_cast<int>(std::clamp<std::int64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(d-now).count()+1,1,1000));
}
bool advance(const RdmaRecord::WaitProgress& progress)noexcept{
  try{return !progress||progress();}catch(...){return false;}
}
bool event(rdma_event_channel* channel,rdma_cm_event_type expected,rdma_cm_id* target,TcpDeadline deadline,rdma_cm_id** child=nullptr,const GdrRegion* direct=nullptr,const RdmaRecord::WaitProgress& progress={}){
  while(auto ms=milliseconds(deadline)){
    pollfd p{channel->fd,POLLIN,0};auto rc=::poll(&p,1,progress?std::min(ms,2):ms);
    if(rc<0&&errno==EINTR)continue;
    if(rc<0||(rc>0&&!(p.revents&POLLIN)))return false;
    if(!rc){if(Clock::now()<deadline&&!advance(progress))return false;continue;}
    rdma_cm_event* e=nullptr;
    if(rdma_get_cm_event(channel,&e)){
      if(errno==EINTR||errno==EAGAIN)continue;
      return false;
    }
    auto id=e->id;const auto type=e->event;
    bool good=!e->status&&type==expected&&(child?e->listen_id==target:id==target);
    if(good&&child&&direct){
      good=e->param.conn.private_data&&e->param.conn.private_data_len>=direct->token.size()&&
        CRYPTO_memcmp(e->param.conn.private_data,direct->token.data(),direct->token.size())==0;
    }
    rdma_ack_cm_event(e);
    if(type==RDMA_CM_EVENT_CONNECT_REQUEST){
      if(good&&child)*child=id;
      else{rdma_reject(id,nullptr,0);rdma_destroy_id(id);}
    }
    return good;
  }
  return false;
}
}
struct RdmaRecord::Impl {
  rdma_event_channel* channel=nullptr;
  rdma_cm_id* listener=nullptr;
  rdma_cm_id* id=nullptr;
  ibv_mr* mr=nullptr;
  std::unique_ptr<std::vector<std::uint8_t>> data;
  bool charged=false,ready=false,used=false,receiving=false,persistent=false,completed=false;
  std::size_t length=0,posted=0;
  bool fragmented=false;
  GdrRegion* direct=nullptr;
  RdmaFragments layout()const noexcept{return {length>rdma_tag_bytes?length-rdma_tag_bytes:0};}
  std::size_t count()const noexcept{return fragmented?layout().count():1;}
  std::size_t offset(std::size_t i)const noexcept{return fragmented?layout().wire_offset(i):0;}
  std::size_t size(std::size_t i)const noexcept{return fragmented?layout().wire_size(i):length;}
  std::uint64_t iova()const noexcept{return direct?direct->address:reinterpret_cast<std::uintptr_t>(data->data());}
  ~Impl(){
    if(id&&id->qp)rdma_destroy_qp(id);
    if(mr&&ibv_dereg_mr(mr)!=0){
      // Never free a still-registered buffer on unconfirmed deregistration.
      cleanup_failed.store(true);(void)data.release();charged=false;
      if(direct)direct->uncertain=true;
      // Keep the CM/PD alive with the uncertain MR; do not recycle it.
      return;
    }
    if(id)rdma_destroy_id(id);
    if(listener)rdma_destroy_id(listener);
    if(channel)rdma_destroy_event_channel(channel);
    if(charged)records.fetch_sub(1);
  }
  bool init(std::size_t n,bool persist,GdrRegion* region,bool fragments){
    if(fragments&&(region||n<=rdma_fragment_bytes+rdma_tag_bytes||n>rdma_payload_limit+rdma_tag_bytes))return false;
    if(region){if(!n||n>rdma_payload_limit+rdma_tag_bytes||n>region->capacity||!region->address||region->fd<0||region->uncertain||!register_dmabuf())return false;}
    else if(n<=rdma_tag_bytes||n>rdma_payload_limit+rdma_tag_bytes)return false;
    if(!acquire())return false;
    charged=true;persistent=persist;length=n;direct=region;fragmented=fragments;
    if(!direct)data=std::make_unique<std::vector<std::uint8_t>>(fragmented?(persist?rdma_fragment_capacity:layout().storage_size()):(persist?rdma_payload_limit+rdma_tag_bytes:n));
    channel=rdma_create_event_channel();
    if(!channel)return false;
    auto flags=fcntl(channel->fd,F_GETFL);
    return flags>=0&&fcntl(channel->fd,F_SETFL,flags|O_NONBLOCK)==0;
  }
  bool qp(bool receive){
    ibv_qp_init_attr attr{};attr.qp_type=IBV_QPT_RC;
    attr.cap.max_send_wr=fragmented?rdma_fragment_limit:1;attr.cap.max_recv_wr=fragmented?rdma_fragment_limit:1;attr.cap.max_send_sge=1;attr.cap.max_recv_sge=1;
    if(rdma_create_qp(id,nullptr,&attr))return false;
    receiving=receive;
    if(direct){auto reg=register_dmabuf();if(!reg)return false;
      mr=reg(id->pd,0,direct->capacity,direct->address,direct->fd,receive?IBV_ACCESS_LOCAL_WRITE:0);
    }else mr=ibv_reg_mr(id->pd,data->data(),data->size(),receive?IBV_ACCESS_LOCAL_WRITE:0);
    if(!mr)return false;
    return true;
  }
  bool arm(){
    if(receiving)for(std::size_t i=0;i<count();++i){
      ibv_sge sge{};sge.addr=iova()+offset(i);sge.length=static_cast<std::uint32_t>(size(i));sge.lkey=mr->lkey;
      ibv_recv_wr wr{},*bad=nullptr;wr.wr_id=i+1;wr.sg_list=&sge;wr.num_sge=1;
      if(ibv_post_recv(id->qp,&wr,&bad)){ready=false;return false;}
    }
    posted=0;used=false;completed=false;return true;
  }
  bool complete(bool recv,TcpDeadline deadline,std::size_t index=0,const WaitProgress& progress={}){
    while(Clock::now()<deadline){
      ibv_wc wc{};auto n=ibv_poll_cq(recv?id->recv_cq:id->send_cq,1,&wc);
      if(n<0)return false;
      if(n)return wc.status==IBV_WC_SUCCESS&&wc.wr_id==index+1&&
        (recv?(wc.opcode==IBV_WC_RECV&&wc.byte_len==size(index)):wc.opcode==IBV_WC_SEND);
      if(Clock::now()<deadline&&!advance(progress))return false;
      if(Clock::now()<deadline)std::this_thread::sleep_for(1ms);
    }
    return false;
  }
};
bool rdma_runtime_available()noexcept{
  if(cleanup_failed.load())return false;
  int n=0;auto devices=ibv_get_device_list(&n);
  if(!devices)return false;
  ibv_free_device_list(devices);return n>0;
}
bool gdr_runtime_available()noexcept{return rdma_runtime_available()&&register_dmabuf();}
RdmaRecord::RdmaRecord(std::unique_ptr<Impl> p):impl_(std::move(p)){}
RdmaRecord::~RdmaRecord()=default;
std::unique_ptr<RdmaRecord> RdmaRecord::listen(std::string_view ip,std::size_t n,bool persistent,GdrRegion* direct,bool fragmented){
  sockaddr_in addr{};if(!address(ip,0,addr))return {};
  auto p=std::make_unique<Impl>();
  if(!p->init(n,persistent,direct,fragmented)||rdma_create_id(p->channel,&p->listener,nullptr,RDMA_PS_TCP)||
     rdma_bind_addr(p->listener,reinterpret_cast<sockaddr*>(&addr))||!p->listener->verbs||
     rdma_listen(p->listener,1))return {};
  return std::unique_ptr<RdmaRecord>(new RdmaRecord(std::move(p)));
}
std::uint16_t RdmaRecord::port()const noexcept{return impl_->listener?ntohs(rdma_get_src_port(impl_->listener)):0;}
bool RdmaRecord::accept(TcpDeadline d){return accept(d,{});}
bool RdmaRecord::accept(TcpDeadline d,const WaitProgress& progress){
  auto& p=*impl_;
  if(!p.listener||p.id||!event(p.channel,RDMA_CM_EVENT_CONNECT_REQUEST,p.listener,d,&p.id,p.direct,progress)||!p.qp(true))return false;
  rdma_conn_param params{};params.rnr_retry_count=3;params.retry_count=3;
  p.ready=!rdma_accept(p.id,&params)&&event(p.channel,RDMA_CM_EVENT_ESTABLISHED,p.id,d,nullptr,nullptr,progress);
  return p.ready&&p.arm();
}
std::unique_ptr<RdmaRecord> RdmaRecord::connect(std::string_view local,std::string_view remote,std::uint16_t port,std::size_t n,TcpDeadline d,bool persistent,GdrRegion* direct,bool fragmented){
  return connect(local,remote,port,n,d,persistent,direct,fragmented,{});
}
std::unique_ptr<RdmaRecord> RdmaRecord::connect(std::string_view local,std::string_view remote,std::uint16_t port,std::size_t n,TcpDeadline d,bool persistent,GdrRegion* direct,bool fragmented,const WaitProgress& progress){
  sockaddr_in src{},dst{};if(!port||!address(local,0,src)||!address(remote,port,dst))return {};
  auto p=std::make_unique<Impl>();
  if(!p->init(n,persistent,direct,fragmented)||rdma_create_id(p->channel,&p->id,nullptr,RDMA_PS_TCP))return {};
  auto ms=milliseconds(d);
  if(!ms||rdma_resolve_addr(p->id,reinterpret_cast<sockaddr*>(&src),reinterpret_cast<sockaddr*>(&dst),ms)||
     !event(p->channel,RDMA_CM_EVENT_ADDR_RESOLVED,p->id,d,nullptr,nullptr,progress))return {};
  ms=milliseconds(d);
  if(!ms||rdma_resolve_route(p->id,ms)||!event(p->channel,RDMA_CM_EVENT_ROUTE_RESOLVED,p->id,d,nullptr,nullptr,progress)||!p->qp(false))return {};
  rdma_conn_param params{};params.retry_count=3;params.rnr_retry_count=3;
  if(direct){params.private_data=direct->token.data();params.private_data_len=static_cast<std::uint8_t>(direct->token.size());}
  if(rdma_connect(p->id,&params)||!event(p->channel,RDMA_CM_EVENT_ESTABLISHED,p->id,d,nullptr,nullptr,progress))return {};
  p->ready=true;if(!p->arm())return {};
  return std::unique_ptr<RdmaRecord>(new RdmaRecord(std::move(p)));
}
bool RdmaRecord::prepare_record(std::size_t n){
  auto& p=*impl_;
  if(!p.persistent||!p.ready||!p.used||!p.completed)return false;
  if(p.direct){if(p.direct->uncertain||!n||n>rdma_payload_limit+rdma_tag_bytes||n>p.direct->capacity)return false;}
  else if(p.fragmented){if(n<=rdma_fragment_bytes+rdma_tag_bytes||n>rdma_payload_limit+rdma_tag_bytes||RdmaFragments{n-rdma_tag_bytes}.storage_size()>p.data->size())return false;}
  else if(n<=rdma_tag_bytes||n>p.data->size())return false;
  p.length=n;return p.arm();
}
std::span<std::uint8_t> RdmaRecord::buffer()noexcept{return impl_->data&&!impl_->fragmented?std::span<std::uint8_t>(*impl_->data).first(impl_->length):std::span<std::uint8_t>{};}
bool RdmaRecord::fragmented()const noexcept{return impl_->fragmented;}
std::span<std::uint8_t> RdmaRecord::fragment_buffer(std::size_t index)noexcept{
  auto& p=*impl_;
  if(!p.fragmented||index>=p.count())return {};
  return std::span<std::uint8_t>(*p.data).subspan(p.offset(index),p.size(index));
}
bool RdmaRecord::post_fragment(std::size_t index,TcpDeadline d){
  auto& p=*impl_;
  if(!p.fragmented||!p.ready||p.receiving||p.completed||index!=p.posted||index>=p.count()||Clock::now()>=d)return false;
  p.used=true;
  ibv_sge sge{};sge.addr=p.iova()+p.offset(index);sge.length=static_cast<std::uint32_t>(p.size(index));sge.lkey=p.mr->lkey;
  ibv_send_wr wr{},*bad=nullptr;wr.wr_id=index+1;wr.sg_list=&sge;wr.num_sge=1;wr.opcode=IBV_WR_SEND;wr.send_flags=IBV_SEND_SIGNALED;
  if(ibv_post_send(p.id->qp,&wr,&bad)){p.ready=false;return false;}
  ++p.posted;return true;
}
bool RdmaRecord::finish_fragments(TcpDeadline d){return finish_fragments(d,{});}
bool RdmaRecord::finish_fragments(TcpDeadline d,const WaitProgress& progress){
  auto& p=*impl_;
  if(!p.fragmented||!p.ready||p.receiving||!p.used||p.completed||p.posted!=p.count())return false;
  for(std::size_t i=0;i<p.count();++i)if(!p.complete(false,d,i,progress)){p.ready=false;return false;}
  p.completed=true;return true;
}
bool RdmaRecord::send(TcpDeadline d){return send(d,{});}
bool RdmaRecord::send(TcpDeadline d,const WaitProgress& progress){
  auto& p=*impl_;if(p.fragmented||!p.ready||p.receiving||p.used||Clock::now()>=d)return false;p.used=true;
  ibv_sge sge{};sge.addr=p.iova();sge.length=static_cast<std::uint32_t>(p.length);sge.lkey=p.mr->lkey;
  ibv_send_wr wr{},*bad=nullptr;wr.wr_id=1;wr.sg_list=&sge;wr.num_sge=1;wr.opcode=IBV_WR_SEND;wr.send_flags=IBV_SEND_SIGNALED;
  p.completed=!ibv_post_send(p.id->qp,&wr,&bad)&&p.complete(false,d,0,progress);
  if(!p.completed)p.ready=false;
  return p.completed;
}
bool RdmaRecord::receive_fragment(std::size_t index,TcpDeadline d){return receive_fragment(index,d,{});}
bool RdmaRecord::receive_fragment(std::size_t index,TcpDeadline d,const WaitProgress& progress){
  auto& p=*impl_;
  if(!p.fragmented||!p.ready||!p.receiving||p.completed||index!=p.posted||index>=p.count())return false;
  p.used=true;
  if(!p.complete(true,d,index,progress)){p.ready=false;return false;}
  if(++p.posted==p.count())p.completed=true;
  return true;
}
bool RdmaRecord::receive(TcpDeadline d){return receive(d,{});}
bool RdmaRecord::receive(TcpDeadline d,const WaitProgress& progress){
  auto& p=*impl_;if(!p.ready||!p.receiving||p.used)return false;p.used=true;
  for(std::size_t i=0;i<p.count();++i)if(!p.complete(true,d,i,progress)){p.ready=false;return false;}
  p.completed=true;return true;
}
}
#else
namespace rinfabric {
struct RdmaRecord::Impl {};
RdmaRecord::RdmaRecord(std::unique_ptr<Impl> p):impl_(std::move(p)){}
RdmaRecord::~RdmaRecord()=default;
bool rdma_runtime_available()noexcept{return false;}
bool gdr_runtime_available()noexcept{return false;}
std::unique_ptr<RdmaRecord> RdmaRecord::listen(std::string_view,std::size_t,bool,GdrRegion*,bool){return {};}
std::unique_ptr<RdmaRecord> RdmaRecord::connect(std::string_view,std::string_view,std::uint16_t,std::size_t,TcpDeadline,bool,GdrRegion*,bool){return {};}
std::unique_ptr<RdmaRecord> RdmaRecord::connect(std::string_view,std::string_view,std::uint16_t,std::size_t,TcpDeadline,bool,GdrRegion*,bool,const WaitProgress&){return {};}
std::uint16_t RdmaRecord::port()const noexcept{return 0;}
bool RdmaRecord::accept(TcpDeadline){return false;}
bool RdmaRecord::accept(TcpDeadline,const WaitProgress&){return false;}
bool RdmaRecord::prepare_record(std::size_t){return false;}
std::span<std::uint8_t> RdmaRecord::buffer()noexcept{return {};}
bool RdmaRecord::fragmented()const noexcept{return false;}
std::span<std::uint8_t> RdmaRecord::fragment_buffer(std::size_t)noexcept{return {};}
bool RdmaRecord::post_fragment(std::size_t,TcpDeadline){return false;}
bool RdmaRecord::finish_fragments(TcpDeadline){return false;}
bool RdmaRecord::finish_fragments(TcpDeadline,const WaitProgress&){return false;}
bool RdmaRecord::receive_fragment(std::size_t,TcpDeadline){return false;}
bool RdmaRecord::receive_fragment(std::size_t,TcpDeadline,const WaitProgress&){return false;}
bool RdmaRecord::send(TcpDeadline){return false;}
bool RdmaRecord::send(TcpDeadline,const WaitProgress&){return false;}
bool RdmaRecord::receive(TcpDeadline){return false;}
bool RdmaRecord::receive(TcpDeadline,const WaitProgress&){return false;}
}
#endif
