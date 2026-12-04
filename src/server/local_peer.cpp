// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/peer_transfer.hpp>
#include <openssl/rand.h>
#include <openssl/crypto.h>
#include <condition_variable>
#include <mutex>
namespace rinfabric {
namespace {
using Clock=std::chrono::steady_clock;
using namespace std::chrono_literals;
enum class Phase {prepared,offered,stage,staged,done};
struct LocalTicket {
  std::mutex mutex;
  std::condition_variable cv;
  PeerToken token{};
  TcpDeadline expiry{},admitted{};
  std::uint64_t from=0,to=0,handle=0,offset=0,bytes=0,src_handle=0,src_offset=0;
  MemorySession* source=nullptr; // borrowed only while sender is blocked
  bool scoped_completed=false;
  Phase phase=Phase::prepared;
  MemoryStatus result=MemoryStatus::driver_error;
  std::vector<std::uint8_t> data;
  ~LocalTicket(){OPENSSL_cleanse(token.data(),token.size());}
  void finish(MemoryStatus status)noexcept{source=nullptr;result=status;phase=Phase::done;cv.notify_all();}
};
}
class LocalPeerGroup {
public:
  std::mutex mutex;
  std::array<std::uint16_t,65> ports{};
  std::array<std::shared_ptr<LocalTicket>,65> tickets{};
  std::uint64_t members=0,claimed=0;
};
namespace {
class LocalPeer final:public PeerTransfer {
  std::shared_ptr<LocalPeerGroup> group_;
  std::uint64_t id_;
  std::shared_ptr<LocalTicket> pending_;
  PeerLinkTable samples_{};
  void remove(const std::shared_ptr<LocalTicket>& p)noexcept{
    std::lock_guard lock(group_->mutex);
    if(group_->tickets[id_]==p)group_->tickets[id_].reset();
  }
public:
  LocalPeer(std::shared_ptr<LocalPeerGroup> g,std::uint64_t id):group_(std::move(g)),id_(id){}
  ~LocalPeer()override{
    cancel();
    std::lock_guard lock(group_->mutex);group_->claimed&=~peer_bit(id_);
  }
  PeerDirectory directory()const noexcept override{return {id_,group_->members&~peer_bit(id_)};}
  std::uint64_t local_members()const noexcept override{return group_->members;}
  PeerLinkTable link_samples()const noexcept override{return samples_;}
  bool pending()noexcept override{
    if(pending_&&Clock::now()>=pending_->expiry)cancel();
    return bool(pending_);
  }
  void cancel()noexcept override{
    if(!pending_)return;
    auto p=std::move(pending_);
    {std::lock_guard lock(p->mutex);if(p->phase!=Phase::done)p->finish(MemoryStatus::driver_error);}
    remove(p);
  }
  MemoryStatus prepare(MemorySession& session,std::uint64_t h,std::uint64_t o,std::uint64_t n,PeerTicket& out,std::uint64_t source,bool reuse,bool /*source_ipc*/,bool /*source_rdma*/,bool /*source_rdma_reuse*/,bool /*source_gdr*/,bool /*source_gdr_reuse*/,bool /*source_gdr_aead*/,bool /*source_rdma_fragments*/)override{
    if(reuse||!(directory().allowed&peer_bit(source))||!n||n>peer_transfer_limit||!session.valid_transfer_range(h,o,n))return MemoryStatus::invalid;
    if(pending())return MemoryStatus::limit;
    auto p=std::make_shared<LocalTicket>();
    if(RAND_bytes(p->token.data(),static_cast<int>(p->token.size()))!=1)return MemoryStatus::driver_error;
    p->expiry=Clock::now()+15s;p->from=source;p->to=id_;p->handle=h;p->offset=o;p->bytes=n;
    {std::lock_guard lock(group_->mutex);if(group_->tickets[id_])return MemoryStatus::limit;group_->tickets[id_]=p;}
    out={group_->ports[id_],p->token};pending_=std::move(p);return MemoryStatus::ok;
  }
  MemoryStatus receive(MemorySession& session)override{return receive_with_progress(session,{});}
  MemoryStatus receive_with_progress(MemorySession& session,const ReceiveWaitHook& progress)override{
    if(!pending())return MemoryStatus::invalid;
    auto p=std::move(pending_);
    // Keep published until a sender claims it. Only the designated
    // sender can transition prepared -> offered, exactly once.
    std::unique_lock lock(p->mutex);
    auto finish=[&](MemoryStatus status){
      p->finish(status);lock.unlock();remove(p);return status;
    };
    if(progress){
      while(p->phase==Phase::prepared){
        if(Clock::now()>=p->expiry)return finish(MemoryStatus::driver_error);
        // No borrowed source exists at entry. A sender may offer while
        // unlocked, but only this owner can begin the native copy.
        lock.unlock();
        bool ok=false;try{ok=progress(p->handle);}catch(...){}
        lock.lock();
        if(!ok)return finish(MemoryStatus::driver_error);
      }
    }else if(!p->cv.wait_until(lock,p->expiry,[&]{return p->phase!=Phase::prepared;}))return finish(MemoryStatus::driver_error);
    if(p->phase!=Phase::offered||!p->source)return finish(MemoryStatus::driver_error);
    p->admitted=Clock::now();
    try{
      // The sender cannot time out or destroy its session during this
      // call: it needs this same mutex before returning.
      auto status=session.copy_peer_from(*p->source,p->handle,p->offset,p->src_handle,p->src_offset,p->bytes,&p->scoped_completed);
      if(status!=MemoryStatus::unavailable)return finish(status==MemoryStatus::ok?status:MemoryStatus::driver_error);
      // Definite pre-submission unsupported: bounded fallback on the
      // respective context owners, not across the control sockets.
      p->phase=Phase::stage;p->cv.notify_all();
      if(!p->cv.wait_until(lock,p->expiry,[&]{return p->phase!=Phase::stage;}))return finish(MemoryStatus::driver_error);
      if(p->phase!=Phase::staged||p->data.size()!=p->bytes)return finish(MemoryStatus::driver_error);
      status=session.peer_upload(p->handle,p->offset,p->data);
      return finish(status==MemoryStatus::ok?status:MemoryStatus::driver_error);
    }catch(...){session.mark_peer_uncertain();return finish(MemoryStatus::driver_error);}
  }
  MemoryStatus send(MemorySession& session,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket,std::uint64_t destination,bool reuse)override{return send_with_progress(session,h,o,n,ticket,destination,reuse,{});}
  MemoryStatus send_with_progress(MemorySession& session,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket,std::uint64_t destination,bool reuse,const ReceiveWaitHook& progress)override{
    if(reuse||pending()||!(directory().allowed&peer_bit(destination))||ticket.port!=group_->ports[destination]||
       !n||n>peer_transfer_limit||!session.valid_transfer_range(h,o,n))return MemoryStatus::invalid;
    std::shared_ptr<LocalTicket> p;
    {std::lock_guard lock(group_->mutex);p=group_->tickets[destination];}
    if(!p)return MemoryStatus::invalid;
    // Fence source before publishing its borrowed context/address.
    if(session.prepare_peer_source(h)!=MemoryStatus::ok)return MemoryStatus::driver_error;
    std::unique_lock lock(p->mutex);
    if(p->phase!=Phase::prepared||Clock::now()>=p->expiry||p->from!=id_||p->to!=destination||p->bytes!=n||
       CRYPTO_memcmp(p->token.data(),ticket.token.data(),ticket.token.size())!=0)return MemoryStatus::invalid;
    auto start=Clock::now();
    p->source=&session;p->src_handle=h;p->src_offset=o;p->phase=Phase::offered;p->cv.notify_all();
    bool side_failed=false;
    try{
      // wait_until reacquires the lock. A submitted native call holds
      // that lock to completion even beyond the deadline; no UAF.
      if(!p->cv.wait_until(lock,p->expiry,[&]{return p->phase!=Phase::offered;}))p->finish(MemoryStatus::driver_error);
      if(p->phase==Phase::stage){
        p->data.resize(static_cast<std::size_t>(n));
        auto status=session.peer_download(h,o,p->data);
        if(status!=MemoryStatus::ok)p->finish(MemoryStatus::driver_error);
        else{
          // Source DMA is positively complete, even on the legacy path.
          p->scoped_completed=true;
          // No further source access is allowed after publishing staged
          // bytes. Only now may its owner run disjoint fixed work.
          p->source=nullptr;
          p->phase=Phase::staged;p->cv.notify_all();
          if(progress){
            while(p->phase==Phase::staged){
              if(Clock::now()>=p->expiry){p->finish(MemoryStatus::driver_error);break;}
              lock.unlock();
              bool ok=false;try{ok=progress(h);}catch(...){}
              lock.lock();
              if(!ok){
                side_failed=true;
                // Receiver may have published successfully while unlocked.
                // Never overwrite its terminal result; sender fails closed.
                if(p->phase!=Phase::done)p->finish(MemoryStatus::driver_error);
                break;
              }
            }
          }else if(!p->cv.wait_until(lock,p->expiry,[&]{return p->phase==Phase::done;}))p->finish(MemoryStatus::driver_error);
        }
      }
    }catch(...){p->finish(MemoryStatus::driver_error);}
    const auto result=side_failed?MemoryStatus::driver_error:p->result;
    const auto admitted=p->admitted;
    const bool scoped=p->scoped_completed;
    lock.unlock();
    if(result!=MemoryStatus::ok){session.mark_peer_uncertain();return MemoryStatus::driver_error;}
    if(!scoped&&session.synchronize_context()!=MemoryStatus::ok){session.mark_peer_uncertain();return MemoryStatus::driver_error;}
    auto& sample=samples_[destination-1];
    if(sample.samples>=1024){sample.samples/=2;sample.bytes/=2;sample.admission_ns/=2;sample.payload_ns/=2;}
    auto ns=[](auto elapsed){return static_cast<std::uint64_t>(std::max<std::int64_t>(1,std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()));};
    ++sample.samples;sample.bytes+=n;sample.admission_ns+=ns(admitted-start);
    sample.payload_ns+=ns(Clock::now()-admitted);
    return MemoryStatus::ok;
  }
};
}
std::shared_ptr<LocalPeerGroup> make_local_peer_group(std::span<const std::uint16_t> ports,std::uint64_t first_id){
  if(ports.size()<2||ports.size()>64||!peer_bit(first_id)||ports.size()>65-first_id)return {};
  auto group=std::make_shared<LocalPeerGroup>();
  for(std::size_t i=0;i<ports.size();++i){
    if(!ports[i]||std::find(ports.begin(),ports.begin()+i,ports[i])!=ports.begin()+i)return {};
    group->ports[first_id+i]=ports[i];group->members|=peer_bit(first_id+i);
  }
  return group;
}
std::unique_ptr<PeerTransfer> make_local_peer(std::shared_ptr<LocalPeerGroup> group,std::uint64_t id){
  if(!group||!(group->members&peer_bit(id)))return {};
  std::lock_guard lock(group->mutex);
  if(group->claimed&peer_bit(id))return {};
  auto peer=std::make_unique<LocalPeer>(group,id);group->claimed|=peer_bit(id);return peer;
}

namespace {
// One receive reservation across both transports. Local peers never
// traverse the data socket, even when both endpoints negotiate reuse.
class HybridPeer final:public PeerTransfer {
  std::unique_ptr<PeerTransfer> local_,external_;
  PeerTransfer* prepared_=nullptr;
  PeerTransfer* route(std::uint64_t id)const noexcept{
    auto bit=peer_bit(id);
    if(local_->directory().allowed&bit)return local_.get();
    if(external_->directory().allowed&bit)return external_.get();
    return nullptr;
  }
public:
  HybridPeer(std::unique_ptr<PeerTransfer> a,std::unique_ptr<PeerTransfer> b):local_(std::move(a)),external_(std::move(b)){}
  PeerDirectory directory()const noexcept override{
    auto a=local_->directory();a.allowed|=external_->directory().allowed;return a;
  }
  std::uint64_t local_members()const noexcept override{return local_->local_members();}
  PeerTransportStats stats()const noexcept override{return external_->stats();}
  PeerIpcStats ipc_stats()const noexcept override{return external_->ipc_stats();}
  PeerRouteStats route_stats(std::uint64_t id)const noexcept override{return external_->route_stats(id);}
  MemoryStatus reclaim_direct(bool force)override{return external_->reclaim_direct(force);}
  MemoryStatus probe_channel(std::uint64_t id,bool outgoing)override{
    if(pending())return MemoryStatus::invalid;
    auto p=route(id);return p?p->probe_channel(id,outgoing):MemoryStatus::invalid;
  }
  MemoryStatus reset_channel(std::uint64_t id,bool outgoing)override{
    if(pending())return MemoryStatus::invalid;
    auto p=route(id);return p?p->reset_channel(id,outgoing):MemoryStatus::invalid;
  }
  PeerLinkTable link_samples()const noexcept override{
    auto result=external_->link_samples(),local=local_->link_samples();
    for(std::size_t i=0;i<result.size();++i)if(local_members()&peer_bit(i+1))result[i]=local[i];
    return result;
  }
  bool pending()noexcept override{
    if(prepared_&&!prepared_->pending())prepared_=nullptr;
    return prepared_!=nullptr;
  }
  void cancel()noexcept override{
    if(prepared_)prepared_->cancel();
    prepared_=nullptr;
  }
  MemoryStatus prepare(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,PeerTicket& ticket,std::uint64_t from,bool reuse,bool source_ipc,bool source_rdma,bool source_rdma_reuse,bool source_gdr,bool source_gdr_reuse,bool source_gdr_aead,bool source_rdma_fragments)override{
    if(pending())return MemoryStatus::limit;
    auto p=route(from);if(!p)return MemoryStatus::invalid;
    auto result=p->prepare(s,h,o,n,ticket,from,reuse&&p==external_.get(),source_ipc&&p==external_.get(),source_rdma&&p==external_.get(),source_rdma_reuse&&p==external_.get(),source_gdr&&p==external_.get(),source_gdr_reuse&&p==external_.get(),source_gdr_aead&&p==external_.get(),source_rdma_fragments&&p==external_.get());
    if(result==MemoryStatus::ok)prepared_=p;
    return result;
  }
  MemoryStatus receive(MemorySession& s)override{return receive_with_progress(s,{});}
  MemoryStatus receive_with_progress(MemorySession& s,const ReceiveWaitHook& hook)override{
    if(!pending())return MemoryStatus::invalid;
    auto p=prepared_;prepared_=nullptr;return p->receive_with_progress(s,hook);
  }
  MemoryStatus send(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket,std::uint64_t to,bool reuse)override{return send_with_progress(s,h,o,n,ticket,to,reuse,{});}
  MemoryStatus send_with_progress(MemorySession& s,std::uint64_t h,std::uint64_t o,std::uint64_t n,const PeerTicket& ticket,std::uint64_t to,bool reuse,const ReceiveWaitHook& hook)override{
    if(pending())return MemoryStatus::invalid;
    auto p=route(to);if(!p)return MemoryStatus::invalid;
    return p->send_with_progress(s,h,o,n,ticket,to,reuse&&p==external_.get(),hook);
  }
};
}
std::unique_ptr<PeerTransfer> make_hybrid_peer(std::unique_ptr<PeerTransfer> local,std::unique_ptr<PeerTransfer> external){
  if(!local||!external)return {};
  auto a=local->directory(),b=external->directory();
  if(!a.id||a.id!=b.id||!local->local_members()||(local->local_members()&b.allowed)||external->local_members())return {};
  return std::make_unique<HybridPeer>(std::move(local),std::move(external));
}
}
