// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory.hpp>
#include <limits>
#include <utility>
namespace rinfabric {
MemorySession::MemorySession(std::unique_ptr<MemoryBackend> b,std::uint64_t bytes,std::size_t objects):backend_(std::move(b)),ledger_(bytes,objects){}
MemorySession::~MemorySession(){
  if(backend_){
    if(!sync_.empty())backend_->synchronize_context();
    for(auto& [id,o]:sync_)backend_->destroy_sync(o.kind,o.native);
    for(auto& [id,a]:allocations_)backend_->free(a.address);
  }
}
AllocationResult MemorySession::allocate(std::uint64_t n){
  if(!backend_)return {MemoryStatus::unavailable};
  if(!n||n>std::numeric_limits<std::size_t>::max())return {MemoryStatus::invalid};
  auto id=ledger_.reserve(n);if(!id)return {MemoryStatus::limit};
  try {allocations_.emplace(*id,Allocation{0,n});}
  catch(...){ledger_.release(*id);throw;}
  auto& a=allocations_.at(*id);
  auto status=backend_->allocate(static_cast<std::size_t>(n),a.address);
  if(status!=MemoryStatus::ok){
    if(a.address)backend_->free(a.address);
    allocations_.erase(*id);ledger_.release(*id);return {status};
  }
  return {MemoryStatus::ok,*id};
}
MemoryStatus MemorySession::free(std::uint64_t id){
  auto i=allocations_.find(id);if(i==allocations_.end())return MemoryStatus::invalid;
  auto status=backend_->free(i->second.address);
  if(status==MemoryStatus::ok){allocations_.erase(i);ledger_.release(id);}
  return status;
}
std::optional<DeviceAddress> MemorySession::resolve(std::uint64_t id,std::uint64_t offset,std::uint64_t n) const{
  auto i=allocations_.find(id);
  if(i==allocations_.end()||offset>i->second.bytes||n>i->second.bytes-offset||offset>std::numeric_limits<DeviceAddress>::max()-i->second.address)return {};
  auto start=i->second.address+offset;
  if(n && n-1>std::numeric_limits<DeviceAddress>::max()-start)return {};
  return start;
}
MemoryStatus MemorySession::upload(std::uint64_t id,std::uint64_t offset,std::span<const std::uint8_t> b){
  auto p=resolve(id,offset,b.size());if(!p)return MemoryStatus::invalid;
  return b.empty()?MemoryStatus::ok:backend_->upload(*p,b);
}
MemoryStatus MemorySession::download(std::uint64_t id,std::uint64_t offset,std::span<std::uint8_t> b){
  auto p=resolve(id,offset,b.size());if(!p)return MemoryStatus::invalid;
  return b.empty()?MemoryStatus::ok:backend_->download(*p,b);
}
MemoryStatus MemorySession::copy(std::uint64_t dst,std::uint64_t d,std::uint64_t src,std::uint64_t s,std::uint64_t n){
  auto a=resolve(dst,d,n),b=resolve(src,s,n);
  if(!a||!b||n>std::numeric_limits<std::size_t>::max())return MemoryStatus::invalid;
  if(!n||*a==*b)return MemoryStatus::ok;
  if((*a>*b?*a-*b:*b-*a)<n)return MemoryStatus::invalid;
  return backend_->copy(*a,*b,static_cast<std::size_t>(n));
}
AllocationResult MemorySession::create_sync(SyncKind kind){
  if(!backend_)return {MemoryStatus::unavailable};
  auto id=ledger_.reserve_object();if(!id)return {MemoryStatus::limit};
  try{sync_.emplace(*id,SyncObject{kind,0});}catch(...){ledger_.release(*id);throw;}
  auto& object=sync_.at(*id);
  auto status=backend_->create_sync(kind,object.native);
  if(status!=MemoryStatus::ok||!object.native){
    if(object.native)backend_->destroy_sync(kind,object.native);
    sync_.erase(*id);ledger_.release(*id);
    return {status==MemoryStatus::ok?MemoryStatus::driver_error:status};
  }
  return {MemoryStatus::ok,*id};
}
std::optional<NativeObject> MemorySession::sync_object(SyncKind kind,std::uint64_t id) const{
  auto i=sync_.find(id);if(i==sync_.end()||i->second.kind!=kind)return {};
  return i->second.native;
}
MemoryStatus MemorySession::destroy_sync(SyncKind kind,std::uint64_t id){
  auto object=sync_object(kind,id);if(!object)return MemoryStatus::invalid;
  auto status=backend_->destroy_sync(kind,*object);
  if(status==MemoryStatus::ok){sync_.erase(id);ledger_.release(id);}
  return status;
}
MemoryStatus MemorySession::synchronize(SyncKind kind,std::uint64_t id){
  auto object=sync_object(kind,id);return object?backend_->synchronize(kind,*object):MemoryStatus::invalid;
}
MemoryStatus MemorySession::record(std::uint64_t e,std::uint64_t s){
  auto event=sync_object(SyncKind::event,e),stream=sync_object(SyncKind::stream,s);
  return event&&stream?backend_->record(*event,*stream):MemoryStatus::invalid;
}
MemoryStatus MemorySession::wait_event(std::uint64_t s,std::uint64_t e){
  auto stream=sync_object(SyncKind::stream,s),event=sync_object(SyncKind::event,e);
  return stream&&event?backend_->wait_event(*stream,*event):MemoryStatus::invalid;
}
MemoryStatus MemorySession::synchronize_context(){return backend_?backend_->synchronize_context():MemoryStatus::unavailable;}
}
