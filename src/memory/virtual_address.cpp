// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/virtual_address.hpp>
#include <limits>
namespace rinfabric {
bool VirtualAddressSpace::configure_reserved_range(std::uint64_t base,std::uint64_t bytes) noexcept{
  std::lock_guard lock(mutex_);
  if(configured_||issued_||!base||base%alignment||bytes%alignment||bytes<2*alignment||bytes>std::numeric_limits<std::uint64_t>::max()-base)return false;
  base_=next_=base;limit_=base+bytes;configured_=true;return true;
}
std::optional<std::uint64_t> VirtualAddressSpace::insert(std::uint64_t session,std::uint64_t handle,std::uint64_t size){
  std::lock_guard lock(mutex_);
  if(!session||!handle||!size||ranges_.size()>=max_live_||size>limit_-next_)return {};
  // Guard gap and monotonic allocation prevent stale tokens from aliasing new ones.
  const auto rounded=((size-1)/alignment+1)*alignment;
  if(rounded>limit_-next_||alignment>limit_-next_-rounded)return {};
  const auto base=next_;
  if(!ranges_.emplace(base,RemoteRange{session,handle,base,size,0}).second)return {};
  next_+=rounded+alignment;issued_=true;
  return base;
}
std::optional<RemoteRange> VirtualAddressSpace::resolve(std::uint64_t session,std::uint64_t address,std::uint64_t bytes) const{
  std::lock_guard lock(mutex_);
  auto i=ranges_.upper_bound(address);
  if(i==ranges_.begin())return {};
  --i;auto r=i->second;
  auto offset=address-r.base;
  if(r.session!=session||offset>=r.size||bytes>r.size-offset)return {};
  r.offset=offset;return r;
}
std::optional<RemoteRange> VirtualAddressSpace::allocation(std::uint64_t session,std::uint64_t base) const{
  std::lock_guard lock(mutex_);
  auto i=ranges_.find(base);
  if(i==ranges_.end()||i->second.session!=session)return {};
  return i->second;
}
bool VirtualAddressSpace::erase(std::uint64_t session,std::uint64_t base){
  std::lock_guard lock(mutex_);
  auto i=ranges_.find(base);if(i==ranges_.end()||i->second.session!=session)return false;
  ranges_.erase(i);return true;
}
void VirtualAddressSpace::invalidate(std::uint64_t session) noexcept{
  std::lock_guard lock(mutex_);
  for(auto i=ranges_.begin();i!=ranges_.end();)if(i->second.session==session)i=ranges_.erase(i);else ++i;
}
AddressClass VirtualAddressSpace::classify(std::uint64_t address) const noexcept{
  std::lock_guard lock(mutex_);
  if(address<base_||address>=limit_)return AddressClass::outside;
  auto i=ranges_.upper_bound(address);
  if(i!=ranges_.begin()){--i;if(address-i->first<i->second.size)return AddressClass::live;}
  return AddressClass::reserved_invalid;
}
}
