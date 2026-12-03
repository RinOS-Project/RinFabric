// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <cstddef>
#include <mutex>
#include <optional>
#include <utility>
namespace rinfabric {
// Reserve entire per-session budgets before admitting a connection.
// This bounds aggregate ledger capacity, not actual driver overhead.
class Admission {
public:
 class Lease {
   friend class Admission;
   Admission* owner_;std::uint64_t bytes_;std::size_t objects_;
   Lease(Admission* a,std::uint64_t b,std::size_t o):owner_(a),bytes_(b),objects_(o){}
 public:
   Lease(const Lease&)=delete;Lease& operator=(const Lease&)=delete;
   Lease(Lease&& x)noexcept:owner_(std::exchange(x.owner_,nullptr)),bytes_(x.bytes_),objects_(x.objects_){}
   Lease& operator=(Lease&&)=delete;
   ~Lease(){if(owner_)owner_->release(bytes_,objects_);}
 };
 Admission(std::size_t connections,std::uint64_t bytes,std::size_t objects):max_connections_(connections),max_bytes_(bytes),max_objects_(objects){}
 std::optional<Lease> acquire(std::uint64_t bytes,std::size_t objects){
   std::lock_guard lock(mutex_);
   if(!bytes||!objects||connections_>=max_connections_||bytes>max_bytes_-bytes_||objects>max_objects_-objects_)return {};
   ++connections_;bytes_+=bytes;objects_+=objects;
   return Lease(this,bytes,objects);
 }
private:
 void release(std::uint64_t bytes,std::size_t objects)noexcept{
   std::lock_guard lock(mutex_);--connections_;bytes_-=bytes;objects_-=objects;
 }
 std::mutex mutex_;
 const std::size_t max_connections_;
 const std::uint64_t max_bytes_;
 const std::size_t max_objects_;
 std::size_t connections_=0;std::uint64_t bytes_=0;std::size_t objects_=0;
};
}
