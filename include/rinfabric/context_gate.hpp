// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <mutex>
#include <shared_mutex>
namespace rinfabric {
// Lock order: process gate, then context lock. Exclusive operations never
// acquire the context lock: they already exclude all shared operations.
class ContextGate {
 std::shared_mutex gate_;
public:
 using Exclusive=std::unique_lock<std::shared_mutex>;
 using Shared=std::shared_lock<std::shared_mutex>;
 [[nodiscard]] Exclusive exclusive(){return Exclusive(gate_);}
 [[nodiscard]] Shared shared(){return Shared(gate_);}
 [[nodiscard]] Shared try_shared(){return Shared(gate_,std::try_to_lock);}
};
// Acquire two distinct context mutexes without order inversion; a same-context
// operation acquires the mutex only once. Caller pins both contexts with the gate.
class ContextPairLock {
 std::unique_lock<std::mutex> first_,second_;
public:
 ContextPairLock(std::mutex& a,std::mutex& b):first_(a,std::defer_lock){
   if(&a==&b)first_.lock();
   else{second_=std::unique_lock<std::mutex>(b,std::defer_lock);std::lock(first_,second_);}
 }
 ContextPairLock(const ContextPairLock&)=delete;
 ContextPairLock& operator=(const ContextPairLock&)=delete;
};
}
