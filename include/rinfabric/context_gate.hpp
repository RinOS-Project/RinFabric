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
};
}
