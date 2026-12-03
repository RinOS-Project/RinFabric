// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/virtual_address.hpp>
#include <memory>
namespace rinfabric {
// Owns an unmapped native CUDA VMM address reservation, not physical memory.
// Experimental: reserve before issuing remote tokens. Lifetime must exceed registry use.
// No claim of collision freedom across unsupported CUDA/host address namespaces.
class NativeVaReservation {
public:
 struct Impl;
 ~NativeVaReservation();
 NativeVaReservation(const NativeVaReservation&)=delete;
 NativeVaReservation& operator=(const NativeVaReservation&)=delete;
 static std::unique_ptr<NativeVaReservation> reserve(std::uint64_t bytes);
 std::uint64_t base() const noexcept;
 std::uint64_t bytes() const noexcept;
 bool configure(VirtualAddressSpace&) const noexcept;
private:
 explicit NativeVaReservation(std::unique_ptr<Impl>);
 std::unique_ptr<Impl> impl_;
};
}
