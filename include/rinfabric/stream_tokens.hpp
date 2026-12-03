// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
namespace rinfabric {
// CUDA reserves 0 (implicit), 1 (legacy) and 2 (per-thread).
// Logical object tokens must never occupy this namespace.
inline constexpr std::uintptr_t first_object_token=3;
enum class StreamTokenKind { implicit, legacy, per_thread, explicit_object };
constexpr StreamTokenKind stream_token_kind(std::uintptr_t token) noexcept{
 switch(token){
 case 0:return StreamTokenKind::implicit;
 case 1:return StreamTokenKind::legacy;
 case 2:return StreamTokenKind::per_thread;
 default:return StreamTokenKind::explicit_object;
 }
}
}
