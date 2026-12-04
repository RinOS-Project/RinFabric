// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
namespace rinfabric {
// This complete source, not a function name or an untrusted argument
// annotation, is the first server-owned bounded kernel profile.
inline constexpr char bounded_add_f32_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_add_f32(
 .param .u64 dst, .param .u64 src, .param .u32 count
){
 .reg .pred %p;
 .reg .b32 %r<6>;
 .reg .b64 %rd<6>;
 .reg .f32 %f<4>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p,%r5,%r1;
 @%p bra DONE;
 mul.wide.u32 %rd3,%r5,4;
 add.u64 %rd4,%rd1,%rd3;
 add.u64 %rd5,%rd2,%rd3;
 ld.global.f32 %f1,[%rd4];
 ld.global.f32 %f2,[%rd5];
 add.rn.f32 %f3,%f1,%f2;
 st.global.f32 [%rd4],%f3;
DONE:
 ret;
}
)ptx";
inline constexpr bool is_bounded_add_f32_module(std::string_view text)noexcept{
  return text==std::string_view(bounded_add_f32_ptx);
}
}
