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
inline constexpr char bounded_mul_f32_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_mul_f32(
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
 mul.rn.f32 %f3,%f1,%f2;
 st.global.f32 [%rd4],%f3;
DONE:
 ret;
}
)ptx";
inline constexpr char bounded_copy_f32_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_copy_f32(
 .param .u64 dst, .param .u64 src, .param .u32 count
){
 .reg .pred %p;
 .reg .b32 %r<6>;
 .reg .b64 %rd<6>;
 .reg .b32 %v;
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
 ld.global.b32 %v,[%rd5];
 st.global.b32 [%rd4],%v;
DONE:
 ret;
}
)ptx";
// Match the complete token stream, never strip arbitrary characters or
// concatenate tokens across whitespace. Restricted to ASCII spelling;
// comments, extra declarations and unsupported syntax remain opaque.
enum class BoundedKernelProfile {opaque,add_f32,mul_f32,copy_f32};
namespace bounded_detail {
inline constexpr bool whitespace(char c)noexcept{
  return c==' '||c=='\t'||c=='\r'||c=='\n';
}
inline constexpr bool word(char c)noexcept{
  return (c>='a'&&c<='z')||(c>='A'&&c<='Z')||(c>='0'&&c<='9')||
    c=='_'||c=='
}
||c=='%'||c=='.';
}
inline constexpr std::string_view token(std::string_view& s)noexcept{
  while(!s.empty()&&whitespace(s.front()))s.remove_prefix(1);
  if(s.empty())return {};
  std::size_t n=1;
  if(word(s.front()))while(n<s.size()&&word(s[n]))++n;
  auto t=s.substr(0,n);s.remove_prefix(n);return t;
}
inline constexpr bool same_tokens(std::string_view a,std::string_view b)noexcept{
  // Bounded matching work, independently of the general PTX upload limit.
  if(a.size()>8192)return false;
  for(;;){
    auto x=token(a),y=token(b);
    if(x!=y)return false;
    if(x.empty())return true;
  }
}
}
inline constexpr BoundedKernelProfile bounded_kernel_profile(std::string_view text)noexcept{
  if(bounded_detail::same_tokens(text,bounded_add_f32_ptx))return BoundedKernelProfile::add_f32;
  if(bounded_detail::same_tokens(text,bounded_mul_f32_ptx))return BoundedKernelProfile::mul_f32;
  if(bounded_detail::same_tokens(text,bounded_copy_f32_ptx))return BoundedKernelProfile::copy_f32;
  return BoundedKernelProfile::opaque;
}
inline constexpr std::string_view bounded_kernel_entry(BoundedKernelProfile profile)noexcept{
  switch(profile){
    case BoundedKernelProfile::add_f32:return "rf_add_f32";
    case BoundedKernelProfile::mul_f32:return "rf_mul_f32";
    case BoundedKernelProfile::copy_f32:return "rf_copy_f32";
    default:return {};
  }
}
inline constexpr bool is_bounded_add_f32_module(std::string_view text)noexcept{
  return bounded_kernel_profile(text)==BoundedKernelProfile::add_f32;
}
}
