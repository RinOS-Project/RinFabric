// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <array>
#include <cstdint>
namespace rinfabric {
// This complete source, not a function name or an untrusted argument
// annotation, is the first server-owned bounded kernel profile.
// Server-owned kernel. BF16 uses integer conversion so it does not
// require native BF16 instructions or an Ampere-class device.
// The FP32 accumulator is written only by init/add, rounded once by finish.
inline constexpr char bounded_narrow_reduce_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_narrow_reduce(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 mode
){
 .reg .pred %p<6>;
 .reg .b16 %h;
 .reg .b32 %r<16>;
 .reg .b64 %rd<9>;
 .reg .f32 %f<3>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 ld.param.u32 %r6,[mode];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p0,%r5,%r1;
 @%p0 bra DONE;
 setp.ge.u32 %p1,%r6,3;
 @%p1 sub.u32 %r6,%r6,3;
 mul.wide.u32 %rd3,%r5,2;
 mul.wide.u32 %rd4,%r5,4;
 setp.eq.u32 %p2,%r6,2;
 @%p2 bra FINISH;
 add.u64 %rd5,%rd1,%rd4;
 add.u64 %rd6,%rd2,%rd3;
 ld.global.b16 %h,[%rd6];
 @%p1 bra LOAD_BF;
 cvt.f32.f16 %f0,%h;
 bra LOADED;
LOAD_BF:
 cvt.u32.u16 %r7,%h;
 shl.b32 %r7,%r7,16;
 mov.b32 %f0,%r7;
LOADED:
 setp.eq.u32 %p3,%r6,0;
 @%p3 bra STORE;
 ld.global.f32 %f1,[%rd5];
 add.rn.f32 %f0,%f1,%f0;
STORE:
 st.global.f32 [%rd5],%f0;
 bra DONE;
FINISH:
 add.u64 %rd5,%rd1,%rd3;
 add.u64 %rd6,%rd2,%rd4;
 ld.global.f32 %f0,[%rd6];
 @%p1 bra STORE_BF;
 cvt.rn.f16.f32 %h,%f0;
 bra STORE_16;
STORE_BF:
 mov.b32 %r7,%f0;
 and.b32 %r8,%r7,0x7fffffff;
 setp.gt.u32 %p4,%r8,0x7f800000;
 shr.u32 %r9,%r7,16;
 @%p4 bra NAN_BF;
 and.b32 %r10,%r9,1;
 add.u32 %r7,%r7,0x7fff;
 add.u32 %r7,%r7,%r10;
 shr.u32 %r9,%r7,16;
 bra BF_DONE;
NAN_BF:
 or.b32 %r9,%r9,0x40;
BF_DONE:
 cvt.u16.u32 %h,%r9;
STORE_16:
 st.global.b16 [%rd5],%h;
DONE:
 ret;
}
)ptx";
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
// concatenate tokens across whitespace or comments. Restricted to
// ASCII source; extra declarations and unsupported syntax remain opaque.
enum class BoundedKernelProfile {opaque,add_f32,mul_f32,copy_f32,verified_elementwise,verified_signed_elementwise,verified_grid_stride,verified_signed_grid_stride};
namespace bounded_detail {
inline constexpr bool whitespace(char c)noexcept{
  return c==' '||c=='\t'||c=='\r'||c=='\n';
}
inline constexpr bool word(char c)noexcept{
  return (c>='a'&&c<='z')||(c>='A'&&c<='Z')||(c>='0'&&c<='9')||
    c=='_'||c==36||c=='%'||c=='.';
}
inline constexpr bool source_ascii(std::string_view s)noexcept{
  for(unsigned char c:s)if(!whitespace(static_cast<char>(c))&&(c<32||c>126))return false;
  return true;
}
inline constexpr std::string_view token(std::string_view& s)noexcept{
  // Comments are token separators, never removed by concatenation.
  // Malformed comments yield a nonempty invalid token so that an
  // unterminated suffix cannot masquerade as end of source.
  auto invalid=[&](){auto t=s.substr(0,1);s.remove_prefix(1);return t;};
  for(;;){
    while(!s.empty()&&whitespace(s.front()))s.remove_prefix(1);
    if(s.starts_with("//")){
      auto end=s.find_first_of("\r\n",2);
      if(end==std::string_view::npos){s={};return {};}
      if(s[end]=='\r'&&(end+1==s.size()||s[end+1]!='\n'))return invalid();
      s.remove_prefix(end);continue;
    }
    if(s.starts_with("/*")){
      auto end=s.find("*/",2);
      if(end==std::string_view::npos||s.substr(2,end-2).find("/*")!=std::string_view::npos)return invalid();
      s.remove_prefix(end+2);continue;
    }
    break;
  }
  if(s.empty())return {};
  std::size_t n=1;
  if(word(s.front()))while(n<s.size()&&word(s[n]))++n;
  auto t=s.substr(0,n);s.remove_prefix(n);return t;
}
inline constexpr bool identifier(std::string_view name,bool reg)noexcept{
  if(reg){
    if(!name.starts_with("%rf_"))return false;
    name.remove_prefix(4);
  }else if(name.starts_with("rf_")){
    name.remove_prefix(3);
  }else return false;
  if(name.empty()||name.size()>48)return false;
  for(char c:name)if(!((c>='a'&&c<='z')||(c>='A'&&c<='Z')||c=='_'))return false;
  return true;
}
struct Symbol {
  std::string_view canonical,actual;
  bool family=false,reg=false;
};
inline constexpr bool same_tokens(std::string_view a,std::string_view b)noexcept{
  // Alpha-equivalence to a known complete program, not an arbitrary
  // instruction whitelist. Only declared symbols may vary.
  if(a.size()>8192||!source_ascii(a))return false;
  std::array<Symbol,9> symbols{{
    {"dst",{},false,false},{"src",{},false,false},{"count",{},false,false},
    {"%rd",{},true,true},{"%r",{},true,true},{"%f",{},true,true},
    {"%p",{},false,true},{"%v",{},false,true},{"DONE",{},false,false}
  }};
  for(;;){
    auto x=token(a),y=token(b);
    if(y.empty())return x.empty();
    bool handled=false;
    for(auto& symbol:symbols){
      auto suffix=std::string_view{};
      if(y!=symbol.canonical){
        if(!symbol.family||!y.starts_with(symbol.canonical))continue;
        suffix=y.substr(symbol.canonical.size());
        bool numeric=!suffix.empty();
        for(char c:suffix)numeric=numeric&&c>='0'&&c<='9';
        if(!numeric)continue;
      }
      if(x.size()<suffix.size()||!x.ends_with(suffix))return false;
      auto base=x.substr(0,x.size()-suffix.size());
      if(symbol.actual.empty()){
        if(!suffix.empty()||(base!=symbol.canonical&&!identifier(base,symbol.reg)))return false;
        // Preserve one-to-one declaration/reference binding. No renamed
        // symbol can alias another symbol or the immutable entry name.
        if(base=="rf_add_f32"||base=="rf_mul_f32"||base=="rf_copy_f32")return false;
        for(const auto& other:symbols){
          if(&other==&symbol)continue;
          if(base==other.canonical||(!other.actual.empty()&&base==other.actual))return false;
        }
        symbol.actual=base;
      }else if(base!=symbol.actual)return false;
      handled=true;break;
    }
    if(!handled&&x!=y)return false;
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
inline constexpr bool bounded_launch_domain(BoundedKernelProfile profile,std::uint64_t count,std::uint64_t threads)noexcept{
  if(profile==BoundedKernelProfile::opaque||!count||!threads||count>0xffffffffu||threads>(std::uint64_t{1}<<32))return false;
  const bool signed_domain=profile==BoundedKernelProfile::verified_signed_elementwise||
    profile==BoundedKernelProfile::verified_signed_grid_stride;
  const bool stride=profile==BoundedKernelProfile::verified_grid_stride||
    profile==BoundedKernelProfile::verified_signed_grid_stride;
  const std::uint64_t limit=signed_domain?0x7fffffffu:0xffffffffu;
  if(count>limit||threads>limit+1)return false;
  // The last valid element may still execute the increment before
  // testing the loop condition. Prove the addition itself cannot wrap.
  return !stride||(threads<=limit&&count-1<=limit-threads);
}
inline constexpr bool is_bounded_add_f32_module(std::string_view text)noexcept{
  return bounded_kernel_profile(text)==BoundedKernelProfile::add_f32;
}
}
