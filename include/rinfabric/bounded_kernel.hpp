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
 .reg .pred %p<12>;
 .reg .b16 %h;
 .reg .b32 %r<32>;
 .reg .b64 %rd<9>;
 .reg .f32 %f<3>;
 .reg .b32 %red;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 ld.param.u32 %r6,[mode];
 // Modes 12..19 are MAX/MIN, 20..23 are PROD, each add phase.
 mov.u32 %red,0;
 setp.ge.u32 %p11,%r6,20;
 @!%p11 bra CHECK_EXTREMA_MODE;
 sub.u32 %r6,%r6,20;
 mad.lo.u32 %r6,%r6,3,1;
 mov.u32 %red,1;
 bra DECODE_MODE;
CHECK_EXTREMA_MODE:
 setp.ge.u32 %p11,%r6,12;
 @!%p11 bra DECODE_MODE;
 sub.u32 %r6,%r6,12;
 and.b32 %red,%r6,1;
 add.u32 %red,%red,2;
 shr.u32 %r6,%r6,1;
 mad.lo.u32 %r6,%r6,3,1;
DECODE_MODE:
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p0,%r5,%r1;
 @%p0 bra DONE;
 setp.ge.u32 %p5,%r6,6;
 @%p5 bra FP8;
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
 setp.eq.u32 %p11,%red,1;
 @%p11 bra PRODUCT;
 setp.ne.u32 %p11,%red,0;
 @%p11 bra EXTREMA;
 add.rn.f32 %f0,%f1,%f0;
 bra STORE;
PRODUCT:
 mul.rn.f32 %f0,%f1,%f0;
 bra STORE;
EXTREMA:
 // Match CPU combine: single NaN ignored, both NaNs select source.
 setp.nan.f32 %p7,%f1,%f1;
 @%p7 bra STORE;
 setp.nan.f32 %p8,%f0,%f0;
 @%p8 bra KEEP_ACC;
 setp.eq.f32 %p7,%f1,0f00000000;
 setp.eq.f32 %p8,%f0,0f00000000;
 and.pred %p7,%p7,%p8;
 setp.eq.u32 %p8,%red,3;
 @!%p7 bra EXTREMA_COMPARE;
 mov.b32 %r28,%f1;
 mov.b32 %r29,%f0;
 @%p8 or.b32 %r29,%r28,%r29;
 @!%p8 and.b32 %r29,%r28,%r29;
 mov.b32 %f0,%r29;
 bra STORE;
EXTREMA_COMPARE:
 @%p8 setp.lt.f32 %p7,%f1,%f0;
 @!%p8 setp.gt.f32 %p7,%f1,%f0;
 @!%p7 bra STORE;
KEEP_ACC:
 mov.f32 %f0,%f1;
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
 bra DONE;
FP8:
 // E4M3FN or E5M2, software bit conversion on the GPU.
 // r11: fraction bits, r12: bias, r13: minimum exponent,
 // r14: maximum exponent, r15: overflow, r16: NaN, r17: max finite.
 setp.ge.u32 %p6,%r6,9;
 @%p6 sub.u32 %r6,%r6,9;
 @!%p6 sub.u32 %r6,%r6,6;
 selp.u32 %r11,2,3,%p6;
 selp.u32 %r12,15,7,%p6;
 selp.s32 %r13,-14,-6,%p6;
 selp.s32 %r14,15,8,%p6;
 selp.u32 %r15,124,127,%p6;
 selp.u32 %r16,126,127,%p6;
 selp.u32 %r17,123,126,%p6;
 cvt.u64.u32 %rd3,%r5;
 mul.wide.u32 %rd4,%r5,4;
 setp.eq.u32 %p2,%r6,2;
 @%p2 bra FP8_FINISH;
 add.u64 %rd5,%rd1,%rd4;
 add.u64 %rd6,%rd2,%rd3;
 ld.global.u8 %r7,[%rd6];
 and.b32 %r8,%r7,127;
 and.b32 %r9,%r7,128;
 shl.b32 %r9,%r9,24;
 shl.b32 %r10,1,%r11;
 sub.u32 %r18,%r10,1;
 and.b32 %r19,%r8,%r18;
 shr.u32 %r20,%r8,%r11;
 setp.eq.u32 %p7,%r8,127;
 setp.ge.u32 %p8,%r8,124;
 @%p6 bra FP8_E5_SPECIAL;
 @%p7 bra FP8_DECODE_NAN;
 bra FP8_NORMAL_TEST;
FP8_E5_SPECIAL:
 @!%p8 bra FP8_NORMAL_TEST;
 setp.eq.u32 %p9,%r19,0;
 @%p9 bra FP8_DECODE_INF;
FP8_DECODE_NAN:
 or.b32 %r9,%r9,0x7fc00000;
 bra FP8_LOADED;
FP8_DECODE_INF:
 or.b32 %r9,%r9,0x7f800000;
 bra FP8_LOADED;
FP8_NORMAL_TEST:
 setp.ne.u32 %p9,%r20,0;
 @%p9 bra FP8_NORMAL;
 setp.eq.u32 %p9,%r19,0;
 @%p9 bra FP8_LOADED;
 mov.s32 %r20,%r13;
FP8_NORMALIZE:
 and.b32 %r21,%r19,%r10;
 setp.ne.u32 %p9,%r21,0;
 @%p9 bra FP8_PACK;
 shl.b32 %r19,%r19,1;
 sub.s32 %r20,%r20,1;
 bra FP8_NORMALIZE;
FP8_NORMAL:
 sub.s32 %r20,%r20,%r12;
FP8_PACK:
 and.b32 %r19,%r19,%r18;
 add.s32 %r20,%r20,127;
 shl.b32 %r20,%r20,23;
 sub.u32 %r21,23,%r11;
 shl.b32 %r19,%r19,%r21;
 or.b32 %r9,%r9,%r20;
 or.b32 %r9,%r9,%r19;
FP8_LOADED:
 mov.b32 %f0,%r9;
 bra LOADED;
FP8_FINISH:
 add.u64 %rd5,%rd1,%rd3;
 add.u64 %rd6,%rd2,%rd4;
 ld.global.f32 %f0,[%rd6];
 mov.b32 %r7,%f0;
 shr.u32 %r9,%r7,24;
 and.b32 %r9,%r9,128;
 shr.u32 %r8,%r7,23;
 and.b32 %r8,%r8,255;
 and.b32 %r19,%r7,0x7fffff;
 setp.eq.u32 %p7,%r8,255;
 @%p7 bra FP8_ENCODE_SPECIAL;
 setp.eq.u32 %p7,%r8,0;
 @%p7 bra FP8_STORE;
 sub.s32 %r20,%r8,127;
 setp.gt.s32 %p7,%r20,%r14;
 @%p7 bra FP8_OVERFLOW;
 sub.s32 %r21,%r13,%r11;
 sub.s32 %r21,%r21,1;
 setp.lt.s32 %p7,%r20,%r21;
 @%p7 bra FP8_STORE;
 sub.u32 %r22,23,%r11;
 mov.u32 %r23,0;
 setp.lt.s32 %p7,%r20,%r13;
 @%p7 bra FP8_SUBNORMAL;
 add.s32 %r23,%r20,%r12;
 shl.b32 %r23,%r23,%r11;
 bra FP8_ROUND;
FP8_SUBNORMAL:
 add.s32 %r22,%r22,%r13;
 sub.s32 %r22,%r22,%r20;
 or.b32 %r19,%r19,0x800000;
FP8_ROUND:
 // shift 20..24; ties to even; rounding can carry into exponent.
 shr.u32 %r24,%r19,%r22;
 sub.u32 %r25,%r22,1;
 shl.b32 %r25,1,%r25;
 shl.b32 %r26,%r25,1;
 sub.u32 %r26,%r26,1;
 and.b32 %r26,%r19,%r26;
 setp.gt.u32 %p8,%r26,%r25;
 setp.eq.u32 %p9,%r26,%r25;
 and.b32 %r27,%r24,1;
 setp.ne.u32 %p10,%r27,0;
 and.pred %p9,%p9,%p10;
 or.pred %p8,%p8,%p9;
 @%p8 add.u32 %r24,%r24,1;
 add.u32 %r24,%r24,%r23;
 setp.gt.u32 %p8,%r24,%r17;
 @%p8 bra FP8_OVERFLOW;
 or.b32 %r9,%r9,%r24;
 bra FP8_STORE;
FP8_ENCODE_SPECIAL:
 setp.ne.u32 %p7,%r19,0;
 @%p7 or.b32 %r9,%r9,%r16;
 @%p7 bra FP8_STORE;
FP8_OVERFLOW:
 or.b32 %r9,%r9,%r15;
FP8_STORE:
 st.global.u8 [%rd5],%r9;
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
// Private server kernel; not a client-module footprint profile.
inline constexpr char bounded_add_f64_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_add_f64(
 .param .u64 dst, .param .u64 src, .param .u32 count
){
 .reg .pred %p;
 .reg .b32 %r<6>;
 .reg .b64 %rd<6>;
 .reg .f64 %f<4>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p,%r5,%r1;
 @%p bra DONE;
 mul.wide.u32 %rd3,%r5,8;
 add.u64 %rd4,%rd1,%rd3;
 add.u64 %rd5,%rd2,%rd3;
 ld.global.f64 %f1,[%rd4];
 ld.global.f64 %f2,[%rd5];
 add.rn.f64 %f3,%f1,%f2;
 st.global.f64 [%rd4],%f3;
DONE:
 ret;
}
)ptx";
// Private fixed kernels; preserve rank-ordered CPU NaN/zero policy.
// Private arithmetic module; final division is in the native accumulator width.
// Native integer reductions use low-bit modular arithmetic and sign-bit ordering.
// Two-limb integer AVG, exact sign extension and division toward zero.
inline constexpr char bounded_integer_avg_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_integer_avg_8(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 phase, .param .u32 signed_input, .param .u32 divisor
){
 .reg .pred %p<6>;
 .reg .b32 %r<10>;
 .reg .b64 %a<24>;
 ld.param.u64 %a0,[dst];
 ld.param.u64 %a1,[src];
 ld.param.u32 %r0,[count];
 ld.param.u32 %r1,[phase];
 ld.param.u32 %r2,[signed_input];
 ld.param.u32 %r3,[divisor];
 mov.u32 %r4,%ctaid.x;
 mov.u32 %r5,%ntid.x;
 mov.u32 %r6,%tid.x;
 mad.lo.u32 %r7,%r4,%r5,%r6;
 setp.ge.u32 %p0,%r7,%r0;
 @%p0 bra DONE_8;
 mul.wide.u32 %a2,%r7,1;
 mul.wide.u32 %a3,%r7,16;
 setp.eq.u32 %p1,%r1,2;
 @%p1 bra FINISH_8;
 add.u64 %a4,%a0,%a3;
 add.u64 %a5,%a1,%a2;
 ld.global.u8 %r8,[%a5];
 cvt.u64.u32 %a6,%r8;
 mov.u64 %a7,0;
 setp.ne.u32 %p2,%r2,0;
 and.b64 %a8,%a6,0x80;
 setp.ne.u64 %p3,%a8,0;
 and.pred %p3,%p3,%p2;
 @%p3 or.b64 %a6,%a6,0xffffffffffffff00;
 @%p3 mov.u64 %a7,0xffffffffffffffff;
 setp.eq.u32 %p4,%r1,0;
 @%p4 bra STORE_8;
 ld.global.u64 %a9,[%a4];
 ld.global.u64 %a10,[%a4+8];
 add.cc.u64 %a6,%a6,%a9;
 addc.u64 %a7,%a7,%a10;
STORE_8:
 st.global.u64 [%a4],%a6;
 st.global.u64 [%a4+8],%a7;
 bra DONE_8;
FINISH_8:
 add.u64 %a4,%a0,%a2;
 add.u64 %a5,%a1,%a3;
 ld.global.u64 %a6,[%a5];
 ld.global.u64 %a7,[%a5+8];
 setp.ne.u32 %p2,%r2,0;
 setp.lt.s64 %p3,%a7,0;
 and.pred %p3,%p3,%p2;
 // Convert signed two-limb sum to magnitude.
 @%p3 not.b64 %a6,%a6;
 @%p3 not.b64 %a7,%a7;
 @%p3 add.cc.u64 %a6,%a6,1;
 @%p3 addc.u64 %a7,%a7,0;
 // A valid sum of <=64 inputs has high magnitude limb < divisor.
 // Long division in base 2^32 avoids truncating the 128-bit sum.
 cvt.u64.u32 %a11,%r3;
 shl.b64 %a12,%a7,32;
 shr.u64 %a13,%a6,32;
 or.b64 %a12,%a12,%a13;
 div.u64 %a14,%a12,%a11;
 rem.u64 %a15,%a12,%a11;
 shl.b64 %a15,%a15,32;
 and.b64 %a16,%a6,0xffffffff;
 or.b64 %a15,%a15,%a16;
 div.u64 %a17,%a15,%a11;
 shl.b64 %a14,%a14,32;
 or.b64 %a18,%a14,%a17;
 @%p3 neg.s64 %a18,%a18;
 cvt.u32.u64 %r9,%a18;
 st.global.u8 [%a4],%r9;
DONE_8:
 ret;
}
.visible .entry rf_integer_avg_32(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 phase, .param .u32 signed_input, .param .u32 divisor
){
 .reg .pred %p<6>;
 .reg .b32 %r<10>;
 .reg .b64 %a<24>;
 ld.param.u64 %a0,[dst];
 ld.param.u64 %a1,[src];
 ld.param.u32 %r0,[count];
 ld.param.u32 %r1,[phase];
 ld.param.u32 %r2,[signed_input];
 ld.param.u32 %r3,[divisor];
 mov.u32 %r4,%ctaid.x;
 mov.u32 %r5,%ntid.x;
 mov.u32 %r6,%tid.x;
 mad.lo.u32 %r7,%r4,%r5,%r6;
 setp.ge.u32 %p0,%r7,%r0;
 @%p0 bra DONE_32;
 mul.wide.u32 %a2,%r7,4;
 mul.wide.u32 %a3,%r7,16;
 setp.eq.u32 %p1,%r1,2;
 @%p1 bra FINISH_32;
 add.u64 %a4,%a0,%a3;
 add.u64 %a5,%a1,%a2;
 ld.global.u32 %r8,[%a5];
 cvt.u64.u32 %a6,%r8;
 mov.u64 %a7,0;
 setp.ne.u32 %p2,%r2,0;
 and.b64 %a8,%a6,0x80000000;
 setp.ne.u64 %p3,%a8,0;
 and.pred %p3,%p3,%p2;
 @%p3 or.b64 %a6,%a6,0xffffffff00000000;
 @%p3 mov.u64 %a7,0xffffffffffffffff;
 setp.eq.u32 %p4,%r1,0;
 @%p4 bra STORE_32;
 ld.global.u64 %a9,[%a4];
 ld.global.u64 %a10,[%a4+8];
 add.cc.u64 %a6,%a6,%a9;
 addc.u64 %a7,%a7,%a10;
STORE_32:
 st.global.u64 [%a4],%a6;
 st.global.u64 [%a4+8],%a7;
 bra DONE_32;
FINISH_32:
 add.u64 %a4,%a0,%a2;
 add.u64 %a5,%a1,%a3;
 ld.global.u64 %a6,[%a5];
 ld.global.u64 %a7,[%a5+8];
 setp.ne.u32 %p2,%r2,0;
 setp.lt.s64 %p3,%a7,0;
 and.pred %p3,%p3,%p2;
 // Convert signed two-limb sum to magnitude.
 @%p3 not.b64 %a6,%a6;
 @%p3 not.b64 %a7,%a7;
 @%p3 add.cc.u64 %a6,%a6,1;
 @%p3 addc.u64 %a7,%a7,0;
 // A valid sum of <=64 inputs has high magnitude limb < divisor.
 // Long division in base 2^32 avoids truncating the 128-bit sum.
 cvt.u64.u32 %a11,%r3;
 shl.b64 %a12,%a7,32;
 shr.u64 %a13,%a6,32;
 or.b64 %a12,%a12,%a13;
 div.u64 %a14,%a12,%a11;
 rem.u64 %a15,%a12,%a11;
 shl.b64 %a15,%a15,32;
 and.b64 %a16,%a6,0xffffffff;
 or.b64 %a15,%a15,%a16;
 div.u64 %a17,%a15,%a11;
 shl.b64 %a14,%a14,32;
 or.b64 %a18,%a14,%a17;
 @%p3 neg.s64 %a18,%a18;
 cvt.u32.u64 %r9,%a18;
 st.global.u32 [%a4],%r9;
DONE_32:
 ret;
}
.visible .entry rf_integer_avg_64(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 phase, .param .u32 signed_input, .param .u32 divisor
){
 .reg .pred %p<6>;
 .reg .b32 %r<10>;
 .reg .b64 %a<24>;
 ld.param.u64 %a0,[dst];
 ld.param.u64 %a1,[src];
 ld.param.u32 %r0,[count];
 ld.param.u32 %r1,[phase];
 ld.param.u32 %r2,[signed_input];
 ld.param.u32 %r3,[divisor];
 mov.u32 %r4,%ctaid.x;
 mov.u32 %r5,%ntid.x;
 mov.u32 %r6,%tid.x;
 mad.lo.u32 %r7,%r4,%r5,%r6;
 setp.ge.u32 %p0,%r7,%r0;
 @%p0 bra DONE_64;
 mul.wide.u32 %a2,%r7,8;
 mul.wide.u32 %a3,%r7,16;
 setp.eq.u32 %p1,%r1,2;
 @%p1 bra FINISH_64;
 add.u64 %a4,%a0,%a3;
 add.u64 %a5,%a1,%a2;
 ld.global.u64 %a6,[%a5];
 mov.u64 %a7,0;
 setp.ne.u32 %p2,%r2,0;
 and.b64 %a8,%a6,0x8000000000000000;
 setp.ne.u64 %p3,%a8,0;
 and.pred %p3,%p3,%p2;
 
 @%p3 mov.u64 %a7,0xffffffffffffffff;
 setp.eq.u32 %p4,%r1,0;
 @%p4 bra STORE_64;
 ld.global.u64 %a9,[%a4];
 ld.global.u64 %a10,[%a4+8];
 add.cc.u64 %a6,%a6,%a9;
 addc.u64 %a7,%a7,%a10;
STORE_64:
 st.global.u64 [%a4],%a6;
 st.global.u64 [%a4+8],%a7;
 bra DONE_64;
FINISH_64:
 add.u64 %a4,%a0,%a2;
 add.u64 %a5,%a1,%a3;
 ld.global.u64 %a6,[%a5];
 ld.global.u64 %a7,[%a5+8];
 setp.ne.u32 %p2,%r2,0;
 setp.lt.s64 %p3,%a7,0;
 and.pred %p3,%p3,%p2;
 // Convert signed two-limb sum to magnitude.
 @%p3 not.b64 %a6,%a6;
 @%p3 not.b64 %a7,%a7;
 @%p3 add.cc.u64 %a6,%a6,1;
 @%p3 addc.u64 %a7,%a7,0;
 // A valid sum of <=64 inputs has high magnitude limb < divisor.
 // Long division in base 2^32 avoids truncating the 128-bit sum.
 cvt.u64.u32 %a11,%r3;
 shl.b64 %a12,%a7,32;
 shr.u64 %a13,%a6,32;
 or.b64 %a12,%a12,%a13;
 div.u64 %a14,%a12,%a11;
 rem.u64 %a15,%a12,%a11;
 shl.b64 %a15,%a15,32;
 and.b64 %a16,%a6,0xffffffff;
 or.b64 %a15,%a15,%a16;
 div.u64 %a17,%a15,%a11;
 shl.b64 %a14,%a14,32;
 or.b64 %a18,%a14,%a17;
 @%p3 neg.s64 %a18,%a18;
 st.global.u64 [%a4],%a18;
DONE_64:
 ret;
}
.visible .entry rf_integer_avg_merge(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 phase, .param .u32 signed_input, .param .u32 divisor
){
 .reg .pred %p;
 .reg .b32 %r<6>;
 .reg .b64 %a<10>;
 ld.param.u64 %a0,[dst];
 ld.param.u64 %a1,[src];
 ld.param.u32 %r0,[count];
 mov.u32 %r1,%ctaid.x;
 mov.u32 %r2,%ntid.x;
 mov.u32 %r3,%tid.x;
 mad.lo.u32 %r4,%r1,%r2,%r3;
 setp.ge.u32 %p,%r4,%r0;
 @%p bra MERGE_DONE;
 mul.wide.u32 %a2,%r4,16;
 add.u64 %a3,%a0,%a2;
 add.u64 %a4,%a1,%a2;
 ld.global.u64 %a5,[%a3];
 ld.global.u64 %a6,[%a3+8];
 ld.global.u64 %a7,[%a4];
 ld.global.u64 %a8,[%a4+8];
 add.cc.u64 %a5,%a5,%a7;
 addc.u64 %a6,%a6,%a8;
 st.global.u64 [%a3],%a5;
 st.global.u64 [%a3+8],%a6;
MERGE_DONE:
 ret;
}
)ptx";
inline constexpr char bounded_integer_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_integer_8(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 mode, .param .u32 signed_order
){
 .reg .pred %p<5>;
 .reg .b32 %r<8>;
 .reg .b64 %rd<6>;
 .reg .b32 %v<5>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 ld.param.u32 %r6,[mode];
 ld.param.u32 %r7,[signed_order];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p0,%r5,%r1;
 @%p0 bra DONE_8;
 mul.wide.u32 %rd3,%r5,1;
 add.u64 %rd4,%rd1,%rd3;
 add.u64 %rd5,%rd2,%rd3;
 ld.global.u8 %v0,[%rd4];
 ld.global.u8 %v1,[%rd5];
 setp.eq.u32 %p1,%r6,0;
 @%p1 bra SUM_8;
 setp.eq.u32 %p1,%r6,1;
 @%p1 bra PROD_8;
 setp.ne.u32 %p2,%r7,0;
 mov.b32 %v2,%v0;
 mov.b32 %v3,%v1;
 @%p2 xor.b32 %v2,%v2,0x80;
 @%p2 xor.b32 %v3,%v3,0x80;
 setp.eq.u32 %p3,%r6,2;
 @%p3 setp.lt.u32 %p4,%v2,%v3;
 @!%p3 setp.gt.u32 %p4,%v2,%v3;
 @!%p4 bra DONE_8;
 mov.b32 %v4,%v1;
 bra STORE_8;
SUM_8:
 add.u32 %v4,%v0,%v1;
 bra STORE_8;
PROD_8:
 mul.lo.u32 %v4,%v0,%v1;
STORE_8:
 st.global.u8 [%rd4],%v4;
DONE_8:
 ret;
}
.visible .entry rf_integer_32(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 mode, .param .u32 signed_order
){
 .reg .pred %p<5>;
 .reg .b32 %r<8>;
 .reg .b64 %rd<6>;
 .reg .b32 %v<5>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 ld.param.u32 %r6,[mode];
 ld.param.u32 %r7,[signed_order];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p0,%r5,%r1;
 @%p0 bra DONE_32;
 mul.wide.u32 %rd3,%r5,4;
 add.u64 %rd4,%rd1,%rd3;
 add.u64 %rd5,%rd2,%rd3;
 ld.global.u32 %v0,[%rd4];
 ld.global.u32 %v1,[%rd5];
 setp.eq.u32 %p1,%r6,0;
 @%p1 bra SUM_32;
 setp.eq.u32 %p1,%r6,1;
 @%p1 bra PROD_32;
 setp.ne.u32 %p2,%r7,0;
 mov.b32 %v2,%v0;
 mov.b32 %v3,%v1;
 @%p2 xor.b32 %v2,%v2,0x80000000;
 @%p2 xor.b32 %v3,%v3,0x80000000;
 setp.eq.u32 %p3,%r6,2;
 @%p3 setp.lt.u32 %p4,%v2,%v3;
 @!%p3 setp.gt.u32 %p4,%v2,%v3;
 @!%p4 bra DONE_32;
 mov.b32 %v4,%v1;
 bra STORE_32;
SUM_32:
 add.u32 %v4,%v0,%v1;
 bra STORE_32;
PROD_32:
 mul.lo.u32 %v4,%v0,%v1;
STORE_32:
 st.global.u32 [%rd4],%v4;
DONE_32:
 ret;
}
.visible .entry rf_integer_64(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 mode, .param .u32 signed_order
){
 .reg .pred %p<5>;
 .reg .b32 %r<8>;
 .reg .b64 %rd<6>;
 .reg .b64 %v<5>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 ld.param.u32 %r6,[mode];
 ld.param.u32 %r7,[signed_order];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p0,%r5,%r1;
 @%p0 bra DONE_64;
 mul.wide.u32 %rd3,%r5,8;
 add.u64 %rd4,%rd1,%rd3;
 add.u64 %rd5,%rd2,%rd3;
 ld.global.u64 %v0,[%rd4];
 ld.global.u64 %v1,[%rd5];
 setp.eq.u32 %p1,%r6,0;
 @%p1 bra SUM_64;
 setp.eq.u32 %p1,%r6,1;
 @%p1 bra PROD_64;
 setp.ne.u32 %p2,%r7,0;
 mov.b64 %v2,%v0;
 mov.b64 %v3,%v1;
 @%p2 xor.b64 %v2,%v2,0x8000000000000000;
 @%p2 xor.b64 %v3,%v3,0x8000000000000000;
 setp.eq.u32 %p3,%r6,2;
 @%p3 setp.lt.u64 %p4,%v2,%v3;
 @!%p3 setp.gt.u64 %p4,%v2,%v3;
 @!%p4 bra DONE_64;
 mov.b64 %v4,%v1;
 bra STORE_64;
SUM_64:
 add.u64 %v4,%v0,%v1;
 bra STORE_64;
PROD_64:
 mul.lo.u64 %v4,%v0,%v1;
STORE_64:
 st.global.u64 [%rd4],%v4;
DONE_64:
 ret;
}
)ptx";
inline constexpr char bounded_arithmetic_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_product_f32(
 .param .u64 dst, .param .u64 src, .param .u32 count
){
 .reg .pred %p;
 .reg .b32 %r<7>;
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
 @%p bra DONE_P32;
 mul.wide.u32 %rd3,%r5,4;
 add.u64 %rd4,%rd1,%rd3;
 ld.global.f32 %f1,[%rd4];
 add.u64 %rd5,%rd2,%rd3;
 ld.global.f32 %f2,[%rd5];
 mul.rn.f32 %f3,%f1,%f2;
 st.global.f32 [%rd4],%f3;
DONE_P32:
 ret;
}
.visible .entry rf_product_f64(
 .param .u64 dst, .param .u64 src, .param .u32 count
){
 .reg .pred %p;
 .reg .b32 %r<7>;
 .reg .b64 %rd<6>;
 .reg .f64 %f<4>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p,%r5,%r1;
 @%p bra DONE_P64;
 mul.wide.u32 %rd3,%r5,8;
 add.u64 %rd4,%rd1,%rd3;
 ld.global.f64 %f1,[%rd4];
 add.u64 %rd5,%rd2,%rd3;
 ld.global.f64 %f2,[%rd5];
 mul.rn.f64 %f3,%f1,%f2;
 st.global.f64 [%rd4],%f3;
DONE_P64:
 ret;
}
.visible .entry rf_divide_f32(
 .param .u64 dst, .param .u32 divisor, .param .u32 count
){
 .reg .pred %p;
 .reg .b32 %r<7>;
 .reg .b64 %rd<6>;
 .reg .f32 %f<4>;
 ld.param.u64 %rd1,[dst];
 ld.param.u32 %r6,[divisor];
 ld.param.u32 %r1,[count];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p,%r5,%r1;
 @%p bra DONE_D32;
 mul.wide.u32 %rd3,%r5,4;
 add.u64 %rd4,%rd1,%rd3;
 ld.global.f32 %f1,[%rd4];
 cvt.rn.f32.u32 %f2,%r6;
 div.rn.f32 %f3,%f1,%f2;
 st.global.f32 [%rd4],%f3;
DONE_D32:
 ret;
}
.visible .entry rf_divide_f64(
 .param .u64 dst, .param .u32 divisor, .param .u32 count
){
 .reg .pred %p;
 .reg .b32 %r<7>;
 .reg .b64 %rd<6>;
 .reg .f64 %f<4>;
 ld.param.u64 %rd1,[dst];
 ld.param.u32 %r6,[divisor];
 ld.param.u32 %r1,[count];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p,%r5,%r1;
 @%p bra DONE_D64;
 mul.wide.u32 %rd3,%r5,8;
 add.u64 %rd4,%rd1,%rd3;
 ld.global.f64 %f1,[%rd4];
 cvt.rn.f64.u32 %f2,%r6;
 div.rn.f64 %f3,%f1,%f2;
 st.global.f64 [%rd4],%f3;
DONE_D64:
 ret;
}
)ptx";
inline constexpr char bounded_extrema_ptx[]=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry rf_extrema_f32(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 minimum
){
 .reg .pred %p<6>;
 .reg .b32 %r<7>;
 .reg .b64 %rd<6>;
 .reg .f32 %f<4>;
 .reg .b32 %z<3>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 ld.param.u32 %r6,[minimum];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p0,%r5,%r1;
 @%p0 bra DONE_32;
 mul.wide.u32 %rd3,%r5,4;
 add.u64 %rd4,%rd1,%rd3;
 add.u64 %rd5,%rd2,%rd3;
 ld.global.b32 %z0,[%rd4];
 ld.global.b32 %z1,[%rd5];
 mov.b32 %f1,%z0;
 mov.b32 %f2,%z1;
 setp.nan.f32 %p1,%f1,%f1;
 @%p1 bra SRC_32;
 setp.nan.f32 %p2,%f2,%f2;
 @%p2 bra DONE_32;
 setp.eq.f32 %p3,%f1,0f00000000;
 setp.eq.f32 %p4,%f2,0f00000000;
 and.pred %p3,%p3,%p4;
 setp.ne.u32 %p5,%r6,0;
 @!%p3 bra COMPARE_32;
 @%p5 or.b32 %z2,%z0,%z1;
 @!%p5 and.b32 %z2,%z0,%z1;
 bra STORE_32;
COMPARE_32:
 @%p5 setp.lt.f32 %p3,%f1,%f2;
 @!%p5 setp.gt.f32 %p3,%f1,%f2;
 @%p3 bra DONE_32;
SRC_32:
 mov.b32 %z2,%z1;
STORE_32:
 st.global.b32 [%rd4],%z2;
DONE_32:
 ret;
}
.visible .entry rf_extrema_f64(
 .param .u64 dst, .param .u64 src, .param .u32 count, .param .u32 minimum
){
 .reg .pred %p<6>;
 .reg .b32 %r<7>;
 .reg .b64 %rd<6>;
 .reg .f64 %f<4>;
 .reg .b64 %z<3>;
 ld.param.u64 %rd1,[dst];
 ld.param.u64 %rd2,[src];
 ld.param.u32 %r1,[count];
 ld.param.u32 %r6,[minimum];
 mov.u32 %r2,%ctaid.x;
 mov.u32 %r3,%ntid.x;
 mov.u32 %r4,%tid.x;
 mad.lo.u32 %r5,%r2,%r3,%r4;
 setp.ge.u32 %p0,%r5,%r1;
 @%p0 bra DONE_64;
 mul.wide.u32 %rd3,%r5,8;
 add.u64 %rd4,%rd1,%rd3;
 add.u64 %rd5,%rd2,%rd3;
 ld.global.b64 %z0,[%rd4];
 ld.global.b64 %z1,[%rd5];
 mov.b64 %f1,%z0;
 mov.b64 %f2,%z1;
 setp.nan.f64 %p1,%f1,%f1;
 @%p1 bra SRC_64;
 setp.nan.f64 %p2,%f2,%f2;
 @%p2 bra DONE_64;
 setp.eq.f64 %p3,%f1,0d0000000000000000;
 setp.eq.f64 %p4,%f2,0d0000000000000000;
 and.pred %p3,%p3,%p4;
 setp.ne.u32 %p5,%r6,0;
 @!%p3 bra COMPARE_64;
 @%p5 or.b64 %z2,%z0,%z1;
 @!%p5 and.b64 %z2,%z0,%z1;
 bra STORE_64;
COMPARE_64:
 @%p5 setp.lt.f64 %p3,%f1,%f2;
 @!%p5 setp.gt.f64 %p3,%f1,%f2;
 @%p3 bra DONE_64;
SRC_64:
 mov.b64 %z2,%z1;
STORE_64:
 st.global.b64 [%rd4],%z2;
DONE_64:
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
