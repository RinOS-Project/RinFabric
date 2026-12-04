// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <bit>
#include <cstdint>
#include <limits>
namespace rinfabric {
// IEEE-like E5M2 and finite-only E4M3FN, not FNUZ. No CUDA
// dependency. Non-saturating nearest-even narrowing; E4M3 overflow
// becomes NaN, E5M2 overflow becomes infinity.
enum class Fp8Format {e4m3,e5m2};
static_assert(sizeof(float)==4&&std::numeric_limits<float>::is_iec559);
constexpr float decode_fp8(std::uint8_t raw,Fp8Format format)noexcept{
  const bool finite=format==Fp8Format::e4m3;
  const unsigned m=finite?3:2,bias=finite?7:15;
  const auto sign=std::uint32_t(raw&0x80)<<24;
  const auto exp=(unsigned(raw)&0x7f)>>m;
  auto frac=unsigned(raw)&((1u<<m)-1);
  if(finite?(exp==15&&frac==7):exp==31)
    return std::bit_cast<float>(sign|0x7f800000u|(frac?0x400000u:0u));
  if(!exp){
    if(!frac)return std::bit_cast<float>(sign);
    int e=1-int(bias);
    while(!(frac&(1u<<m))){frac<<=1;--e;}
    return std::bit_cast<float>(sign|(std::uint32_t(e+127)<<23)|((frac&((1u<<m)-1))<<(23-m)));
  }
  return std::bit_cast<float>(sign|(std::uint32_t(int(exp)-int(bias)+127)<<23)|(frac<<(23-m)));
}
constexpr std::uint32_t fp8_round_shift(std::uint32_t v,unsigned shift)noexcept{
  const auto q=v>>shift,half=std::uint32_t{1}<<(shift-1),rem=v&((half<<1)-1);
  return q+(rem>half||(rem==half&&(q&1)));
}
constexpr std::uint8_t encode_fp8(float f,Fp8Format format)noexcept{
  const bool finite=format==Fp8Format::e4m3;
  const unsigned m=finite?3:2;
  const int bias=finite?7:15,emin=1-bias,emax=finite?8:15;
  const auto bits=std::bit_cast<std::uint32_t>(f);
  const auto sign=(bits>>24)&0x80u,exp=(bits>>23)&255u,frac=bits&0x7fffffu;
  const unsigned overflow=finite?0x7f:0x7c,nan=finite?0x7f:0x7e,maxfinite=finite?0x7e:0x7b;
  if(exp==255)return static_cast<std::uint8_t>(sign|(frac?nan:overflow));
  if(!exp)return static_cast<std::uint8_t>(sign);
  const int e=int(exp)-127;
  if(e>emax)return static_cast<std::uint8_t>(sign|overflow);
  if(e<emin-int(m)-1)return static_cast<std::uint8_t>(sign);
  unsigned rounded;
  if(e<emin){
    const auto shift=unsigned(23+emin-int(m)-e);
    rounded=fp8_round_shift(frac|0x800000u,shift);
  }else{
    rounded=(unsigned(e+bias)<<m)+fp8_round_shift(frac,23-m);
  }
  return static_cast<std::uint8_t>(sign|(rounded>maxfinite?overflow:rounded));
}
}
