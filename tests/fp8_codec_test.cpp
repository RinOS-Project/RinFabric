// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/fp8.hpp>
#include <cmath>
#include <initializer_list>
using namespace rinfabric;
int main(){
  for(auto format:{Fp8Format::e4m3,Fp8Format::e5m2}){
    const bool e4=format==Fp8Format::e4m3;
    const unsigned last=e4?126:123;
    for(unsigned i=0;i<256;++i){
      auto value=decode_fp8(static_cast<std::uint8_t>(i),format);
      auto encoded=encode_fp8(value,format);
      const auto mag=i&127;
      const bool nan=e4?mag==127:mag>124;
      if(nan){if(!std::isnan(value)||(encoded&127)!=(e4?127:126))return 1;}
      else if(encoded!=i)return 2;
    }
    for(unsigned i=0;i<last;++i){
      auto a=decode_fp8(static_cast<std::uint8_t>(i),format);
      auto b=decode_fp8(static_cast<std::uint8_t>(i+1),format);
      auto tie=(a+b)*0.5f;
      auto expected=i+(i&1u);
      if(encode_fp8(tie,format)!=expected||encode_fp8(-tie,format)!=(expected|128))return 3;
      if(encode_fp8(std::nextafter(tie,a),format)!=i||
         encode_fp8(std::nextafter(tie,b),format)!=i+1)return 4;
    }
    const float overflow_tie=e4?464.0f:61440.0f;
    if(encode_fp8(overflow_tie,format)!=(e4?126:124)||
       encode_fp8(std::nextafter(overflow_tie,std::numeric_limits<float>::infinity()),format)!=(e4?127:124))return 5;
    if(encode_fp8(-0.0f,format)!=128||!std::signbit(decode_fp8(128,format)))return 6;
  }
  if(decode_fp8(126,Fp8Format::e4m3)!=448.0f||decode_fp8(123,Fp8Format::e5m2)!=57344.0f||
     decode_fp8(1,Fp8Format::e4m3)!=0.001953125f||decode_fp8(1,Fp8Format::e5m2)!=0.0000152587890625f)return 7;
  return 0;
}
