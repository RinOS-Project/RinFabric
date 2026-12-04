// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
// RFC 8439 sections 2.1, 2.3, 2.5, 2.8. Fixed 40-byte AAD and zero
// nonce: callers MUST derive a distinct domain-separated 256-bit key
// for every record. No general-purpose nonce/key reuse API.
#ifdef __CUDACC__
#define RF_AEAD_INLINE __host__ __device__ __forceinline__
#else
#define RF_AEAD_INLINE inline
#endif
namespace rinfabric::gdr_aead_detail {
using U32=std::uint32_t;using U64=std::uint64_t;using Byte=std::uint8_t;
struct Input {Byte key[32];Byte aad[40];};
static_assert(sizeof(Input)==72);
RF_AEAD_INLINE U32 load(const Byte* p){
  return U32(p[0])|(U32(p[1])<<8)|(U32(p[2])<<16)|(U32(p[3])<<24);
}
RF_AEAD_INLINE void store(Byte* p,U32 x){
  for(unsigned i=0;i<4;++i)p[i]=static_cast<Byte>(x>>(8*i));
}
RF_AEAD_INLINE U32 rot(U32 x,unsigned n){return (x<<n)|(x>>(32-n));}
RF_AEAD_INLINE void quarter(U32& a,U32& b,U32& c,U32& d){
  a+=b;d=rot(d^a,16);c+=d;b=rot(b^c,12);
  a+=b;d=rot(d^a,8);c+=d;b=rot(b^c,7);
}
RF_AEAD_INLINE void block(const Byte* key,U32 counter,Byte* out){
  U32 x[16]={0x61707865u,0x3320646eu,0x79622d32u,0x6b206574u};
  for(unsigned i=0;i<8;++i)x[4+i]=load(key+i*4);
  x[12]=counter;x[13]=x[14]=x[15]=0;
  U32 w[16];for(unsigned i=0;i<16;++i)w[i]=x[i];
  for(unsigned r=0;r<10;++r){
    quarter(w[0],w[4],w[8],w[12]);quarter(w[1],w[5],w[9],w[13]);
    quarter(w[2],w[6],w[10],w[14]);quarter(w[3],w[7],w[11],w[15]);
    quarter(w[0],w[5],w[10],w[15]);quarter(w[1],w[6],w[11],w[12]);
    quarter(w[2],w[7],w[8],w[13]);quarter(w[3],w[4],w[9],w[14]);
  }
  for(unsigned i=0;i<16;++i)store(out+4*i,w[i]+x[i]);
}
RF_AEAD_INLINE void xor_block(Byte* data,U32 n,U32 index,const Input& input){
  U32 offset=index*64;
  if(offset>=n)return;
  Byte stream[64];block(input.key,index+1,stream);
  U32 count=n-offset<64?n-offset:64;
  for(U32 i=0;i<count;++i)data[offset+i]^=stream[i];
}
struct Poly {
  U32 r0,r1,r2,r3,r4,h0=0,h1=0,h2=0,h3=0,h4=0;
  RF_AEAD_INLINE explicit Poly(const Byte* k):
    r0(load(k)&0x3ffffff),r1((load(k+3)>>2)&0x3ffff03),
    r2((load(k+6)>>4)&0x3ffc0ff),r3((load(k+9)>>6)&0x3f03fff),
    r4((load(k+12)>>8)&0x00fffff){}
  // Each AEAD input segment is padded to a full 16-byte block.
  RF_AEAD_INLINE void full(const Byte* p){
    h0+=load(p)&0x3ffffff;h1+=(load(p+3)>>2)&0x3ffffff;
    h2+=(load(p+6)>>4)&0x3ffffff;h3+=(load(p+9)>>6)&0x3ffffff;
    h4+=(load(p+12)>>8)|(1u<<24);
    const U32 s1=r1*5,s2=r2*5,s3=r3*5,s4=r4*5;
    U64 d0=U64(h0)*r0+U64(h1)*s4+U64(h2)*s3+U64(h3)*s2+U64(h4)*s1;
    U64 d1=U64(h0)*r1+U64(h1)*r0+U64(h2)*s4+U64(h3)*s3+U64(h4)*s2;
    U64 d2=U64(h0)*r2+U64(h1)*r1+U64(h2)*r0+U64(h3)*s4+U64(h4)*s3;
    U64 d3=U64(h0)*r3+U64(h1)*r2+U64(h2)*r1+U64(h3)*r0+U64(h4)*s4;
    U64 d4=U64(h0)*r4+U64(h1)*r3+U64(h2)*r2+U64(h3)*r1+U64(h4)*r0;
    U32 c=U32(d0>>26);h0=U32(d0)&0x3ffffff;d1+=c;
    c=U32(d1>>26);h1=U32(d1)&0x3ffffff;d2+=c;
    c=U32(d2>>26);h2=U32(d2)&0x3ffffff;d3+=c;
    c=U32(d3>>26);h3=U32(d3)&0x3ffffff;d4+=c;
    c=U32(d4>>26);h4=U32(d4)&0x3ffffff;h0+=c*5;
    c=h0>>26;h0&=0x3ffffff;h1+=c;
  }
  RF_AEAD_INLINE void padded(const Byte* p,U32 n){
    while(n>=16){full(p);p+=16;n-=16;}
    if(n){Byte tail[16]={};for(U32 i=0;i<n;++i)tail[i]=p[i];full(tail);}
  }
  RF_AEAD_INLINE void finish(const Byte* k,Byte* tag){
    U32 c=h1>>26;h1&=0x3ffffff;h2+=c;
    c=h2>>26;h2&=0x3ffffff;h3+=c;
    c=h3>>26;h3&=0x3ffffff;h4+=c;
    c=h4>>26;h4&=0x3ffffff;h0+=c*5;
    c=h0>>26;h0&=0x3ffffff;h1+=c;
    U32 g0=h0+5;c=g0>>26;g0&=0x3ffffff;
    U32 g1=h1+c;c=g1>>26;g1&=0x3ffffff;
    U32 g2=h2+c;c=g2>>26;g2&=0x3ffffff;
    U32 g3=h3+c;c=g3>>26;g3&=0x3ffffff;
    U32 g4=h4+c-(1u<<26);
    U32 m=(g4>>31)-1;
    h0=(h0&~m)|(g0&m);h1=(h1&~m)|(g1&m);h2=(h2&~m)|(g2&m);
    h3=(h3&~m)|(g3&m);h4=(h4&~m)|(g4&m);
    U32 w0=h0|(h1<<26),w1=(h1>>6)|(h2<<20),w2=(h2>>12)|(h3<<14),w3=(h3>>18)|(h4<<8);
    U64 t=U64(w0)+load(k+16);store(tag,U32(t));
    t=U64(w1)+load(k+20)+(t>>32);store(tag+4,U32(t));
    t=U64(w2)+load(k+24)+(t>>32);store(tag+8,U32(t));
    t=U64(w3)+load(k+28)+(t>>32);store(tag+12,U32(t));
  }
};
RF_AEAD_INLINE void tag(const Byte* data,U32 n,const Input& input,Byte* out){
  Byte key[64];block(input.key,0,key);
  Poly p(key);p.padded(input.aad,40);p.padded(data,n);
  Byte lengths[16]={};store(lengths,40);store(lengths+8,n);p.full(lengths);
  p.finish(key,out);
}
// Weighted segment reduction in F_(2^130-5). A segment containing k
// blocks has h = sum(m_i*r^(k-i)). Multiplying by r^(blocks_after)
// lets independent segments be summed in any order, modulo p.
struct Field {U32 v[5];};
static_assert(sizeof(Field)==20);
inline constexpr U32 segment_blocks=64,reduce_threads=128;
inline constexpr U32 max_payload=1024*1024;
inline constexpr U32 workspace_offset=max_payload+16;
inline constexpr U32 max_segments=((max_payload+15)/16+4+segment_blocks-1)/segment_blocks;
inline constexpr U32 workspace_bytes=max_segments*sizeof(Field);
static_assert(workspace_offset+workspace_bytes<2*1024*1024-4);
RF_AEAD_INLINE Field normalized(Field a){
  // Bounds: each input limb is at most 2*(2^26-1)+small carry.
  // Three fixed carry sweeps avoid secret-dependent control flow.
  constexpr U32 mask=0x3ffffff;
  for(unsigned round=0;round<3;++round){
    for(unsigned i=0;i<4;++i){a.v[i+1]+=a.v[i]>>26;a.v[i]&=mask;}
    U32 c=a.v[4]>>26;a.v[4]&=mask;a.v[0]+=c*5;
  }
  return a;
}
RF_AEAD_INLINE Field field_add(Field a,Field b){
  for(unsigned i=0;i<5;++i)a.v[i]+=b.v[i];
  return normalized(a);
}
RF_AEAD_INLINE Field field_mul(Field a,Field b){
  a=normalized(a);b=normalized(b);
  // Each convolution has at most five 26x26 products and a factor
  // of five for wrapped limbs; all intermediates fit uint64_t.
  U64 d[5]={};
  for(unsigned i=0;i<5;++i)for(unsigned j=0;j<5;++j){
    unsigned k=i+j;
    if(k<5)d[k]+=U64(a.v[i])*b.v[j];
    else d[k-5]+=U64(a.v[i])*b.v[j]*5;
  }
  constexpr U64 mask=0x3ffffff;
  for(unsigned i=0;i<4;++i){d[i+1]+=d[i]>>26;d[i]&=mask;}
  d[0]+=(d[4]>>26)*5;d[4]&=mask;
  // The wrapped carry can exceed 32 bits before reduction.
  d[1]+=d[0]>>26;d[0]&=mask;
  Field out{};for(unsigned i=0;i<5;++i)out.v[i]=static_cast<U32>(d[i]);
  return normalized(out);
}
RF_AEAD_INLINE Field field_power(Field r,U32 exponent){
  Field out{{1,0,0,0,0}};
  // Exponent depends solely on the public record length and segment index.
  while(exponent){
    if(exponent&1)out=field_mul(out,r);
    exponent>>=1;if(exponent)r=field_mul(r,r);
  }
  return out;
}
RF_AEAD_INLINE U32 record_blocks(U32 n){return (n+15)/16+4;}
RF_AEAD_INLINE U32 segments(U32 n){return (record_blocks(n)+segment_blocks-1)/segment_blocks;}
RF_AEAD_INLINE Field weighted_segment(const Byte* data,U32 n,const Input& input,U32 index){
  const U32 total=record_blocks(n),begin=index*segment_blocks;
  if(begin>=total)return Field{};
  const U32 end=total-begin<segment_blocks?total:begin+segment_blocks;
  Byte key[64];block(input.key,0,key);Poly p(key);
  for(U32 i=begin;i<end;++i){
    if(i<2)p.full(input.aad+16*i);
    else if(i==2){Byte tail[16]={};for(unsigned j=0;j<8;++j)tail[j]=input.aad[32+j];p.full(tail);}
    else if(i==total-1){Byte lengths[16]={};store(lengths,40);store(lengths+8,n);p.full(lengths);}
    else{
      U32 offset=(i-3)*16;
      if(n-offset>=16)p.full(data+offset);
      else{Byte tail[16]={};for(U32 j=0;j<n-offset;++j)tail[j]=data[offset+j];p.full(tail);}
    }
  }
  Field h{{p.h0,p.h1,p.h2,p.h3,p.h4}},r{{p.r0,p.r1,p.r2,p.r3,p.r4}};
  return field_mul(h,field_power(r,total-end));
}
RF_AEAD_INLINE void finish_segments(Field h,const Input& input,Byte* out){
  Byte key[64];block(input.key,0,key);Poly p(key);h=normalized(h);
  p.h0=h.v[0];p.h1=h.v[1];p.h2=h.v[2];p.h3=h.v[3];p.h4=h.v[4];p.finish(key,out);
}
RF_AEAD_INLINE bool check(const Byte* data,U32 n,const Input& input){
  Byte expected[16];tag(data,n,input,expected);U32 diff=0;
  for(unsigned i=0;i<16;++i)diff|=U32(expected[i]^data[n+i]);
  return diff==0;
}
}
#undef RF_AEAD_INLINE
