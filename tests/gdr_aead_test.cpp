// SPDX-License-Identifier: Apache-2.0
#include "../src/backend/cuda/gdr_aead_core.hpp"
#include <rinfabric/memory.hpp>
#include <openssl/evp.h>
#include <algorithm>
#include <array>
#include <cstdio>
#include <random>
#include <vector>
#include <cstring>
using namespace rinfabric;
using namespace rinfabric::gdr_aead_detail;
bool reference(const Input& input,std::span<const Byte> plain,std::span<Byte> wire){
  std::unique_ptr<EVP_CIPHER_CTX,decltype(&EVP_CIPHER_CTX_free)> ctx(EVP_CIPHER_CTX_new(),EVP_CIPHER_CTX_free);
  std::array<Byte,12> nonce{};
  int n=0,tail=0;
  return ctx&&EVP_EncryptInit_ex(ctx.get(),EVP_chacha20_poly1305(),nullptr,input.key,nonce.data())==1&&
    EVP_EncryptUpdate(ctx.get(),nullptr,&n,input.aad,40)==1&&
    EVP_EncryptUpdate(ctx.get(),wire.data(),&n,plain.data(),static_cast<int>(plain.size()))==1&&
    n==static_cast<int>(plain.size())&&EVP_EncryptFinal_ex(ctx.get(),wire.data()+n,&tail)==1&&tail==0&&
    EVP_CIPHER_CTX_ctrl(ctx.get(),EVP_CTRL_AEAD_GET_TAG,16,wire.data()+n)==1;
}
int main(int argc,char** argv){
  const bool gpu=argc==2&&std::strcmp(argv[1],"--gpu")==0;
  std::unique_ptr<MemoryBackend> backend;DeviceAddress device=0;
  if(gpu){
    MemoryStatus rc;backend=open_cuda_memory(0,rc);
    if(!backend||backend->prepare_gdr_aead()!=MemoryStatus::ok||backend->allocate(gdr_scratch_bytes,device)!=MemoryStatus::ok){
      std::fprintf(stderr,"GPU AEAD unavailable\n");return 1;
    }
  }
  std::mt19937 rng(8439);
  for(auto size:{1u,15u,16u,17u,31u,32u,63u,64u,65u,127u,128u,129u,959u,960u,961u,975u,976u,977u,1023u,1024u,1025u,4095u,4096u,4097u,65537u,131071u,131072u,131073u,1048575u,1048576u}){
    for(unsigned trial=0;trial<4;++trial){
      Input input{};for(auto& x:input.key)x=static_cast<Byte>(rng());for(auto& x:input.aad)x=static_cast<Byte>(rng());
      std::vector<Byte> plain(size),wire(size+16),expected(size+16);
      for(auto& x:plain)x=static_cast<Byte>(rng());
      if(!reference(input,plain,expected))return 2;
      std::copy(plain.begin(),plain.end(),wire.begin());
      for(U32 i=0;i<(size+63)/64;++i)xor_block(wire.data(),size,i,input);
      tag(wire.data(),size,input,wire.data()+size);
      if(wire!=expected||!check(wire.data(),size,input)){std::fprintf(stderr,"reference mismatch: %u\n",size);return 3;}
      // Emulate the actual CUDA block/lane reduction, including uneven
      // segment counts and lane-strided workspace at maximum payload.
      std::array<Field,reduce_threads> shared{};
      for(U32 lane=0;lane<reduce_threads;++lane)
        for(U32 j=lane;j<segments(size);j+=reduce_threads)
          shared[lane]=field_add(shared[lane],weighted_segment(wire.data(),size,input,j));
      for(U32 stride=reduce_threads/2;stride;stride/=2)
        for(U32 lane=0;lane<stride;++lane)shared[lane]=field_add(shared[lane],shared[lane+stride]);
      std::array<Byte,16> parallel{};
      finish_segments(shared[0],input,parallel.data());
      if(!std::equal(parallel.begin(),parallel.end(),expected.begin()+size)){
        std::fprintf(stderr,"parallel MAC mismatch: %u\n",size);return 13;
      }
      if(gpu){
        auto transform=[&](bool seal){return backend->gdr_aead(device,gdr_scratch_bytes,size,input.key,input.aad,seal);};
        if(backend->upload(device,plain)!=MemoryStatus::ok||backend->synchronize_context()!=MemoryStatus::ok||transform(true)!=MemoryStatus::ok||
           backend->download(device,wire)!=MemoryStatus::ok||wire!=expected)return 4;
        wire.back()^=1;
        if(backend->upload(device,wire)!=MemoryStatus::ok||backend->synchronize_context()!=MemoryStatus::ok||transform(false)!=MemoryStatus::invalid)return 5;
        std::vector<Byte> unchanged(wire.size());
        if(backend->download(device,unchanged)!=MemoryStatus::ok||unchanged!=wire)return 6;
        if(backend->upload(device,expected)!=MemoryStatus::ok||backend->synchronize_context()!=MemoryStatus::ok||transform(false)!=MemoryStatus::ok||
           backend->download(device,std::span(wire).first(size))!=MemoryStatus::ok||
           !std::equal(plain.begin(),plain.end(),wire.begin()))return 7;
        wire=expected;
      }
      wire.back()^=1;if(check(wire.data(),size,input))return 8;wire.back()^=1;
      input.aad[0]^=1;if(check(wire.data(),size,input))return 9;input.aad[0]^=1;
      wire[0]^=1;if(check(wire.data(),size,input))return 10;wire[0]^=1;
      for(U32 i=0;i<(size+63)/64;++i)xor_block(wire.data(),size,i,input);
      if(!std::equal(plain.begin(),plain.end(),wire.begin()))return 11;
    }
  }
  if(backend&&backend->free(device)!=MemoryStatus::ok)return 12;
  return 0;
}
