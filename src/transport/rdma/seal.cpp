// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/rdma.hpp>
#include <openssl/evp.h>
#include <openssl/crypto.h>
#include <array>
namespace rinfabric {
namespace {
bool crypt(bool encrypt,std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,std::span<const std::uint8_t> input,std::span<std::uint8_t> output){
  const auto n=encrypt?input.size():output.size();
  if(key.size()!=32||aad.size()!=40||!n||n>rdma_payload_limit||
     input.size()!=(encrypt?n:n+rdma_tag_bytes)||output.size()!=(encrypt?n+rdma_tag_bytes:n))return false;
  std::unique_ptr<EVP_CIPHER_CTX,decltype(&EVP_CIPHER_CTX_free)> ctx(EVP_CIPHER_CTX_new(),EVP_CIPHER_CTX_free);
  constexpr std::array<unsigned char,12> nonce{};
  int out=0,tail=0;
  std::array<unsigned char,16> final{};
  bool good=ctx&&EVP_CipherInit_ex(ctx.get(),EVP_aes_256_gcm(),nullptr,key.data(),nonce.data(),encrypt?1:0)==1&&
    EVP_CipherUpdate(ctx.get(),nullptr,&out,aad.data(),static_cast<int>(aad.size()))==1&&
    EVP_CipherUpdate(ctx.get(),output.data(),&out,input.data(),static_cast<int>(n))==1&&out==static_cast<int>(n);
  if(good&&!encrypt)good=EVP_CIPHER_CTX_ctrl(ctx.get(),EVP_CTRL_GCM_SET_TAG,static_cast<int>(rdma_tag_bytes),const_cast<std::uint8_t*>(input.data()+n))==1;
  if(good)good=EVP_CipherFinal_ex(ctx.get(),final.data(),&tail)==1&&tail==0;
  if(good&&encrypt)good=EVP_CIPHER_CTX_ctrl(ctx.get(),EVP_CTRL_GCM_GET_TAG,static_cast<int>(rdma_tag_bytes),output.data()+n)==1;
  if(!good)OPENSSL_cleanse(output.data(),output.size());
  return good;
}
}
bool rdma_seal(std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,std::span<const std::uint8_t> plain,std::span<std::uint8_t> wire){return crypt(true,key,aad,plain,wire);}
bool rdma_open(std::span<const std::uint8_t> key,std::span<const std::uint8_t> aad,std::span<const std::uint8_t> wire,std::span<std::uint8_t> plain){return crypt(false,key,aad,wire,plain);}
}
