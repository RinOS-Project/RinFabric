// SPDX-License-Identifier: Apache-2.0
// OpenSSL may transitively include Windows headers. Keep std::min usable.
#if defined(_WIN32) && !defined(NOMINMAX)
#define NOMINMAX
#endif
#include <rinfabric/tls.hpp>
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/x509v3.h>
#include <array>
#include <algorithm>
#include <utility>
namespace rinfabric {
namespace {
using Ctx=std::unique_ptr<SSL_CTX,decltype(&SSL_CTX_free)>;
using Ssl=std::unique_ptr<SSL,decltype(&SSL_free)>;
bool valid_name(const std::string& s){
  return !s.empty() && s.size()<=253 && s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-")==std::string::npos;
}
bool path_ok(const std::string& s){return !s.empty() && s.find('\0')==std::string::npos;}
}
struct TlsStream::Impl {
  std::unique_ptr<TcpStream> tcp;
  Ctx ctx{nullptr,SSL_CTX_free};
  Ssl ssl{nullptr,SSL_free};
  TcpDeadline deadline;
  bool failed=false;
  std::function<bool()> read_maintenance;
  const std::function<bool()>* write_progress=nullptr;
  std::chrono::milliseconds write_interval{1000};
  std::chrono::milliseconds maintenance_interval{1000};
  IoStatus flush(){
    std::array<std::uint8_t,16384> buf{};
    auto* bio=SSL_get_wbio(ssl.get());
    while(BIO_ctrl_pending(bio)){
      if(tcp->cancelled())return IoStatus::error;
      int n=BIO_read(bio,buf.data(),static_cast<int>(buf.size()));
      if(n<=0) return IoStatus::error;
      auto bytes=std::span<const std::uint8_t>(buf.data(),static_cast<std::size_t>(n));
      auto status=write_progress?tcp->write_exact(bytes,*write_progress,write_interval):tcp->write_exact(bytes);
      if(status!=IoStatus::ok) return status;
    }
    return IoStatus::ok;
  }
  IoStatus feed(){
    std::array<std::uint8_t,16384> buf{};
    std::size_t n=0;
    IoStatus status;
    for(;;){
      const auto now=std::chrono::steady_clock::now();
      if(now>=deadline)return IoStatus::timeout;
      const auto slice=read_maintenance?std::min(deadline,now+maintenance_interval):deadline;
      tcp->set_deadline(slice);
      status=tcp->read_some(buf,n);
      tcp->set_deadline(deadline);
      if(status!=IoStatus::timeout||!read_maintenance||std::chrono::steady_clock::now()>=deadline)break;
      // A maintenance callback must not unwind through the transport or leave
      // a partially consumed TLS stream available for subsequent RPCs.
      try {
        if(!read_maintenance())return IoStatus::error;
      } catch (...) {
        return IoStatus::error;
      }
    }
    // TCP EOF without TLS close_notify is a truncation error.
    if(status==IoStatus::closed) return IoStatus::error;
    if(status!=IoStatus::ok) return status;
    return n && BIO_write(SSL_get_rbio(ssl.get()),buf.data(),static_cast<int>(n))==static_cast<int>(n)?IoStatus::ok:IoStatus::error;
  }
  template<class Call> IoStatus run(Call call){
    if(failed) return IoStatus::error;
    for(;;){
      if(tcp->cancelled()){failed=true;return IoStatus::error;}
      if(std::chrono::steady_clock::now()>=deadline){failed=true;return IoStatus::timeout;}
      ERR_clear_error();
      int ret=call();
      int error=ret>0?SSL_ERROR_NONE:SSL_get_error(ssl.get(),ret);
      auto status=flush();
      if(status!=IoStatus::ok){failed=true;return status;}
      if(tcp->cancelled()){failed=true;return IoStatus::error;}
      if(ret>0) return IoStatus::ok;
      if(error==SSL_ERROR_ZERO_RETURN){failed=true;return IoStatus::closed;}
      if(error==SSL_ERROR_WANT_READ) status=feed();
      else if(error==SSL_ERROR_WANT_WRITE) status=IoStatus::ok;
      else status=IoStatus::error;
      if(status!=IoStatus::ok){failed=true;return status;}
    }
  }
};
TlsStream::TlsStream(std::unique_ptr<Impl> p):impl_(std::move(p)){}
TlsStream::~TlsStream()=default;
void TlsStream::set_read_maintenance(std::function<bool()> callback){set_read_maintenance(std::move(callback),std::chrono::seconds(1));}
void TlsStream::set_read_maintenance(std::function<bool()> callback,std::chrono::milliseconds interval){
  impl_->maintenance_interval=std::clamp(interval,std::chrono::milliseconds(1),std::chrono::milliseconds(1000));
  impl_->read_maintenance=std::move(callback);
}
void TlsStream::set_deadline(TcpDeadline d){impl_->deadline=d;impl_->tcp->set_deadline(d);}
void TlsStream::set_cancellation(std::shared_ptr<const IoCancellation> token)noexcept{impl_->tcp->set_cancellation(std::move(token));}
bool TlsStream::export_peer_gdr_key(std::span<const std::uint8_t> header,std::span<std::uint8_t> key){
  constexpr char label[]="EXPORTER-RinFabric-peer-gdr-chacha20-poly1305-v1";
  return !impl_->failed&&header.size()==40&&key.size()==32&&
    SSL_export_keying_material(impl_->ssl.get(),key.data(),key.size(),label,sizeof(label)-1,header.data(),header.size(),1)==1;
}
bool TlsStream::export_peer_rdma_fragment_key(std::span<const std::uint8_t> header,std::uint32_t index,std::span<std::uint8_t> key){
  constexpr char label[]="EXPORTER-RinFabric-peer-rdma-fragment-v1";
  if(impl_->failed||header.size()!=40||key.size()!=32||index>=4)return false;
  std::array<std::uint8_t,44> context{};
  std::copy(header.begin(),header.end(),context.begin());
  for(unsigned i=0;i<4;++i)context[40+i]=static_cast<std::uint8_t>(index>>(24-8*i));
  return SSL_export_keying_material(impl_->ssl.get(),key.data(),key.size(),label,sizeof(label)-1,context.data(),context.size(),1)==1;
}
bool TlsStream::export_peer_rdma_key(std::span<const std::uint8_t> header,std::span<std::uint8_t> key){
  constexpr char label[]="EXPORTER-RinFabric-peer-rdma-v1";
  return !impl_->failed&&header.size()==40&&key.size()==32&&
    SSL_export_keying_material(impl_->ssl.get(),key.data(),key.size(),label,sizeof(label)-1,header.data(),header.size(),1)==1;
}
namespace {
constexpr unsigned char window_alpn[]={10,'r','f','-','w','i','n','d','o','w','2'};
// Prefer the peer-window extension while retaining the exact V12 offer.
constexpr unsigned char peer_window_alpn[]={10,'r','f','-','w','i','n','d','o','w','3',
  10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char cycle_window_alpn[]={10,'r','f','-','w','i','n','d','o','w','4',
  10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char batch_window_alpn[]={10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char adaptive_tile_alpn[]={10,'r','f','-','w','i','n','d','o','w','6',
  10,'r','f','-','w','i','n','d','o','w','5',10,'r','f','-','w','i','n','d','o','w','4',
  10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char adaptive_batch_alpn[]={10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char direct_peer_alpn[]={10,'r','f','-','w','i','n','d','o','w','8',
  10,'r','f','-','w','i','n','d','o','w','7',10,'r','f','-','w','i','n','d','o','w','6',
  10,'r','f','-','w','i','n','d','o','w','5',10,'r','f','-','w','i','n','d','o','w','4',
  10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char direct_reuse_alpn[]={10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char direct_batch_alpn[]={10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char direct_cycle_alpn[]={10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char cycle_stage_alpn[]={10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char gpu_reduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char direct_scatter_alpn[]={10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char scatter_parallel_alpn[]={10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char direct_gather_alpn[]={10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char direct_allreduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char ring_allreduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char tree_allreduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char topology_alpn[]={10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char narrow_reduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char narrow_direct_alpn[]={10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char narrow_partial_alpn[]={10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char fp8_reduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char fp8_direct_alpn[]={10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char fp8_partial_alpn[]={10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char fp64_reduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char extrema_alpn[]={10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char narrow_extrema_alpn[]={10,'r','f','-','w','i','n','d','o','w','T',
  10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char arithmetic_alpn[]={10,'r','f','-','w','i','n','d','o','w','U',
  10,'r','f','-','w','i','n','d','o','w','T',
  10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char narrow_arithmetic_alpn[]={10,'r','f','-','w','i','n','d','o','w','V',
  10,'r','f','-','w','i','n','d','o','w','U',
  10,'r','f','-','w','i','n','d','o','w','T',
  10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char integer_reduce_alpn[]={10,'r','f','-','w','i','n','d','o','w','W',
  10,'r','f','-','w','i','n','d','o','w','V',
  10,'r','f','-','w','i','n','d','o','w','U',
  10,'r','f','-','w','i','n','d','o','w','T',
  10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char integer_average_alpn[]={10,'r','f','-','w','i','n','d','o','w','X',
  10,'r','f','-','w','i','n','d','o','w','W',
  10,'r','f','-','w','i','n','d','o','w','V',
  10,'r','f','-','w','i','n','d','o','w','U',
  10,'r','f','-','w','i','n','d','o','w','T',
  10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char integer_topology_alpn[]={10,'r','f','-','w','i','n','d','o','w','Y',
  10,'r','f','-','w','i','n','d','o','w','X',
  10,'r','f','-','w','i','n','d','o','w','W',
  10,'r','f','-','w','i','n','d','o','w','V',
  10,'r','f','-','w','i','n','d','o','w','U',
  10,'r','f','-','w','i','n','d','o','w','T',
  10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
constexpr unsigned char float_topology_alpn[]={10,'r','f','-','w','i','n','d','o','w','Z',
  10,'r','f','-','w','i','n','d','o','w','Y',
  10,'r','f','-','w','i','n','d','o','w','X',
  10,'r','f','-','w','i','n','d','o','w','W',
  10,'r','f','-','w','i','n','d','o','w','V',
  10,'r','f','-','w','i','n','d','o','w','U',
  10,'r','f','-','w','i','n','d','o','w','T',
  10,'r','f','-','w','i','n','d','o','w','S',
  10,'r','f','-','w','i','n','d','o','w','R',
  10,'r','f','-','w','i','n','d','o','w','Q',
  10,'r','f','-','w','i','n','d','o','w','P',
  10,'r','f','-','w','i','n','d','o','w','O',
  10,'r','f','-','w','i','n','d','o','w','N',
  10,'r','f','-','w','i','n','d','o','w','M',
  10,'r','f','-','w','i','n','d','o','w','L',
  10,'r','f','-','w','i','n','d','o','w','K',
  10,'r','f','-','w','i','n','d','o','w','J',
  10,'r','f','-','w','i','n','d','o','w','I',
  10,'r','f','-','w','i','n','d','o','w','H',
  10,'r','f','-','w','i','n','d','o','w','G',
  10,'r','f','-','w','i','n','d','o','w','F',
  10,'r','f','-','w','i','n','d','o','w','E',
  10,'r','f','-','w','i','n','d','o','w','D',
  10,'r','f','-','w','i','n','d','o','w','C',
  10,'r','f','-','w','i','n','d','o','w','B',
  10,'r','f','-','w','i','n','d','o','w','A',
  10,'r','f','-','w','i','n','d','o','w','9',
  10,'r','f','-','w','i','n','d','o','w','8',10,'r','f','-','w','i','n','d','o','w','7',
  10,'r','f','-','w','i','n','d','o','w','6',10,'r','f','-','w','i','n','d','o','w','5',
  10,'r','f','-','w','i','n','d','o','w','4',10,'r','f','-','w','i','n','d','o','w','3',10,'r','f','-','w','i','n','d','o','w','2'};
struct WindowOffer {const unsigned char* data;unsigned int size;};
constexpr WindowOffer window_offers[]={
  {window_alpn,sizeof(window_alpn)},{peer_window_alpn,sizeof(peer_window_alpn)},
  {cycle_window_alpn,sizeof(cycle_window_alpn)},{batch_window_alpn,sizeof(batch_window_alpn)},{adaptive_tile_alpn,sizeof(adaptive_tile_alpn)},{adaptive_batch_alpn,sizeof(adaptive_batch_alpn)},{direct_peer_alpn,sizeof(direct_peer_alpn)},{direct_reuse_alpn,sizeof(direct_reuse_alpn)},{direct_batch_alpn,sizeof(direct_batch_alpn)},{direct_cycle_alpn,sizeof(direct_cycle_alpn)},{cycle_stage_alpn,sizeof(cycle_stage_alpn)},{gpu_reduce_alpn,sizeof(gpu_reduce_alpn)},{direct_scatter_alpn,sizeof(direct_scatter_alpn)},{scatter_parallel_alpn,sizeof(scatter_parallel_alpn)},{direct_gather_alpn,sizeof(direct_gather_alpn)},{direct_allreduce_alpn,sizeof(direct_allreduce_alpn)},{ring_allreduce_alpn,sizeof(ring_allreduce_alpn)},{tree_allreduce_alpn,sizeof(tree_allreduce_alpn)},{topology_alpn,sizeof(topology_alpn)},{narrow_reduce_alpn,sizeof(narrow_reduce_alpn)},{narrow_direct_alpn,sizeof(narrow_direct_alpn)},{narrow_partial_alpn,sizeof(narrow_partial_alpn)},{fp8_reduce_alpn,sizeof(fp8_reduce_alpn)},{fp8_direct_alpn,sizeof(fp8_direct_alpn)},{fp8_partial_alpn,sizeof(fp8_partial_alpn)},{fp64_reduce_alpn,sizeof(fp64_reduce_alpn)},{extrema_alpn,sizeof(extrema_alpn)},{narrow_extrema_alpn,sizeof(narrow_extrema_alpn)},{arithmetic_alpn,sizeof(arithmetic_alpn)},{narrow_arithmetic_alpn,sizeof(narrow_arithmetic_alpn)},{integer_reduce_alpn,sizeof(integer_reduce_alpn)},{integer_average_alpn,sizeof(integer_average_alpn)},{integer_topology_alpn,sizeof(integer_topology_alpn)},{float_topology_alpn,sizeof(float_topology_alpn)}};
int select_window_alpn(SSL*,const unsigned char** out,unsigned char* outlen,
    const unsigned char* in,unsigned int inlen,void* arg){
  unsigned char* selected=nullptr;
  const auto& offer=*static_cast<const WindowOffer*>(arg);
  if(SSL_select_next_proto(&selected,outlen,offer.data,offer.size,in,inlen)!=OPENSSL_NPN_NEGOTIATED)
    return SSL_TLSEXT_ERR_NOACK;
  *out=selected;return SSL_TLSEXT_ERR_OK;
}
}
bool TlsStream::distributed_window()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==sizeof(window_alpn)-1&&p&&std::equal(p,p+n,window_alpn+1))||distributed_peer_window();
}
bool TlsStream::distributed_peer_window()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==peer_window_alpn[0]&&p&&std::equal(p,p+n,peer_window_alpn+1))||distributed_cycle_window();
}
bool TlsStream::distributed_cycle_window()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==cycle_window_alpn[0]&&p&&std::equal(p,p+n,cycle_window_alpn+1))||distributed_batch_window();
}
bool TlsStream::distributed_batch_window()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==batch_window_alpn[0]&&p&&std::equal(p,p+n,batch_window_alpn+1))||distributed_adaptive_tile();
}
bool TlsStream::distributed_adaptive_tile()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==adaptive_tile_alpn[0]&&p&&std::equal(p,p+n,adaptive_tile_alpn+1))||distributed_adaptive_batch();
}
bool TlsStream::distributed_adaptive_batch()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==adaptive_batch_alpn[0]&&p&&std::equal(p,p+n,adaptive_batch_alpn+1))||distributed_direct_peer();
}
bool TlsStream::distributed_direct_peer()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==direct_peer_alpn[0]&&p&&std::equal(p,p+n,direct_peer_alpn+1))||distributed_direct_reuse();
}
bool TlsStream::distributed_direct_reuse()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==direct_reuse_alpn[0]&&p&&std::equal(p,p+n,direct_reuse_alpn+1))||distributed_direct_batch();
}
bool TlsStream::distributed_direct_batch()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==direct_batch_alpn[0]&&p&&std::equal(p,p+n,direct_batch_alpn+1))||distributed_direct_cycle();
}
bool TlsStream::distributed_direct_cycle()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==direct_cycle_alpn[0]&&p&&std::equal(p,p+n,direct_cycle_alpn+1))||distributed_cycle_stage();
}
bool TlsStream::distributed_cycle_stage()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==cycle_stage_alpn[0]&&p&&std::equal(p,p+n,cycle_stage_alpn+1))||distributed_gpu_reduce();
}
bool TlsStream::distributed_gpu_reduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==gpu_reduce_alpn[0]&&p&&std::equal(p,p+n,gpu_reduce_alpn+1))||distributed_direct_scatter();
}
bool TlsStream::distributed_direct_scatter()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==direct_scatter_alpn[0]&&p&&std::equal(p,p+n,direct_scatter_alpn+1))||distributed_scatter_parallel();
}
bool TlsStream::distributed_scatter_parallel()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==scatter_parallel_alpn[0]&&p&&std::equal(p,p+n,scatter_parallel_alpn+1))||distributed_direct_gather();
}
bool TlsStream::distributed_direct_gather()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==direct_gather_alpn[0]&&p&&std::equal(p,p+n,direct_gather_alpn+1))||distributed_direct_allreduce();
}
bool TlsStream::distributed_direct_allreduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==direct_allreduce_alpn[0]&&p&&std::equal(p,p+n,direct_allreduce_alpn+1))||distributed_ring_allreduce();
}
bool TlsStream::distributed_ring_allreduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==ring_allreduce_alpn[0]&&p&&std::equal(p,p+n,ring_allreduce_alpn+1))||distributed_tree_allreduce();
}
bool TlsStream::distributed_tree_allreduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==tree_allreduce_alpn[0]&&p&&std::equal(p,p+n,tree_allreduce_alpn+1))||distributed_topology();
}
bool TlsStream::distributed_topology()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==topology_alpn[0]&&p&&std::equal(p,p+n,topology_alpn+1))||distributed_narrow_reduce();
}
bool TlsStream::distributed_narrow_reduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==narrow_reduce_alpn[0]&&p&&std::equal(p,p+n,narrow_reduce_alpn+1))||distributed_narrow_direct();
}
bool TlsStream::distributed_narrow_direct()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==narrow_direct_alpn[0]&&p&&std::equal(p,p+n,narrow_direct_alpn+1))||distributed_narrow_partial();
}
bool TlsStream::distributed_float_topology()const noexcept{
  if(!impl_||!impl_->ssl)return false;
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return n==float_topology_alpn[0]&&p&&std::equal(p,p+n,float_topology_alpn+1);
}
bool TlsStream::distributed_integer_topology()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==integer_topology_alpn[0]&&p&&std::equal(p,p+n,integer_topology_alpn+1))||distributed_float_topology();
}
bool TlsStream::distributed_integer_average()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==integer_average_alpn[0]&&p&&std::equal(p,p+n,integer_average_alpn+1))||distributed_integer_topology();
}
bool TlsStream::distributed_integer_reduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==integer_reduce_alpn[0]&&p&&std::equal(p,p+n,integer_reduce_alpn+1))||distributed_integer_average();
}
bool TlsStream::distributed_narrow_arithmetic()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==narrow_arithmetic_alpn[0]&&p&&std::equal(p,p+n,narrow_arithmetic_alpn+1))||distributed_integer_reduce();
}
bool TlsStream::distributed_arithmetic()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==arithmetic_alpn[0]&&p&&std::equal(p,p+n,arithmetic_alpn+1))||distributed_narrow_arithmetic();
}
bool TlsStream::distributed_narrow_extrema()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==narrow_extrema_alpn[0]&&p&&std::equal(p,p+n,narrow_extrema_alpn+1))||distributed_arithmetic();
}
bool TlsStream::distributed_extrema()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==extrema_alpn[0]&&p&&std::equal(p,p+n,extrema_alpn+1))||distributed_narrow_extrema();
}
bool TlsStream::distributed_fp64_reduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==fp64_reduce_alpn[0]&&p&&std::equal(p,p+n,fp64_reduce_alpn+1))||distributed_extrema();
}
bool TlsStream::distributed_fp8_partial()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==fp8_partial_alpn[0]&&p&&std::equal(p,p+n,fp8_partial_alpn+1))||distributed_fp64_reduce();
}
bool TlsStream::distributed_fp8_direct()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==fp8_direct_alpn[0]&&p&&std::equal(p,p+n,fp8_direct_alpn+1))||distributed_fp8_partial();
}
bool TlsStream::distributed_fp8_reduce()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==fp8_reduce_alpn[0]&&p&&std::equal(p,p+n,fp8_reduce_alpn+1))||distributed_fp8_direct();
}
bool TlsStream::distributed_narrow_partial()const noexcept{
  const unsigned char* p=nullptr;unsigned int n=0;
  SSL_get0_alpn_selected(impl_->ssl.get(),&p,&n);
  return (n==narrow_partial_alpn[0]&&p&&std::equal(p,p+n,narrow_partial_alpn+1))||distributed_fp8_reduce();
}
std::unique_ptr<TlsStream> TlsStream::authenticate(std::unique_ptr<TcpStream> tcp,const TlsConfig& cfg,TcpDeadline deadline,IoStatus& status){
  return authenticate(std::move(tcp),cfg,deadline,status,{},std::chrono::seconds(1));
}
std::unique_ptr<TlsStream> TlsStream::authenticate(std::unique_ptr<TcpStream> tcp,const TlsConfig& cfg,TcpDeadline deadline,IoStatus& status,std::function<bool()> progress,std::chrono::milliseconds interval){
  status=IoStatus::error;
  if(!tcp || !valid_name(cfg.peer_dns_name) || !path_ok(cfg.ca_file) || !path_ok(cfg.certificate_file) || !path_ok(cfg.key_file)) return {};
  auto p=std::make_unique<Impl>(); p->tcp=std::move(tcp); p->deadline=deadline; p->tcp->set_deadline(deadline);
  p->ctx.reset(SSL_CTX_new(TLS_method()));
  if(!p->ctx || SSL_CTX_set_min_proto_version(p->ctx.get(),TLS1_3_VERSION)!=1) return {};
  SSL_CTX_set_verify(p->ctx.get(),SSL_VERIFY_PEER|SSL_VERIFY_FAIL_IF_NO_PEER_CERT,nullptr);
  SSL_CTX_set_verify_depth(p->ctx.get(),8);
  SSL_CTX_set_options(p->ctx.get(),SSL_OP_NO_TICKET);
  SSL_CTX_set_session_cache_mode(p->ctx.get(),SSL_SESS_CACHE_OFF);
  if(SSL_CTX_set_num_tickets(p->ctx.get(),0)!=1 ||
     SSL_CTX_load_verify_locations(p->ctx.get(),cfg.ca_file.c_str(),nullptr)!=1 ||
     SSL_CTX_use_certificate_chain_file(p->ctx.get(),cfg.certificate_file.c_str())!=1 ||
     SSL_CTX_use_PrivateKey_file(p->ctx.get(),cfg.key_file.c_str(),SSL_FILETYPE_PEM)!=1 ||
     SSL_CTX_check_private_key(p->ctx.get())!=1) return {};
  const auto& offer=window_offers[cfg.distributed_peer_window?(cfg.distributed_cycle_window?(cfg.distributed_batch_window?(cfg.distributed_adaptive_tile?(cfg.distributed_adaptive_batch?(cfg.distributed_direct_peer?(cfg.distributed_direct_reuse?(cfg.distributed_direct_batch?(cfg.distributed_direct_cycle?(cfg.distributed_cycle_stage?(cfg.distributed_gpu_reduce?(cfg.distributed_direct_scatter?(cfg.distributed_scatter_parallel?(cfg.distributed_direct_gather?(cfg.distributed_direct_allreduce?(cfg.distributed_ring_allreduce?(cfg.distributed_tree_allreduce?(cfg.distributed_topology?(cfg.distributed_narrow_reduce?(cfg.distributed_narrow_direct?(cfg.distributed_narrow_partial?(cfg.distributed_fp8_reduce?(cfg.distributed_fp8_direct?(cfg.distributed_fp8_partial?(cfg.distributed_fp64_reduce?(cfg.distributed_extrema?(cfg.distributed_narrow_extrema?(cfg.distributed_arithmetic?(cfg.distributed_narrow_arithmetic?(cfg.distributed_integer_reduce?(cfg.distributed_integer_average?(cfg.distributed_integer_topology?(cfg.distributed_float_topology?33:32):31):30):29):28):27):26):25):24):23):22):21):20):19):18):17):16):15):14):13):12):11):10):9):8):7):6):5):4):3):2):1):0];
  if(cfg.distributed_window&&cfg.role==TlsRole::server)SSL_CTX_set_alpn_select_cb(p->ctx.get(),select_window_alpn,const_cast<WindowOffer*>(&offer));
  p->ssl.reset(SSL_new(p->ctx.get())); if(!p->ssl) return {};
  if(cfg.distributed_window&&cfg.role==TlsRole::client&&SSL_set_alpn_protos(p->ssl.get(),offer.data,offer.size)!=0)return {};
  auto* param=SSL_get0_param(p->ssl.get());
  X509_VERIFY_PARAM_set_hostflags(param,X509_CHECK_FLAG_NO_WILDCARDS|X509_CHECK_FLAG_NEVER_CHECK_SUBJECT);
  if(SSL_set1_host(p->ssl.get(),cfg.peer_dns_name.c_str())!=1) return {};
  BIO* in=BIO_new(BIO_s_mem()); BIO* out=BIO_new(BIO_s_mem());
  if(!in || !out){BIO_free(in);BIO_free(out);return {};}
  BIO_set_mem_eof_return(in,-1); SSL_set_bio(p->ssl.get(),in,out);
  if(cfg.role==TlsRole::client){
    if(SSL_set_tlsext_host_name(p->ssl.get(),cfg.peer_dns_name.c_str())!=1) return {};
    SSL_set_connect_state(p->ssl.get());
  }else SSL_set_accept_state(p->ssl.get());
  p->maintenance_interval=std::clamp(interval,std::chrono::milliseconds(1),std::chrono::milliseconds(1000));
  p->read_maintenance=std::move(progress);
  if(p->read_maintenance){p->write_progress=&p->read_maintenance;p->write_interval=p->maintenance_interval;}
  status=p->run([&]{return SSL_do_handshake(p->ssl.get());});
  p->write_progress=nullptr;
  p->read_maintenance={};
  p->maintenance_interval=std::chrono::seconds(1);
  if(status!=IoStatus::ok) return {};
  auto* cert=SSL_get1_peer_certificate(p->ssl.get());
  bool verified=cert && SSL_get_verify_result(p->ssl.get())==X509_V_OK;
  X509_free(cert);
  if(!verified){status=IoStatus::error;return {};}
  return std::unique_ptr<TlsStream>(new TlsStream(std::move(p)));
}
TlsExchangeResult TlsStream::exchange_exact(std::span<const std::span<const std::uint8_t>> outgoing,std::span<std::uint8_t> incoming){
  auto& p=*impl_;
  TlsExchangeResult result{};
  auto fail=[&](IoStatus status){p.failed=true;result.status=status;return result;};
  if(p.failed)return result;
  std::size_t total=0;
  if(outgoing.size()>tls_exchange_span_limit||incoming.size()>tls_exchange_byte_limit||p.read_maintenance)
    return fail(IoStatus::invalid_frame);
  for(auto part:outgoing){
    if(part.size()>tls_exchange_byte_limit-total)return fail(IoStatus::invalid_frame);
    total+=part.size();
  }
  constexpr std::size_t record=16384,encrypted_limit=4*record;
  std::array<std::uint8_t,record> encrypted_out{},encrypted_in{};
  std::size_t out_at=0,out_size=0,part=0,offset=0;
  auto* rbio=SSL_get_rbio(p.ssl.get());auto* wbio=SSL_get_wbio(p.ssl.get());
  bool need_input=false;
  // Never leave an outstanding SSL_write retry while calling SSL_read.
  // With the authenticated TLS 1.3 memory BIO configuration, normal
  // application writes complete without WANT_READ/WANT_WRITE; unexpected
  // write retry or renegotiation-like states fail closed.
  auto pending_out=[&](){return out_size-out_at+static_cast<std::size_t>(BIO_ctrl_pending(wbio));};
  for(;;){
    if(p.tcp->cancelled())return fail(IoStatus::error);
    if(std::chrono::steady_clock::now()>=p.deadline)return fail(IoStatus::timeout);
    if(pending_out()>encrypted_limit||BIO_ctrl_pending(rbio)>encrypted_limit)return fail(IoStatus::error);
    bool progress=false;
    // Flush at most one encrypted chunk without blocking the receive side.
    if(out_at==out_size&&BIO_ctrl_pending(wbio)){
      int n=BIO_read(wbio,encrypted_out.data(),static_cast<int>(encrypted_out.size()));
      if(n<=0)return fail(IoStatus::error);
      out_at=0;out_size=static_cast<std::size_t>(n);progress=true;
    }
    if(out_at<out_size){
      std::size_t n=0;auto rc=p.tcp->try_write(std::span<const std::uint8_t>(encrypted_out).subspan(out_at,out_size-out_at),n);
      if(rc!=IoStatus::ok)return fail(rc);
      out_at+=n;progress=progress||n!=0;
    }
    if(result.received<incoming.size()&&need_input){
      std::size_t n=0;auto rc=p.tcp->try_read(encrypted_in,n);
      if(rc!=IoStatus::ok)return fail(rc==IoStatus::closed?IoStatus::error:rc);
      if(n){
        if(n>encrypted_limit-BIO_ctrl_pending(rbio)||
           BIO_write(rbio,encrypted_in.data(),static_cast<int>(n))!=static_cast<int>(n))return fail(IoStatus::error);
        need_input=false;progress=true;
      }
    }
    // Receive progress must not depend on the outgoing socket draining:
    // both peers can be backpressured simultaneously. Application writes
    // below leave room for control output; unexpected overflow fails closed.
    if(result.received<incoming.size()&&!need_input){
      std::size_t n=0;ERR_clear_error();
      auto dest=incoming.subspan(result.received,std::min(record,incoming.size()-result.received));
      const int ret=SSL_read_ex(p.ssl.get(),dest.data(),dest.size(),&n);
      const int err=ret>0?SSL_ERROR_NONE:SSL_get_error(p.ssl.get(),ret);
      if(ret>0){
        if(!n||n>dest.size())return fail(IoStatus::error);
        result.received+=n;progress=true;
      }else if(err==SSL_ERROR_WANT_READ)need_input=true;
      else return fail(err==SSL_ERROR_ZERO_RETURN?IoStatus::closed:IoStatus::error);
    }
    while(part<outgoing.size()&&offset==outgoing[part].size()){++part;offset=0;}
    // Bound encrypted backlog independently of the caller's plaintext size.
    if(part<outgoing.size()&&pending_out()<=record-512){
      const auto src=outgoing[part].subspan(offset,std::min(record,outgoing[part].size()-offset));
      std::size_t n=0;ERR_clear_error();
      const int ret=SSL_write_ex(p.ssl.get(),src.data(),src.size(),&n);
      if(ret<=0||!n||n>src.size())return fail(IoStatus::error);
      offset+=n;result.accepted+=n;progress=true;
    }
    if(pending_out()>encrypted_limit||BIO_ctrl_pending(rbio)>encrypted_limit)return fail(IoStatus::error);
    if(result.accepted==total&&result.received==incoming.size()&&!pending_out()){
      if(p.tcp->cancelled())return fail(IoStatus::error);
      result.status=IoStatus::ok;return result;
    }
    if(!progress){
      const bool reading=result.received<incoming.size()&&need_input;
      const bool writing=pending_out()!=0;
      if(!reading&&!writing)return fail(IoStatus::error);
      auto rc=p.tcp->wait_io(reading,writing);if(rc!=IoStatus::ok)return fail(rc);
    }
  }
}
IoStatus TlsStream::read_exact(std::span<std::uint8_t> b){
  if(impl_->tcp->cancelled()){impl_->failed=true;return IoStatus::error;}
  while(!b.empty()){
    std::size_t n=0;
    auto status=impl_->run([&]{return SSL_read_ex(impl_->ssl.get(),b.data(),std::min<std::size_t>(b.size(),16384),&n);});
    if(status!=IoStatus::ok) return status;
    if(!n){impl_->failed=true;return IoStatus::error;}
    b=b.subspan(n);
  }
  return IoStatus::ok;
}
IoStatus TlsStream::write_exact(std::span<const std::uint8_t> bytes,const std::function<bool()>& progress,std::chrono::milliseconds interval){
  // Stack guard also removes the borrowed callback on exceptional exit.
  struct Clear {Impl& p;~Clear(){p.write_progress=nullptr;}} clear{*impl_};
  impl_->write_progress=&progress;impl_->write_interval=interval;
  return write_exact(bytes);
}
IoStatus TlsStream::write_exact(std::span<const std::uint8_t> b){
  if(impl_->tcp->cancelled()){impl_->failed=true;return IoStatus::error;}
  while(!b.empty()){
    std::size_t n=0;
    auto status=impl_->run([&]{return SSL_write_ex(impl_->ssl.get(),b.data(),std::min<std::size_t>(b.size(),16384),&n);});
    if(status!=IoStatus::ok) return status;
    if(!n){impl_->failed=true;return IoStatus::error;}
    b=b.subspan(n);
  }
  return IoStatus::ok;
}
}
