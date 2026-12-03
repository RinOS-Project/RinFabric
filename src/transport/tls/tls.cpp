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
  IoStatus flush(){
    std::array<std::uint8_t,16384> buf{};
    auto* bio=SSL_get_wbio(ssl.get());
    while(BIO_ctrl_pending(bio)){
      int n=BIO_read(bio,buf.data(),static_cast<int>(buf.size()));
      if(n<=0) return IoStatus::error;
      auto status=tcp->write_exact(std::span<const std::uint8_t>(buf.data(),static_cast<std::size_t>(n)));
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
      const auto slice=read_maintenance?std::min(deadline,now+std::chrono::seconds(1)):deadline;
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
      if(std::chrono::steady_clock::now()>=deadline){failed=true;return IoStatus::timeout;}
      ERR_clear_error();
      int ret=call();
      int error=ret>0?SSL_ERROR_NONE:SSL_get_error(ssl.get(),ret);
      auto status=flush();
      if(status!=IoStatus::ok){failed=true;return status;}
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
void TlsStream::set_read_maintenance(std::function<bool()> callback){impl_->read_maintenance=std::move(callback);}
void TlsStream::set_deadline(TcpDeadline d){impl_->deadline=d;impl_->tcp->set_deadline(d);}
std::unique_ptr<TlsStream> TlsStream::authenticate(std::unique_ptr<TcpStream> tcp,const TlsConfig& cfg,TcpDeadline deadline,IoStatus& status){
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
  p->ssl.reset(SSL_new(p->ctx.get())); if(!p->ssl) return {};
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
  status=p->run([&]{return SSL_do_handshake(p->ssl.get());});
  if(status!=IoStatus::ok) return {};
  auto* cert=SSL_get1_peer_certificate(p->ssl.get());
  bool verified=cert && SSL_get_verify_result(p->ssl.get())==X509_V_OK;
  X509_free(cert);
  if(!verified){status=IoStatus::error;return {};}
  return std::unique_ptr<TlsStream>(new TlsStream(std::move(p)));
}
IoStatus TlsStream::read_exact(std::span<std::uint8_t> b){
  while(!b.empty()){
    std::size_t n=0;
    auto status=impl_->run([&]{return SSL_read_ex(impl_->ssl.get(),b.data(),std::min<std::size_t>(b.size(),16384),&n);});
    if(status!=IoStatus::ok) return status;
    if(!n){impl_->failed=true;return IoStatus::error;}
    b=b.subspan(n);
  }
  return IoStatus::ok;
}
IoStatus TlsStream::write_exact(std::span<const std::uint8_t> b){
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
