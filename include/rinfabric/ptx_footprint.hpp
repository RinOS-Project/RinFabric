// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/bounded_kernel.hpp>
#include <optional>
namespace rinfabric {
namespace ptx_proof_detail {
enum class Type {none,u32,u64,f32,pred};
enum class Value {none,block,width,thread,block_base,index,count,dst,src,
                  offset,dst_address,src_address,guard,float_data,bit_data};
struct Register {std::string_view name;Type type=Type::none;Value value=Value::none;};
// Restricted straight-line abstract interpreter. The only control edge
// is a verified out-of-bounds branch to the terminal return.
class Proof {
  std::string_view text_;
  std::array<Register,64> regs_{};
  std::size_t used_=0;
  std::array<std::string_view,3> params_{};
  std::string_view entry_,exit_;
  bool guarded_=false,read_src_=false,wrote_dst_=false;
  std::string_view take(){return bounded_detail::token(text_);}
  std::string_view peek()const{auto t=text_;return bounded_detail::token(t);}
  bool expect(std::string_view t){return take()==t;}
  static bool name(std::string_view s,bool reg=false){
    if(reg){if(!s.starts_with("%"))return false;s.remove_prefix(1);}
    if(s.empty()||s.size()>63)return false;
    auto letter=[](char c){return (c>='a'&&c<='z')||(c>='A'&&c<='Z')||c=='_';};
    if(!letter(s.front()))return false;
    for(char c:s)if(!letter(c)&&!(c>='0'&&c<='9'))return false;
    // Register spellings are deliberately restricted to ordinary
    // compiler-style numbered registers or the private rf namespace.
    if(reg&&!s.starts_with("rf_")){
      auto p=s.starts_with("rd")?2u:1u;
      if(s[0]!='r'&&s[0]!='f'&&s[0]!='p')return false;
      if(s.size()<=p)return false;
      for(char c:s.substr(p))if(c<'0'||c>'9')return false;
    }
    return true;
  }
  Register* lookup(std::string_view n){
    for(std::size_t i=0;i<used_;++i)if(regs_[i].name==n)return &regs_[i];
    return nullptr;
  }
  Value value(std::string_view n,Type t){
    auto* r=lookup(n);return r&&r->type==t?r->value:Value::none;
  }
  bool put(std::string_view n,Type t,Value v){
    auto* r=lookup(n);if(!r||r->type!=t||v==Value::none)return false;
    r->value=v;return true;
  }
  static bool pair(Value a,Value b,Value x,Value y){
    return (a==x&&b==y)||(a==y&&b==x);
  }
  bool finish(){return expect(";");}
  bool parameter(std::size_t i,std::string_view type){
    if(!expect(".param")||!expect(type))return false;
    auto n=take();if(!name(n)||n==entry_)return false;
    for(std::size_t j=0;j<i;++j)if(params_[j]==n)return false;
    params_[i]=n;return true;
  }
  bool declaration(){
    if(!expect(".reg"))return false;
    auto t=take();Type ty=Type::none;
    if(t==".b32"||t==".u32")ty=Type::u32;
    else if(t==".b64"||t==".u64")ty=Type::u64;
    else if(t==".f32")ty=Type::f32;
    else if(t==".pred")ty=Type::pred;
    else return false;
    // Explicit declarations only. Register families remain supported
    // through the existing complete-template proof.
    for(;;){
      auto n=take();
      if(!name(n,true)||lookup(n)||used_==regs_.size())return false;
      regs_[used_++]={n,ty,Value::none};
      auto sep=take();if(sep==";")return true;if(sep!=",")return false;
    }
  }
  bool instruction(){
    auto op=take();
    if(op=="@"){
      if(guarded_)return false;
      auto p=take();
      if(value(p,Type::pred)!=Value::guard||!expect("bra"))return false;
      exit_=take();
      if(!name(exit_)||exit_==entry_)return false;
      for(auto n:params_)if(n==exit_)return false;
      guarded_=true;return finish();
    }
    if(op=="ld.param.u64"||op=="ld.param.u32"){
      auto d=take();if(!expect(",")||!expect("["))return false;
      auto p=take();if(!expect("]")||!finish())return false;
      if(op=="ld.param.u32")return p==params_[2]&&put(d,Type::u32,Value::count);
      return put(d,Type::u64,p==params_[0]?Value::dst:p==params_[1]?Value::src:Value::none);
    }
    if(op=="mov.u32"){
      auto d=take();if(!expect(","))return false;
      auto a=take();if(!finish())return false;
      auto v=a=="%ctaid.x"?Value::block:a=="%ntid.x"?Value::width:
             a=="%tid.x"?Value::thread:value(a,Type::u32);
      return put(d,Type::u32,v);
    }
    if(op=="mad.lo.u32"||op=="mul.lo.u32"||op=="add.u32"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u32);if(!expect(","))return false;
      auto b=value(take(),Type::u32);
      Value v=Value::none;
      if(op=="mad.lo.u32"){
        if(!expect(","))return false;
        auto c=value(take(),Type::u32);
        if(pair(a,b,Value::block,Value::width)&&c==Value::thread)v=Value::index;
      }else if(op=="mul.lo.u32"&&pair(a,b,Value::block,Value::width))v=Value::block_base;
      else if(op=="add.u32"&&pair(a,b,Value::block_base,Value::thread))v=Value::index;
      return finish()&&put(d,Type::u32,v);
    }
    if(op=="setp.ge.u32"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u32);if(!expect(","))return false;
      auto b=value(take(),Type::u32);
      return finish()&&a==Value::index&&b==Value::count&&put(d,Type::pred,Value::guard);
    }
    if(op=="mul.wide.u32"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u32);if(!expect(",")||!expect("4")||!finish())return false;
      return a==Value::index&&put(d,Type::u64,Value::offset);
    }
    if(op=="add.u64"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u64);if(!expect(","))return false;
      auto b=value(take(),Type::u64);
      auto v=pair(a,b,Value::dst,Value::offset)?Value::dst_address:
             pair(a,b,Value::src,Value::offset)?Value::src_address:Value::none;
      return finish()&&put(d,Type::u64,v);
    }
    if(op=="ld.global.f32"||op=="ld.global.b32"||op=="ld.global.u32"){
      if(!guarded_)return false;
      auto d=take();if(!expect(",")||!expect("["))return false;
      auto a=value(take(),Type::u64);
      if((a!=Value::src_address&&a!=Value::dst_address)||!expect("]")||!finish())return false;
      if(a==Value::src_address)read_src_=true;
      return op=="ld.global.f32"?put(d,Type::f32,Value::float_data):put(d,Type::u32,Value::bit_data);
    }
    if(op=="add.rn.f32"||op=="mul.rn.f32"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::f32);if(!expect(","))return false;
      auto b=value(take(),Type::f32);
      return finish()&&a==Value::float_data&&b==Value::float_data&&put(d,Type::f32,Value::float_data);
    }
    if(op=="st.global.f32"||op=="st.global.b32"||op=="st.global.u32"){
      if(!guarded_||!expect("["))return false;
      auto a=value(take(),Type::u64);if(a!=Value::dst_address||!expect("]")||!expect(","))return false;
      auto v=op=="st.global.f32"?value(take(),Type::f32):value(take(),Type::u32);
      if(v!=(op=="st.global.f32"?Value::float_data:Value::bit_data)||!finish())return false;
      wrote_dst_=true;return true;
    }
    return false;
  }
public:
  explicit Proof(std::string_view text):text_(text){}
  std::optional<std::string_view> run(){
    if(text_.size()>8192||!expect(".version")||!expect("6.0")||
       !expect(".target")||!expect("sm_50")||!expect(".address_size")||!expect("64")||
       !expect(".visible")||!expect(".entry"))return {};
    entry_=take();
    if(!name(entry_)||!expect("(")||!parameter(0,".u64")||!expect(",")||
       !parameter(1,".u64")||!expect(",")||!parameter(2,".u32")||
       !expect(")")||!expect("{"))return {};
    while(peek()==".reg")if(!declaration())return {};
    for(unsigned n=0;n<128;++n){
      if(guarded_&&peek()==exit_){
        if(!expect(exit_)||!expect(":")||!expect("ret")||!finish()||
           !expect("}")||!take().empty()||!read_src_||!wrote_dst_)return {};
        return entry_;
      }
      if(!instruction())return {};
    }
    return {};
  }
};
}
// Returns the single proved entry name, borrowed from the supplied source.
// The proof assumes the same launch/interval checks as the fixed profiles.
inline std::optional<std::string_view> prove_bounded_elementwise_ptx(std::string_view text){
  return ptx_proof_detail::Proof(text).run();
}
}
